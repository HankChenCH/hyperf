<?php

declare(strict_types=1);
/**
 * This file is part of Hyperf.
 *
 * @link     https://www.hyperf.io
 * @document https://hyperf.wiki
 * @contact  group@hyperf.io
 * @license  https://github.com/hyperf/hyperf/blob/master/LICENSE
 */

namespace HyperfTest\GrpcClient;

use Grpc\UserReply;
use Hyperf\Context\ApplicationContext;
use Hyperf\Coroutine\Channel\Pool as ChannelPool;
use Hyperf\Coroutine\Coroutine;
use Hyperf\Di\Container;
use Hyperf\Grpc\Parser;
use Hyperf\Grpc\StatusCode;
use Hyperf\GrpcClient\Exception\GrpcClientException;
use Hyperf\GrpcClient\GrpcClient;
use HyperfTest\GrpcClient\Mock\Http2MockServer;
use HyperfTest\GrpcClient\Stub\HiClient;
use InvalidArgumentException;
use Mockery;
use PHPUnit\Framework\Attributes\CoversNothing;
use PHPUnit\Framework\TestCase;
use Swoole\Coroutine\System;

/**
 * Keepalive liveness detection and automatic rebuild for half-open
 * connections. The wire-level half-open simulation: the raw HTTP/2 mock
 * server accepts the connection and then stays silent (no response, never
 * RST/FIN); liveness = no read activity within the confirmation window
 * after a PING.
 *
 * @internal
 * @coversNothing
 */
#[CoversNothing]
class KeepaliveRebuildTest extends TestCase
{
    private const MOCK_PORT = 2246;

    public static Http2MockServer $server;

    public static function setUpBeforeClass(): void
    {
        Coroutine::create(function () {
            self::$server = new Http2MockServer('127.0.0.1', self::MOCK_PORT);
        });
    }

    public static function tearDownAfterClass(): void
    {
        Coroutine::create(function () {
            self::$server->stop();
        });
    }

    protected function setUp(): void
    {
        self::$server->serveAll();
        self::$server->resetStats();
    }

    protected function tearDown(): void
    {
        Mockery::close();
        parent::tearDown();
    }

    public function testInvalidKeepaliveOptionsAreRejectedWithContext()
    {
        // Malformed values must fail assembly loudly naming the option and
        // the offending value — never a silent cast that would poison the
        // background probe/rebuild loops.
        foreach ([
            ['keepalive_interval', 'abc'],
            ['keepalive_interval', 0],
            ['keepalive_confirm_timeout', -3],
            ['keepalive_rebuild_multiplier', 0.5],
            ['keepalive_rebuild_jitter', 1.5],
        ] as [$option, $value]) {
            $client = new GrpcClient(new ChannelPool());
            try {
                $client->set('127.0.0.1:50051', ['keepalive_enabled' => true, $option => $value]);
                $this->fail(sprintf('%s = %s must be rejected with context', $option, var_export($value, true)));
            } catch (InvalidArgumentException $exception) {
                $this->assertStringContainsString($option, $exception->getMessage());
                $this->assertStringContainsString(var_export($value, true), $exception->getMessage());
            }
        }
    }

    public function testKeepaliveIntervalBelowTenSecondFloorIsClamped()
    {
        $client = new GrpcClient(new ChannelPool());
        $client->set('127.0.0.1:50051', ['keepalive_enabled' => true, 'keepalive_interval' => 5]);
        $this->assertSame(10, $client->getKeepaliveInterval());

        $client = new GrpcClient(new ChannelPool());
        $client->set('127.0.0.1:50051', ['keepalive_enabled' => true, 'keepalive_interval' => 15]);
        $this->assertSame(15, $client->getKeepaliveInterval());
    }

    public function testDefaultOffKeepaliveKeepsSilentHalfOpenConnectionUntouched()
    {
        $this->getContainer();
        $client = new HiClient('127.0.0.1:' . self::MOCK_PORT, ['retry_attempts' => 0, 'timeout' => 1.0]);

        [$reply, $status] = $client->sayHello()->wait();
        $this->assertSame(0, $status->code);
        $this->assertInstanceOf(UserReply::class, $reply);

        // Server goes silent on the established connection (half-open: no
        // response, no RST/FIN). Without keepalive configuration the library
        // must behave exactly as before this feature: the request surfaces
        // the existing 'No response' status and the connection is left as is.
        self::$server->silenceCurrentConnections();
        [$reply, $status] = $client->sayHello()->wait();
        $this->assertSame(Parser::GRPC_ERROR_NO_RESPONSE, $status->code);
        $this->assertSame('No response', $status->details);
        $this->assertNull($reply);

        System::sleep(2.0);
        $grpcClient = $client->_getGrpcClient();
        $this->assertSame(1, self::$server->connectionCount(), 'no automatic rebuild may happen without keepalive');
        $this->assertTrue($grpcClient->isConnected(), 'the half-open connection must not be torn down');
    }

    public function testTimedUnaryWithoutKeepaliveReturnsNoResponseInsteadOfHanging()
    {
        $this->getContainer();
        // Keepalive off (default): a unary request with its own receive
        // timeout must surface the existing 'No response' semantics within
        // that timeout on a half-open connection — never hang forever.
        $client = new HiClient('127.0.0.1:' . self::MOCK_PORT, ['retry_attempts' => 0, 'timeout' => 1.0]);

        [$reply, $status] = $client->sayHello()->wait();
        $this->assertSame(0, $status->code);

        self::$server->silenceCurrentConnections();

        $startedAt = microtime(true);
        [$reply, $status] = $client->sayHello()->wait();
        $elapsed = microtime(true) - $startedAt;

        $this->assertSame(Parser::GRPC_ERROR_NO_RESPONSE, $status->code, 'the ordinary receive timeout must keep the No response code');
        $this->assertSame('No response', $status->details);
        $this->assertNull($reply);
        $this->assertLessThan(1.5, $elapsed, sprintf('the timed unary must end within its configured timeout, took %.2fs', $elapsed));
    }

    public function testKeepaliveDetectsSilentHalfOpenAndRebuildsSoNewRequestSucceeds()
    {
        $this->getContainer();
        $client = new HiClient('127.0.0.1:' . self::MOCK_PORT, [
            'retry_attempts' => 0,
            'timeout' => 0.5,
            'keepalive_enabled' => true,
            'keepalive_interval' => 10,
            'keepalive_confirm_timeout' => 2,
            'keepalive_rebuild_initial_backoff' => 0.2,
            'keepalive_rebuild_max_backoff' => 0.5,
            'keepalive_rebuild_jitter' => 0,
        ]);

        [$reply, $status] = $client->sayHello()->wait();
        $this->assertSame(0, $status->code);
        $this->assertInstanceOf(UserReply::class, $reply);

        // Half-open: the accepted connection goes silent (no response, no
        // RST/FIN); new connections land on a healthy server, modeling the
        // recovered backend the rebuild must find.
        self::$server->silenceCurrentConnections();

        // Death is declared once the silence interval plus the confirmation
        // window have elapsed; the rebuild then lets fresh requests through
        // with zero caller-side compensation. Polling only rides out the
        // rebuild window; a request issued inside it fails immediately
        // through the existing send/recv error paths instead of waiting
        // for the rebuild.
        $this->pollUntilOk($client, 20.0, 'the request after automatic rebuild');

        $this->assertSame(2, self::$server->connectionCount(), 'exactly one rebuild connection expected');
        $this->assertSame(1, self::$server->pingCount(), 'exactly one probe PING on the half-open connection expected');
    }

    public function testUnaryRequestInFlightAtDeathReturnsUnavailableWithinConfiguredTimeout()
    {
        $this->getContainer();
        // timeout 4.0 doubles as the receive-pad cycle: with
        // permit_without_stream the probe fires at the first pad boundary
        // past the 10s silence floor and death lands one cycle later, so a
        // request issued midway (probe fired, death not yet declared) ends
        // well inside its 4s receive timeout.
        $client = new HiClient('127.0.0.1:' . self::MOCK_PORT, [
            'retry_attempts' => 0,
            'timeout' => 4.0,
            'keepalive_enabled' => true,
            'keepalive_interval' => 10,
            'keepalive_confirm_timeout' => 2,
            'keepalive_permit_without_stream' => true,
        ]);

        [$reply, $status] = $client->sayHello()->wait();
        $this->assertSame(0, $status->code);
        $this->assertInstanceOf(UserReply::class, $reply);

        // Half-open: the accepted connection goes silent (no response, no
        // RST/FIN); the request below is issued while the connection is not
        // yet declared dead.
        self::$server->silenceCurrentConnections();

        $this->waitForProbePing(15.0);
        $pingAt = self::$server->pingTimes()[0];

        // Start midway into the final pad cycle: the probe has fired, death
        // has not been declared yet.
        $startAt = $pingAt + 2.0;
        System::sleep(max(0.0, $startAt - microtime(true)));

        $startedAt = microtime(true);
        [$reply, $status] = $client->sayHello()->wait();
        $elapsed = microtime(true) - $startedAt;

        $this->assertSame(StatusCode::UNAVAILABLE, $status->code, 'the death teardown must surface UNAVAILABLE, got ' . $status->code);
        $this->assertSame('connection lost and rebuilding', $status->details);
        $this->assertNull($reply);
        $this->assertLessThan(4.0, $elapsed, sprintf('the in-flight request must end within the configured timeout, took %.2fs', $elapsed));

        // Stop the background rebuild so the test leaves no late connection
        // attempts behind.
        $client->_getGrpcClient()->close();
        System::sleep(0.5);
    }

    public function testCloseTerminatesRebuildLoopAfterDeathWhileDisconnected()
    {
        $this->getContainer();
        $client = new HiClient('127.0.0.1:' . self::MOCK_PORT, [
            'retry_attempts' => 0,
            'timeout' => 0.5,
            'keepalive_enabled' => true,
            'keepalive_interval' => 10,
            'keepalive_confirm_timeout' => 2,
            'keepalive_rebuild_initial_backoff' => 3.0,
            'keepalive_rebuild_multiplier' => 1.0,
            'keepalive_rebuild_max_backoff' => 3.0,
            'keepalive_rebuild_jitter' => 0,
        ]);

        [$reply, $status] = $client->sayHello()->wait();
        $this->assertSame(0, $status->code);

        // Hostile server: instant death (FIN) and a refused port afterwards,
        // so the rebuild loop spins with a long backoff between attempts.
        self::$server->refuse();
        $this->waitForAcceptCount(2, 15.0);

        // close() while disconnected — mid-backoff, isConnected() already
        // false: the rebuild loop must notice within the 0.5s wake-up slice
        // instead of after the full 3s wait, and then stop for good. A
        // background loop with endless connection attempts that the caller
        // cannot cancel is a leak.
        $grpcClient = $client->_getGrpcClient();
        $grpcClient->close();
        $attemptsAtClose = count(self::$server->acceptTimes());

        $deadline = microtime(true) + 1.5;
        while (microtime(true) < $deadline && $grpcClient->isRunning()) {
            System::sleep(0.05);
        }
        $this->assertFalse($grpcClient->isRunning(), 'the rebuild loop must wake up within the 0.5s slice after close()');

        System::sleep(3.5);
        $this->assertSame(
            $attemptsAtClose,
            count(self::$server->acceptTimes()),
            'no further rebuild attempts may happen after close()'
        );
    }

    public function testRebuildBackoffGrowsByMultiplierCapsAtMaxAndResetsAfterSuccess()
    {
        $this->getContainer();
        $client = new HiClient('127.0.0.1:' . self::MOCK_PORT, [
            'retry_attempts' => 0,
            'timeout' => 0.5,
            'keepalive_enabled' => true,
            'keepalive_interval' => 10,
            'keepalive_confirm_timeout' => 2,
            'keepalive_rebuild_initial_backoff' => 0.5,
            'keepalive_rebuild_multiplier' => 1.6,
            'keepalive_rebuild_max_backoff' => 1.2,
            'keepalive_rebuild_jitter' => 0,
        ]);

        [$reply, $status] = $client->sayHello()->wait();
        $this->assertSame(0, $status->code);

        // Hostile server: FIN the established connection (an instant hard
        // death) and RST every later accept — each failed rebuild attempt
        // surfaces as a mock accept timestamp, making the backoff series
        // observable. acceptTimes[0] is the initial request's connection;
        // the rebuild attempts follow it.
        self::$server->refuse();
        $this->waitForAcceptCount(4, 15.0);
        $times = self::$server->acceptTimes();
        // Waits precede attempts: gap1 = 0.5 × 1.6 = 0.8, gap2 = min(0.5 × 1.6², 1.2) = 1.2 (cap reached).
        $this->assertEqualsWithDelta(0.8, $times[2] - $times[1], 0.25, 'second wait must grow by the multiplier');
        $this->assertEqualsWithDelta(1.2, $times[3] - $times[2], 0.3, 'third wait must be capped at max_backoff');

        // Server recovers: the next attempt succeeds (accept #5).
        self::$server->serveAll();
        $this->pollUntilOk($client, 10.0, 'the request after the recovered server');

        // Second failure series: the gap between its first two attempts must
        // restart at initial × multiplier = 0.8 — a carried counter would be
        // capped at 1.2.
        self::$server->refuse();
        $this->waitForAcceptCount(7, 15.0);
        $times = self::$server->acceptTimes();
        $this->assertEqualsWithDelta(0.8, $times[6] - $times[5], 0.3, 'the counter must reset after a successful rebuild');

        self::$server->serveAll();
        $this->pollUntilOk($client, 10.0, 'the request after the second rebuild');
    }

    public function testRebuildJitterRandomizesWaitWithinItsBand()
    {
        $this->getContainer();
        $client = new HiClient('127.0.0.1:' . self::MOCK_PORT, [
            'retry_attempts' => 0,
            'timeout' => 0.5,
            'keepalive_enabled' => true,
            'keepalive_interval' => 10,
            'keepalive_confirm_timeout' => 2,
            'keepalive_rebuild_initial_backoff' => 0.5,
            'keepalive_rebuild_multiplier' => 1.0,
            'keepalive_rebuild_max_backoff' => 2.0,
            'keepalive_rebuild_jitter' => 1.0,
        ]);

        [$reply, $status] = $client->sayHello()->wait();
        $this->assertSame(0, $status->code);

        // Instant death (FIN) and a refused port afterwards; with a constant
        // base wait of 0.5 and full ±jitter every inter-attempt gap must fall
        // inside [0, 1.0] (plus connect noise), and six gaps must not all
        // crowd into one small slice of that band — an unrandomized wait
        // would sit at exactly 0.5 every time.
        self::$server->refuse();
        $this->waitForAcceptCount(7, 20.0);
        $times = self::$server->acceptTimes();
        $gaps = [];
        for ($i = 1; $i < 7; ++$i) {
            $gaps[] = $times[$i] - $times[$i - 1];
            $this->assertLessThanOrEqual(1.15, $gaps[$i - 1], 'a jittered wait must stay inside the 0.5 ± 0.5 band');
            $this->assertGreaterThanOrEqual(0.0, $gaps[$i - 1], 'a jittered wait must never go negative');
        }
        $this->assertGreaterThan(0.25, max($gaps) - min($gaps), 'the waits must actually vary with the jitter');

        // Abandon the loop: the port stays refused, so leaving it running
        // would leak attempts into the following tests.
        $client->_getGrpcClient()->close();
        System::sleep(1.0);
    }

    public function testGoawayTooManyPingsDoublesKeepaliveIntervalForFollowingConnections()
    {
        $this->getContainer();
        $client = new HiClient('127.0.0.1:' . self::MOCK_PORT, [
            'retry_attempts' => 0,
            'timeout' => 0.5,
            'keepalive_enabled' => true,
            'keepalive_interval' => 10,
            'keepalive_confirm_timeout' => 2,
            'keepalive_rebuild_initial_backoff' => 0.2,
            'keepalive_rebuild_max_backoff' => 0.5,
            'keepalive_rebuild_jitter' => 0,
        ]);

        // The server answers the request and then sends
        // GOAWAY(ENHANCE_YOUR_CALM, "too_many_pings"), holding the connection
        // open (no FIN): the client must identify the signal, declare death,
        // rebuild, and probe future connections at a doubled interval.
        self::$server->sendGoawayTooManyPingsAfterNextResponse();
        [$reply, $status] = $client->sayHello()->wait();
        $this->assertSame(0, $status->code);

        $this->pollUntilOk($client, 10.0, 'the request after the goaway-triggered rebuild');
        $this->assertSame(2, self::$server->connectionCount(), 'the goaway must have caused one rebuild');

        $grpcClient = $client->_getGrpcClient();
        $this->assertSame(20, $grpcClient->getKeepaliveInterval(), 'the interval must double after too_many_pings');

        // Behavioral half-window check: the rebuilt connection stays silent
        // past the UN-doubled interval mark (10s + recv-granularity margin).
        // An implementation that did not double would have probed by now.
        $bornAt = self::$server->acceptTimes()[1];
        System::sleep(max(0.0, $bornAt + 11.5 - microtime(true)));
        $this->assertSame(0, self::$server->pingCount(2), 'no probe may fire within the un-doubled interval on the rebuilt connection');
        $this->assertSame(2, self::$server->connectionCount(), 'the rebuilt connection must stay alive');

        [$reply, $status] = $client->sayHello()->wait();
        $this->assertSame(0, $status->code);
    }

    public function testSlowButHealthyConnectionKeepsNoResponseSemantics()
    {
        $this->getContainer();
        $client = new HiClient('127.0.0.1:' . self::MOCK_PORT, [
            'retry_attempts' => 0,
            'timeout' => 1.0,
            'keepalive_enabled' => true,
            'keepalive_interval' => 10,
            'keepalive_confirm_timeout' => 2,
        ]);

        [$reply, $status] = $client->sayHello()->wait();
        $this->assertSame(0, $status->code);

        // The server turns slow (3s per answer) — healthy, just slow.
        self::$server->delayCurrentConnections(3.0);
        [$reply, $status] = $client->sayHello()->wait();
        $this->assertSame(Parser::GRPC_ERROR_NO_RESPONSE, $status->code, 'an ordinary receive timeout must keep the No response code, got ' . $status->code);
        $this->assertSame('No response', $status->details);
        $this->assertNull($reply);

        // The connection stays healthy: after the slow answer drains, the
        // next request succeeds on the same connection with no probe and no
        // rebuild (the silence interval has not elapsed yet).
        self::$server->delayCurrentConnections(0.0);
        System::sleep(2.5);
        [$reply, $status] = $client->sayHello()->wait();
        $this->assertSame(0, $status->code);
        $this->assertInstanceOf(UserReply::class, $reply);
        $this->assertSame(1, self::$server->connectionCount(), 'the healthy connection must not be rebuilt');
        $this->assertSame(0, self::$server->pingCount(), 'a healthy connection below the interval must not be probed');
    }

    protected function waitForProbePing(float $deadlineSeconds): void
    {
        $deadline = microtime(true) + $deadlineSeconds;
        while (microtime(true) < $deadline) {
            if (self::$server->pingCount() > 0) {
                return;
            }
            System::sleep(0.1);
        }
        $this->fail(sprintf('the probe PING never fired within %.1fs', $deadlineSeconds));
    }

    protected function waitForAcceptCount(int $count, float $deadlineSeconds): void
    {
        $deadline = microtime(true) + $deadlineSeconds;
        while (microtime(true) < $deadline) {
            if (count(self::$server->acceptTimes()) >= $count) {
                return;
            }
            System::sleep(0.05);
        }
        $this->fail(sprintf('expected %d connection attempts within %.1fs, saw %d', $count, $deadlineSeconds, count(self::$server->acceptTimes())));
    }

    /**
     * Waits until a request succeeds, polling to ride out the rebuild
     * window; a failure issued inside the window ends immediately through
     * the existing error paths, which the poll treats as retryable.
     */
    protected function pollUntilOk(HiClient $client, float $deadlineSeconds, string $what): void
    {
        $deadline = microtime(true) + $deadlineSeconds;
        $lastError = null;
        while (microtime(true) < $deadline) {
            try {
                [$reply, $status] = $client->sayHello()->wait();
                if ($status->code === 0 && $reply instanceof UserReply) {
                    return;
                }
                $lastError = sprintf('status code %s', $status->code);
            } catch (GrpcClientException $exception) {
                $lastError = $exception->getMessage();
            }
            System::sleep(0.3);
        }
        $this->fail(sprintf('%s did not succeed within %.1fs (last: %s)', $what, $deadlineSeconds, $lastError));
    }

    protected function getContainer()
    {
        $container = Mockery::mock(Container::class);
        $container->shouldReceive('get')->with(ChannelPool::class)->andReturn(new ChannelPool());
        $container->shouldReceive('has')->andReturn(false);
        ApplicationContext::setContainer($container);
        return $container;
    }
}
