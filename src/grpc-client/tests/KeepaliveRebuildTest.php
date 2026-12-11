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
 * connections. The wire-level half-open simulation follows the test
 * decision: the raw HTTP/2 mock server accepts the connection and then
 * stays silent (never RST/FIN); liveness = no read activity within the
 * confirmation window after a PING.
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

    protected function getContainer()
    {
        $container = Mockery::mock(Container::class);
        $container->shouldReceive('get')->with(ChannelPool::class)->andReturn(new ChannelPool());
        $container->shouldReceive('has')->andReturn(false);
        ApplicationContext::setContainer($container);
        return $container;
    }
}
