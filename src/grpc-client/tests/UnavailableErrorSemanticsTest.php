<?php

declare(strict_types=1);
/**
 * This file is part of Hyperf.
 *
 * @link     https://www.hyperf.io
 * @document https://www.hyperf.wiki
 * @contact  group@hyperf.io
 * @license  https://github.com/hyperf/hyperf/blob/master/LICENSE
 */

namespace HyperfTest\GrpcClient;

use Grpc\Info;
use Grpc\UserReply;
use Hyperf\Context\ApplicationContext;
use Hyperf\Coroutine\Channel\Pool as ChannelPool;
use Hyperf\Coroutine\Coroutine;
use Hyperf\Di\Container;
use Hyperf\Grpc\StatusCode;
use Hyperf\GrpcClient\Exception\GrpcClientException;
use HyperfTest\GrpcClient\Mock\Http2MockServer;
use HyperfTest\GrpcClient\Stub\HiClient;
use Mockery;
use PHPUnit\Framework\Attributes\CoversNothing;
use PHPUnit\Framework\TestCase;
use Swoole\Coroutine\System;

/**
 * UNAVAILABLE(14) semantics of the liveness-death and rebuild paths:
 * in-flight server-streaming calls terminated by a death teardown end
 * through the existing disconnect-exception type carrying code 14, and
 * new requests issued while the connection is mid-rebuild fail
 * immediately with UNAVAILABLE instead of queueing behind the rebuild
 * (aligned with grpc-go TRANSIENT_FAILURE).
 *
 * @internal
 * @coversNothing
 */
#[CoversNothing]
class UnavailableErrorSemanticsTest extends TestCase
{
    private const MOCK_PORT = 2247;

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

    /**
     * A parked server-streaming call must be terminated by the death
     * teardown through the unchanged disconnect-exception type carrying
     * code 14, and a fresh streaming call must work normally once the
     * rebuild has landed on the healthy server.
     */
    public function testInFlightServerStreamTerminatesAsUnavailableAndNewStreamWorksAfterRebuild()
    {
        $this->getContainer();
        $client = new HiClient('127.0.0.1:' . self::MOCK_PORT, [
            'retry_attempts' => 0,
            'timeout' => 1.0,
            'keepalive_enabled' => true,
            'keepalive_interval' => 10,
            'keepalive_confirm_timeout' => 2,
            'keepalive_rebuild_initial_backoff' => 0.2,
            'keepalive_rebuild_max_backoff' => 0.5,
            'keepalive_rebuild_jitter' => 0,
        ]);

        [$reply, $status] = $client->sayHello()->wait();
        $this->assertSame(0, $status->code);

        // Half-open, then start a server-streaming call on the same
        // connection: the silent server never answers, so recv() parks
        // until the death teardown ends it.
        self::$server->silenceCurrentConnections();
        $call = $client->sayHelloStream();
        $call->send(new Info());

        $startedAt = microtime(true);
        try {
            $call->recv();
            $this->fail('the in-flight streaming call must be terminated by the death teardown');
        } catch (GrpcClientException $exception) {
            $this->assertSame(StatusCode::UNAVAILABLE, $exception->getCode(), 'the streaming disconnect code must be 14, got ' . $exception->getCode());
        }
        $this->assertLessThan(15.0, microtime(true) - $startedAt, 'the parked stream must be ended by the teardown, not hang');

        // After the rebuild lands on the healthy server, new streams must
        // work normally.
        self::$server->serveAll();
        $this->waitForAcceptCount(2, 10.0);
        $this->pollUntilOk($client, 10.0, 'the unary request after the rebuild');

        $call = $client->sayHelloStream();
        $call->send(new Info());
        [$reply, $status] = $call->recv();
        $this->assertInstanceOf(UserReply::class, $reply);
        $this->assertSame(0, $status);

        [$reply, $status, $response] = $call->recv();
        $this->assertNull($reply);
        $this->assertSame(0, $status);
        $this->assertFalse($response->pipeline, 'the stream must end cleanly');
    }

    /**
     * A new request issued while the connection is mid-rebuild must fail
     * immediately with UNAVAILABLE at the client entry — no queueing
     * behind the rebuild (aligned with grpc-go TRANSIENT_FAILURE) — and
     * the error message must say the connection is rebuilding.
     */
    public function testNewRequestDuringRebuildWindowFailsImmediatelyWithUnavailable()
    {
        $this->getContainer();
        $client = new HiClient('127.0.0.1:' . self::MOCK_PORT, [
            'retry_attempts' => 0,
            'timeout' => 0.5,
            'keepalive_enabled' => true,
            'keepalive_interval' => 10,
            'keepalive_confirm_timeout' => 2,
            'keepalive_rebuild_initial_backoff' => 0.1,
            'keepalive_rebuild_max_backoff' => 0.3,
            'keepalive_rebuild_jitter' => 0,
        ]);

        [$reply, $status] = $client->sayHello()->wait();
        $this->assertSame(0, $status->code);

        // Hostile server: instant death (FIN) and a refused port
        // afterwards, so the rebuild loop keeps spinning — the whole
        // accept stream is one long rebuild window.
        self::$server->refuse();
        $this->waitForAcceptCount(3, 15.0);

        $startedAt = microtime(true);
        try {
            $client->sayHello()->wait();
            $this->fail('a request inside the rebuild window must be rejected immediately');
        } catch (GrpcClientException $exception) {
            $this->assertSame(StatusCode::UNAVAILABLE, $exception->getCode(), 'the rebuild-window reject must carry code 14, got ' . $exception->getCode());
            $this->assertStringContainsString('rebuilding', $exception->getMessage(), 'the reject must say the connection is rebuilding');
            $this->assertLessThan(0.5, microtime(true) - $startedAt, sprintf('the reject must be immediate, took %.2fs', microtime(true) - $startedAt));
        }

        // The rebuild lands once the server recovers: new requests flow again.
        self::$server->serveAll();
        $this->pollUntilOk($client, 10.0, 'the request after the recovered server');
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
