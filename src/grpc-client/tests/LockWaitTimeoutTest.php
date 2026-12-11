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

use Hyperf\Context\ApplicationContext;
use Hyperf\Coroutine\Channel\Pool as ChannelPool;
use Hyperf\Coroutine\Coroutine;
use Hyperf\Di\Container;
use Hyperf\Engine\Channel;
use Hyperf\GrpcClient\Exception\GrpcClientException;
use HyperfTest\GrpcClient\Stub\HiClient;
use HyperfTest\GrpcClient\Stub\ParkableGrpcClient;
use InvalidArgumentException;
use Mockery;
use PHPUnit\Framework\Attributes\CoversNothing;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Swoole\Coroutine as SwooleCoroutine;
use Throwable;

/**
 * Bounded-wait contention locks on the init/start paths. When the
 * lock-holder coroutine goes away without unlocking (hard-killed: kill
 * skips finally, so the lock channel never closes), a contender must
 * surface a clear, retryable error within its wait budget instead of
 * parking forever; normal contention keeps the pre-timeout behavior.
 *
 * This runtime's Swoole has no Coroutine::kill, so the dead holder is
 * modeled by a coroutine parked forever on a channel nothing will ever
 * push: from the lock's perspective the two are identical — the channel
 * exists and will never be closed.
 *
 * Every join in this file is bounded, every timeout path cancels the
 * coroutine it waited on, and tearDown cancels the parked holders: a
 * still-parked contender is a red assertion, never a hung runner.
 *
 * @internal
 * @coversNothing
 */
#[CoversNothing]
class LockWaitTimeoutTest extends TestCase
{
    private const LOCK_WAIT_TIMEOUT = 0.1;

    private const HOSTNAME_INIT = '127.0.0.1:29471';

    private const HOSTNAME_START = '127.0.0.1:29472';

    /**
     * The lock keys are derived from spl_object_hash, which PHP may hand to
     * a NEW instance after an older one is destroyed. A holder that never
     * unlocks leaves the key orphaned, so freed clients from earlier tests
     * must stay referenced or a later test would inherit their orphaned
     * locks.
     */
    private static array $clientsKeptAlive = [];

    /**
     * Holders parked for the scenario, cancelled in tearDown so the parked
     * coroutines finish instead of tripping the all-asleep deadlock guard
     * at the end of the run.
     */
    private array $parkedHolderCids = [];

    protected function tearDown(): void
    {
        foreach ($this->parkedHolderCids as $cid) {
            SwooleCoroutine::cancel($cid);
        }
        $this->parkedHolderCids = [];
        Mockery::close();
        parent::tearDown();
    }

    #[DataProvider('malformedLockWaitTimeouts')]
    public function testMalformedLockWaitTimeoutIsRejectedAtConstruction(mixed $value, string $expectedEcho)
    {
        try {
            new HiClient('127.0.0.1:29474', ['lock_wait_timeout' => $value]);
            $this->fail('a malformed lock_wait_timeout must fail at construction, not silently weaken the lock');
        } catch (InvalidArgumentException $exception) {
            $this->assertStringContainsString('lock_wait_timeout', $exception->getMessage());
            $this->assertStringContainsString($expectedEcho, $exception->getMessage(), 'the bad value must be echoed back');
        }
    }

    public static function malformedLockWaitTimeouts(): iterable
    {
        yield 'non-numeric string' => ['fast', "'fast'"];
        yield 'empty string' => ['', "''"];
        yield 'zero' => [0, '0'];
        yield 'negative int' => [-1, '-1'];
        yield 'zero float' => [0.0, '0.0'];
        yield 'negative float' => [-0.5, '-0.5'];
        yield 'boolean' => [true, 'true'];
    }

    public function testKilledInitLockHolderSurfacesClearErrorAndRetrySucceeds()
    {
        // The container lookup is the deterministic parking point inside
        // init's critical section: the holder parks there — init lock
        // already held — and never returns, leaving the lock orphaned. The
        // very first lookup parks; later ones (the retry) complete.
        $entered = new Channel(8);
        $park = new Channel(1);
        $firstLookup = true;
        $container = Mockery::mock(Container::class);
        $container->shouldReceive('get')->with(ChannelPool::class)->andReturnUsing(function () use ($entered, $park, &$firstLookup) {
            $entered->push(Coroutine::id());
            if ($firstLookup) {
                $firstLookup = false;
                $park->pop(-1);
            }
            return new ChannelPool();
        });
        $container->shouldReceive('has')->andReturn(false);
        ApplicationContext::setContainer($container);

        // start completes instantly: this scenario is about the init lock.
        $client = $this->makeClient(false, self::HOSTNAME_INIT);

        $holderCid = $this->startCoroutine(fn () => $client->_getGrpcClient());
        $this->awaitHolderPark($holderCid, $entered, 'init');

        $result = $this->joinContender($client, 'init lock');
        $this->assertLockTimeoutError($result, 'init lock', self::HOSTNAME_INIT);

        // Retry succeeds: the takeover cleared the orphaned lock, the second
        // container lookup completes, and the client finishes starting.
        $this->assertInstanceOf(ParkableGrpcClient::class, $client->_getGrpcClient(), 'the retry after the clear error must succeed');
    }

    public function testKilledStartLockHolderSurfacesClearErrorAndRetrySucceeds()
    {
        $this->setPlainContainer();
        $entered = new Channel(8);
        $client = $this->makeClient(true, self::HOSTNAME_START, entered: $entered);

        // Holder: init completes (injected client), then start parks inside
        // the start-lock critical section and never returns.
        $holderCid = $this->startCoroutine(fn () => $client->_getGrpcClient());
        $this->awaitHolderPark($holderCid, $entered, 'start');

        $result = $this->joinContender($client, 'start lock');
        $this->assertLockTimeoutError($result, 'start lock', self::HOSTNAME_START);

        // Retry succeeds: the orphaned lock was taken over and the parked
        // client can finish its start (idempotent re-entry short-circuits).
        $this->assertInstanceOf(ParkableGrpcClient::class, $client->_getGrpcClient(), 'the retry after the clear error must succeed');
    }

    public function testNormalContentionKeepsLockerBehaviorUnderATinyWaitBudget()
    {
        // Normal contention (nobody stuck) behaves as before — the tiny
        // wait budget must not perturb the normal path.
        $this->setPlainContainer();
        $client = $this->makeClient(false, '127.0.0.1:29473');

        $contenders = 10;
        $results = new Channel($contenders);
        for ($i = 0; $i < $contenders; ++$i) {
            Coroutine::create(function () use ($client, $results) {
                try {
                    $results->push(['ok', $client->_getGrpcClient()]);
                } catch (Throwable $e) {
                    $results->push(['error', $e]);
                }
            });
        }
        for ($i = 0; $i < $contenders; ++$i) {
            $result = $results->pop(5.0);
            $this->assertNotFalse($result, 'a contender hung — normal contention may not park past the wait budget');
            $this->assertSame('ok', $result[0], sprintf('normal contention failed: %s', $result[1] instanceof Throwable ? $result[1]->getMessage() : ''));
            $this->assertInstanceOf(ParkableGrpcClient::class, $result[1]);
        }

        // Serialization happened, but the work was done exactly once — the
        // contenders reused the finished initialization and start.
        $this->assertSame(1, $client->_getGrpcClient()->startCount, 'the contended init/start must complete the work exactly once');
    }

    /**
     * Waits until the holder coroutine is parked at the expected critical
     * section; a holder parked anywhere else is cancelled and named — a
     * wrong park is a red assertion, never a hung runner.
     */
    private function awaitHolderPark(int $holderCid, Channel $entered, string $whichPath): void
    {
        if ($entered->pop(2.0) === false) {
            SwooleCoroutine::cancel($holderCid);
            $this->fail(sprintf('holder was not parked inside the %s critical section within 2.0s', $whichPath));
        }
    }

    /**
     * Starts one contender and joins it with a bound far above the injected
     * lock wait but far below forever: a still-parked contender (the
     * pre-timeout behavior) fails the test instead of hanging the runner —
     * the coroutine is cancelled so the process can exit.
     */
    private function joinContender(HiClient $client, string $whichLock): array
    {
        $results = new Channel(1);
        $waiterCid = Coroutine::create(function () use ($client, $results) {
            try {
                $client->_getGrpcClient();
                $results->push(['ok', null]);
            } catch (Throwable $e) {
                $results->push(['error', $e]);
            }
        });

        $startedAt = microtime(true);
        $result = $results->pop(2.0);
        $elapsed = microtime(true) - $startedAt;
        if ($result === false) {
            SwooleCoroutine::cancel($waiterCid);
            $this->fail(sprintf(
                'the %s contender was still parked 2.0s after its holder stopped (lock wait budget %.3fs) — no bounded wait',
                $whichLock,
                self::LOCK_WAIT_TIMEOUT
            ));
        }
        $this->assertLessThan(1.0, $elapsed, 'the clear error must surface within the wait budget, not at the join bound');
        return $result;
    }

    private function assertLockTimeoutError(array $result, string $whichLock, string $hostname): void
    {
        $this->assertSame('error', $result[0], sprintf('a contender after a dead holder must fail with a clear error, got %s', $result[0]));
        $this->assertInstanceOf(GrpcClientException::class, $result[1]);
        $message = $result[1]->getMessage();
        // The error must be identifiable: which lock, which client, how
        // long, and why it is retryable (the dead-holder presumption).
        $this->assertStringContainsString('Timed out', $message);
        $this->assertStringContainsString($whichLock, $message);
        $this->assertStringContainsString($hostname, $message);
        $this->assertStringContainsString('presumed dead', $message);
        $this->assertStringContainsString('0.100s', $message, 'the waited duration must be part of the error');
    }

    /**
     * A fresh client with an injected client whose start can be parked at
     * the critical section, and the short wait budget — the option is what
     * makes the dead-holder scenario observable within the test bounds. The
     * instance is kept referenced for the whole process (see
     * $clientsKeptAlive).
     */
    private function makeClient(bool $parkInStart, string $hostname, float|int $lockWaitTimeout = self::LOCK_WAIT_TIMEOUT, ?Channel $entered = null): HiClient
    {
        $client = new HiClient($hostname, [
            'client' => new ParkableGrpcClient($entered ?? new Channel(8), $parkInStart),
            'lock_wait_timeout' => $lockWaitTimeout,
        ]);
        self::$clientsKeptAlive[] = $client;
        return $client;
    }

    private function startCoroutine(callable $body): int
    {
        $cid = Coroutine::create(fn () => $body());
        $this->assertGreaterThan(0, $cid, 'the scenario coroutine must have started');
        $this->parkedHolderCids[] = $cid;
        return $cid;
    }

    private function setPlainContainer(): void
    {
        $container = Mockery::mock(Container::class);
        $container->shouldReceive('get')->with(ChannelPool::class)->andReturn(new ChannelPool());
        $container->shouldReceive('has')->andReturn(false);
        ApplicationContext::setContainer($container);
    }
}
