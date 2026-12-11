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

use Hyperf\Coroutine\Coroutine;
use Hyperf\Engine\Channel;
use Hyperf\GrpcClient\TimeoutLocker;
use PHPUnit\Framework\Attributes\CoversNothing;
use PHPUnit\Framework\TestCase;
use Swoole\Coroutine as SwooleCoroutine;
use Throwable;

/**
 * Mutex integrity of the bounded-wait lock around its expired-budget
 * paths: takeover may only ever claim a channel the caller itself has
 * waited on to the end of its budget — the presumed-dead holder's. A
 * contender whose budget expired before (or without) any wait must fail
 * without touching the lock, or two coroutines hold the same lock at
 * once.
 *
 * Tested on the primitive's own API: mutual exclusion is a property of the
 * lock itself and not observable through BaseClient's instant critical
 * sections.
 *
 * @internal
 * @coversNothing
 */
#[CoversNothing]
class TimeoutLockerTest extends TestCase
{
    private array $coroutines = [];

    protected function tearDown(): void
    {
        foreach ($this->coroutines as $cid) {
            SwooleCoroutine::cancel($cid);
        }
        $this->coroutines = [];
        parent::tearDown();
    }

    public function testExpiredBudgetContenderNeverTakesOverALiveHoldersLock()
    {
        // H holds the lock and blocks inside the critical section.
        $hAcquired = new Channel(1);
        $hold = new Channel(1);
        $this->spawn(function () use ($hAcquired, $hold) {
            $this->assertTrue(TimeoutLocker::lock('lwt:live-guard', 5.0));
            $hAcquired->push(true);
            $hold->pop(-1);
            TimeoutLocker::unlock('lwt:live-guard');
        });
        $this->assertTrue($hAcquired->pop(2.0), 'holder must acquire first');

        // W1 and W2 park on the holder's channel with budgets that stay
        // alive through the release; the winner then runs a busy (yield-free)
        // critical section so the co-queued contender resumes only after its
        // own budget expired in the ready queue.
        $w1Done = new Channel(1);
        $w2Done = new Channel(1);
        $firstHold = new Channel(1);
        $contender = function (Channel $done) use ($firstHold) {
            $acquired = TimeoutLocker::lock('lwt:live-guard', 0.3);
            $done->push(['acquired' => $acquired]);
            if ($acquired) {
                $busyUntil = microtime(true) + 0.35;
                while (microtime(true) < $busyUntil) {
                    // hold CPU without yielding
                }
                $firstHold->pop(-1); // the clean winner holds while asserted on
                TimeoutLocker::unlock('lwt:live-guard');
            }
        };
        $this->spawn(fn () => $contender($w1Done));
        $this->spawn(fn () => $contender($w2Done));
        SwooleCoroutine::sleep(0.05); // parked on the holder, budgets alive

        // The holder releases cleanly: its unlock wakes W1 and W2. The first
        // to run races the freed lock and holds it (busy critical section);
        // the other resumes with a spent budget and must fail WITHOUT
        // touching the new holder's channel.
        $hold->push(true);
        $r1 = $w1Done->pop(2.0);
        $r2 = $w2Done->pop(2.0);
        $this->assertIsArray($r1, 'W1 must finish');
        $this->assertIsArray($r2, 'W2 must finish');
        $this->assertCount(1, array_filter([$r1['acquired'], $r2['acquired']]), 'exactly one contender acquires the freed lock');

        // While that clean winner still holds, a fresh contender must WAIT,
        // never acquire: an instant acquisition here means the
        // expired-budget contender took the live holder's lock apart.
        $w3AcquiredAt = new Channel(1);
        $this->spawn(function () use ($w3AcquiredAt) {
            $acquired = TimeoutLocker::lock('lwt:live-guard', 1.0);
            $w3AcquiredAt->push(['acquired' => $acquired, 'at' => microtime(true)]);
        });
        SwooleCoroutine::sleep(0.15);
        $this->assertFalse($w3AcquiredAt->pop(0.01), 'no contender may acquire while the clean winner still holds');

        // Release the winner: the fresh contender acquires only after that.
        $releasedAt = microtime(true);
        $firstHold->push(true);
        $w3 = $w3AcquiredAt->pop(2.0);
        $this->assertIsArray($w3, 'the fresh contender must acquire after the release');
        $this->assertTrue($w3['acquired']);
        $this->assertGreaterThanOrEqual($releasedAt, $w3['at'], 'the fresh contender may only acquire after the release');
        TimeoutLocker::unlock('lwt:live-guard');
    }

    public function testTwoContendersOnOneOrphanRecoverWithASingleCleanHolder()
    {
        // H never unlocks: the lock is orphaned with two contenders parked.
        $hAcquired = new Channel(1);
        $hPark = new Channel(1);
        $this->spawn(function () use ($hAcquired, $hPark) {
            $this->assertTrue(TimeoutLocker::lock('lwt:orphan', 5.0));
            $hAcquired->push(true);
            $hPark->pop(-1);
            TimeoutLocker::unlock('lwt:orphan');
        });
        $this->assertTrue($hAcquired->pop(2.0), 'holder must acquire first');

        // W1's budget expires first: it takes the orphan over (isTimeout
        // path — a channel it really waited out) and its close wakes W2,
        // which re-races the fresh lock instead of hanging.
        $w1Done = new Channel(1);
        $w2Done = new Channel(1);
        $this->spawn(function () use ($w1Done) {
            $w1Done->push(['acquired' => TimeoutLocker::lock('lwt:orphan', 0.1)]);
        });
        $this->spawn(function () use ($w2Done) {
            $w2Done->push(['acquired' => TimeoutLocker::lock('lwt:orphan', 0.6)]);
        });

        SwooleCoroutine::sleep(0.35);
        $r1 = $w1Done->pop(2.0);
        $r2 = $w2Done->pop(2.0);
        $this->assertIsArray($r1, 'W1 must finish');
        $this->assertFalse($r1['acquired'], 'the first contender must surface the timeout (false at the primitive)');
        $this->assertIsArray($r2, 'W2 must finish');
        $this->assertTrue($r2['acquired'], 'the woken contender must re-race and acquire the fresh lock');
        TimeoutLocker::unlock('lwt:orphan');
    }

    private function spawn(callable $body): void
    {
        $cid = Coroutine::create(function () use ($body) {
            try {
                $body();
            } catch (Throwable $exception) {
                $this->fail(sprintf('scenario coroutine failed: %s', $exception->getMessage()));
            }
        });
        $this->assertGreaterThan(0, $cid, 'the scenario coroutine must have started');
        $this->coroutines[] = $cid;
    }
}
