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

namespace HyperfTest\GrpcClient\Stub;

use Hyperf\Coroutine\Channel\Pool as ChannelPool;
use Hyperf\Coroutine\Coroutine;
use Hyperf\Engine\Channel;
use Hyperf\GrpcClient\GrpcClient;

/**
 * A GrpcClient whose start() can park forever while already inside
 * BaseClient's start-lock critical section, letting a test hold the lock
 * from a coroutine that will never unlock — the waiter-visible equivalent
 * of a hard-killed lock holder (this runtime's Swoole has no
 * Coroutine::kill; parking on a channel nothing will ever push orphans
 * the lock exactly like one — the channel never closes, finally never
 * runs).
 */
class ParkableGrpcClient extends GrpcClient
{
    public int $startCount = 0;

    /**
     * Never pushed: popping it parks the holder for good. A test's
     * tearDown cancels the parked holder, which resumes it with false.
     */
    private Channel $park;

    public function __construct(private Channel $entered, private bool $parkInStart)
    {
        parent::__construct(new ChannelPool());
        $this->park = new Channel(1);
    }

    public function start(): bool
    {
        // Mirror the real client's idempotent re-entry: once started, later
        // critical sections return without redoing the work.
        if ($this->startCount > 0) {
            return true;
        }
        ++$this->startCount;
        $this->entered->push(Coroutine::id());
        if ($this->parkInStart) {
            $this->park->pop(-1);
        }
        return true;
    }
}
