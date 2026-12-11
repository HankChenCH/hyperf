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

namespace Hyperf\GrpcClient;

use Hyperf\Engine\Channel;

/**
 * A coroutine contention lock with a bounded wait, modeled on
 * Hyperf\Coroutine\Locker's channel registry — the one difference being
 * the wait itself: Locker parks contenders in pop(-1), so when a holder
 * coroutine dies without unlocking (kill skips finally) the channel never
 * closes and every contender parks forever. Here a wait that outlives the
 * timeout presumes exactly that: the orphaned entry is taken over — the
 * registry slot is cleared and the dead channel closed, waking any further
 * contenders to race for a fresh lock — and the timed-out caller receives
 * null so it can fail with a clear error and retry successfully.
 *
 * Takeover only ever claims a channel the caller itself has waited on to
 * the end of its budget (the presumed-dead holder's); a budget that
 * expires before any wait simply fails the caller and leaves the lock
 * untouched. The presumption still cuts both ways: a budget shorter than a
 * legitimately slow holder's critical section means that waited-out
 * channel gets claimed while its holder progresses — the accepted
 * degradation of a bounded-wait lock. The budgets used by BaseClient are
 * therefore generous by default (lock_wait_timeout, 30s).
 */
final class TimeoutLocker
{
    /**
     * @var array<string, null|Channel>
     */
    private static array $channels = [];

    /**
     * Attempts to acquire the named lock, waiting at most $timeout seconds
     * while a holder is present. Returns the owned lock entry — the only
     * token unlock() accepts for the key — or null once the wait expires
     * (the holder is presumed dead; the next attempt starts from a fresh
     * lock).
     */
    public static function lock(string $key, float $timeout): ?Channel
    {
        $deadline = microtime(true) + $timeout;
        while (true) {
            $channel = self::$channels[$key] ?? null;
            if (! $channel instanceof Channel) {
                $owned = new Channel(1);
                self::$channels[$key] = $owned;
                return $owned;
            }
            $remaining = $deadline - microtime(true);
            if ($remaining <= 0) {
                // The budget expired without any wait on this channel: fail
                // the caller untouched. The slot here can only be a live
                // holder's channel (a freed one is handled by the create
                // branch) — and takeover is reserved for channels this
                // caller has actually waited out (isTimeout below), never
                // for a lock it merely observed.
                return null;
            }
            $channel->pop($remaining);
            if ($channel->isTimeout()) {
                self::takeOver($key, $channel);
                return null;
            }
            // The holder unlocked (channel closed): race for the fresh lock
            // like any other contender — no error, this is the normal path.
        }
    }

    /**
     * Releases the lock only if $owned is still the entry registered for
     * the key. A stale token — a holder whose entry was taken over by a
     * contender after it waited out its budget — releases nothing: the slot
     * now belongs to a successor's fresh channel, and closing it would let
     * a further contender acquire a lock that successor still holds.
     */
    public static function unlock(string $key, ?Channel $owned): void
    {
        if ($owned instanceof Channel && self::$channels[$key] === $owned) {
            self::$channels[$key] = null;
            $owned->close();
        }
    }

    /**
     * Breaks an orphaned lock open: the registry slot is released first (a
     * contender waking from the close must not see a stale entry), then the
     * channel is closed to wake whoever is still parked on it. The identity
     * guard keeps a contender whose wait timed out in the same instant as
     * another's takeover from clearing a successor's fresh entry.
     */
    private static function takeOver(string $key, Channel $channel): void
    {
        if (self::$channels[$key] === $channel) {
            self::$channels[$key] = null;
            $channel->close();
        }
    }
}
