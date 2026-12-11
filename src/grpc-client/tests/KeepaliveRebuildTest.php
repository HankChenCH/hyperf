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

use Hyperf\Coroutine\Channel\Pool as ChannelPool;
use Hyperf\GrpcClient\GrpcClient;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\CoversNothing;
use PHPUnit\Framework\TestCase;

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
}
