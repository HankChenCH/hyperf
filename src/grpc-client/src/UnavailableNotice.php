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

use Hyperf\Grpc\StatusCode;
use Swoole\Http2\Response;

/**
 * Connection-death signaling object pushed into the channels of in-flight
 * streams when the keepalive probe has declared the connection dead.
 * Shaped as a trailers-only gRPC UNAVAILABLE response, so an in-flight
 * unary call surfaces grpc-status 14 through its normal status path. It
 * never travels on the socket — it only rides the in-process recv channel.
 */
final class UnavailableNotice extends Response
{
    public function __construct()
    {
        $this->statusCode = 503;
        $this->pipeline = false;
        $this->headers = [
            'grpc-status' => StatusCode::UNAVAILABLE,
            'grpc-message' => 'connection lost and rebuilding',
        ];
    }
}
