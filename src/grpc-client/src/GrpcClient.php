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

use Hyperf\Coroutine\Channel\Pool as ChannelPool;
use Hyperf\Coroutine\Coroutine;
use Hyperf\Engine\Channel;
use Hyperf\Grpc\StatusCode;
use Hyperf\GrpcClient\Exception\GrpcClientException;
use InvalidArgumentException;
use RuntimeException;
use Swoole\Coroutine\Http2\Client as SwooleHttp2Client;
use Swoole\Http2\Response;

class GrpcClient
{
    public const GRPC_DEFAULT_TIMEOUT = 3.0;

    /**
     * Probe interval floor in seconds. Matches the official client's Time
     * clamping: a shorter interval would turn keepalive probing into a
     * request flood.
     */
    public const MIN_KEEPALIVE_INTERVAL = 10;

    private string $host;

    private int $port;

    private array $options = [];

    private float $timeout;

    private bool $sendYield = false;

    private bool $ssl = false;

    /**
     * Keepalive liveness configuration. Off by default: without keepalive
     * options the connection behavior is exactly as without this feature.
     */
    private bool $keepaliveEnabled = false;

    private float $keepaliveInterval = 30.0;

    private float $keepaliveConfirmTimeout = 20.0;

    private bool $keepalivePermitWithoutStream = false;

    /**
     * Rebuild policy: waits grow from the initial backoff by the multiplier,
     * capped at the maximum, each randomized by the jitter ratio; a
     * connection attempt itself is bounded by its own connect timeout.
     */
    private float $rebuildInitialBackoff = 1.0;

    private float $rebuildMultiplier = 1.6;

    private float $rebuildMaxBackoff = 120.0;

    private float $rebuildJitter = 0.2;

    private float $rebuildConnectTimeout = 20.0;

    /**
     * The main coroutine id of the client.
     */
    private int $mainCoroutineId = 0;

    private ?SwooleHttp2Client $httpClient = null;

    private int $recvCoroutineId = 0;

    private int $sendCoroutineId = 0;

    /**
     * The hashMap of channels [streamId => response channel].
     * @var Channel[]
     */
    private array $recvChannelMap = [];

    private int $waitStatus = Status::WAIT_PENDDING;

    private ?Channel $waitYield = null;

    /**
     * The channel to proxy send data from all of the coroutine.
     */
    private ?Channel $sendChannel = null;

    /**
     * The channel to get the current send stream id (as ret val).
     */
    private ?Channel $sendResultChannel = null;

    public function __construct(private ChannelPool $channelPool)
    {
    }

    public function set(string $hostname, array $options = [])
    {
        $parts = parse_url($hostname);
        if (! $parts || ! isset($parts['host']) || ! $parts['port']) {
            throw new InvalidArgumentException("The hostname {$hostname} is illegal!");
        }
        $this->host = $parts['host'];
        $this->port = (int) $parts['port'];

        $defaultOptions = [
            'timeout' => self::GRPC_DEFAULT_TIMEOUT,
            'send_yield' => false,
            'ssl' => false,
            'ssl_host_name' => '',
            'credentials' => null,
        ];
        $this->options = $options + $defaultOptions;
        $this->timeout = &$this->options['timeout'];
        $this->sendYield = &$this->options['send_yield'];
        $this->ssl = $this->options['ssl'] || $this->options['ssl_host_name'];
        $this->loadKeepaliveOptions();
    }

    public function start(): bool
    {
        if ($this->recvCoroutineId !== 0 || $this->sendCoroutineId !== 0) { // Client already started
            return true;
        }
        if (! Coroutine::inCoroutine()) {
            throw new RuntimeException('Client must be started in coroutine.');
        }
        if (! $this->getHttpClient()->connect()) {
            throw new GrpcClientException('Connect failed, error=' . $this->getHttpClient()->errMsg, $this->getHttpClient()->errCode);
        }

        $this->mainCoroutineId = Coroutine::id();

        $this->runReceiveCoroutine();
        $this->runSendCoroutine();

        return true;
    }

    public function close($yield = false): bool
    {
        return $this->wait(Status::WAIT_CLOSE_FORCE, $yield);
    }

    public function closeRecv()
    {
        if ($this->waitStatus) {
            $shouldKill = true;
        } else {
            $shouldKill = ! $this->getHttpClient()->connect();
        }
        if ($shouldKill) {
            // Set `connected` of http client to `false`
            $this->getHttpClient()->close();
        }

        // Clear the receive channel map
        if (! empty($this->recvChannelMap)) {
            foreach ($this->recvChannelMap as $channel) {
                // If this channel has pending pop, we should push 'false' to negate the pop.
                // Otherwise we should release it directly.
                while ($channel->stats()['consumer_num'] !== 0) {
                    $channel->push(-1);
                }
                $this->channelPool->release($channel);
            }
            $this->recvChannelMap = [];
        }
        return $shouldKill;
    }

    public function isConnected(): bool
    {
        return (bool) $this->httpClient?->connected;
    }

    public function isStreamExist(int $streamId): bool
    {
        return isset($this->recvChannelMap[$streamId]);
    }

    public function isRunning(): bool
    {
        return $this->recvCoroutineId > 0 && ($this->sendYield === false || $this->sendCoroutineId > 0);
    }

    public function getHttpClient(): SwooleHttp2Client
    {
        if (! $this->httpClient instanceof SwooleHttp2Client) {
            $this->httpClient = $this->buildHttp2Client();
        }
        return $this->httpClient;
    }

    /**
     * Open a stream and return the id.
     * @param mixed $data
     */
    public function openStream(
        string $path,
        $data = '',
        string $method = '',
        bool $usePipelineRead = false,
        array $metadata = []
    ): int {
        $request = new Request($path);
        if ($data) {
            $request->data = $data;
        }
        $request->headers = $request->headers + $metadata;
        $request->pipeline = true;
        if ($usePipelineRead) {
            $request->usePipelineRead = true;
        }

        return $this->send($request);
    }

    public function send(Request $request): int
    {
        if (! $this->isConnected()) {
            return 0;
        }
        if ($this->sendYield === true) {
            $this->sendChannel->push($request);
            $streamId = $this->sendResultChannel->pop();
        } else {
            $streamId = $this->getHttpClient()->send($request);
        }
        if ($streamId === false) {
            throw new GrpcClientException('Failed to send the request to server', StatusCode::INTERNAL);
        }
        if ($streamId > 0) {
            $this->recvChannelMap[$streamId] = $this->channelPool->get();
        }

        return $streamId;
    }

    public function write(int $streamId, $data, bool $end = false)
    {
        if ($this->sendYield === true) {
            return $this->sendChannel->push([$streamId, $data, $end])
                && $this->sendResultChannel->pop();
        }
        return $this->getHttpClient()->write($streamId, $data, $end);
    }

    public function recv(int $streamId, ?float $timeout = null)
    {
        if (! $this->isConnected() || $streamId <= 0 || ! $this->isStreamExist($streamId)) {
            return false;
        }
        $channel = $this->recvChannelMap[$streamId] ?? null;
        if ($channel instanceof Channel) {
            $response = $channel->pop($timeout === null ? $this->timeout : $timeout);
            if ($response === -1) {
                unset($this->recvChannelMap[$streamId]);
                return false;
            }
            // Unset recvChannelMap arfter recv
            if (($response === false && $channel->errCode === SWOOLE_CHANNEL_TIMEOUT) || ($response instanceof Response && ! $response->pipeline)) {
                unset($this->recvChannelMap[$streamId]);
                if (! $channel->isEmpty()) {
                    $channel->pop();
                }
                $this->channelPool->push($channel);
            }

            return $response;
        }

        return false;
    }

    public function getErrCode(): int
    {
        return $this->httpClient ? $this->httpClient->errCode : 0;
    }

    /**
     * Effective probe interval in seconds. Starts at the configured (floored)
     * value and doubles each time a GOAWAY(too_many_pings) is received, so
     * the library's own probing never re-triggers the server's protection.
     */
    public function getKeepaliveInterval(): int
    {
        return (int) ceil($this->keepaliveInterval);
    }

    /**
     * Parses the keepalive options into instance state. Unset options keep
     * their defaults (keepalive off = zero behavior change); unknown keys
     * keep flowing through to the underlying client untouched. Malformed
     * values fail here with the option name and value in the message — a bad
     * number must never silently poison the background probe/rebuild loops.
     */
    private function loadKeepaliveOptions(): void
    {
        $this->keepaliveEnabled = (bool) ($this->options['keepalive_enabled'] ?? false);
        $this->keepaliveInterval = $this->requirePositiveNumber('keepalive_interval', 30.0);
        if ($this->keepaliveInterval < self::MIN_KEEPALIVE_INTERVAL) {
            $this->keepaliveInterval = self::MIN_KEEPALIVE_INTERVAL;
        }
        $this->keepaliveConfirmTimeout = $this->requirePositiveNumber('keepalive_confirm_timeout', 20.0);
        $this->keepalivePermitWithoutStream = (bool) ($this->options['keepalive_permit_without_stream'] ?? false);
        $this->rebuildInitialBackoff = $this->requirePositiveNumber('keepalive_rebuild_initial_backoff', 1.0);
        $this->rebuildMultiplier = $this->requirePositiveNumber('keepalive_rebuild_multiplier', 1.6);
        if ($this->rebuildMultiplier < 1.0) {
            throw new InvalidArgumentException(sprintf(
                'Option keepalive_rebuild_multiplier must be at least 1.0, got %s',
                var_export($this->options['keepalive_rebuild_multiplier'], true)
            ));
        }
        $this->rebuildMaxBackoff = $this->requirePositiveNumber('keepalive_rebuild_max_backoff', 120.0);
        $jitter = $this->options['keepalive_rebuild_jitter'] ?? 0.2;
        if (! is_int($jitter) && ! is_float($jitter)) {
            throw new InvalidArgumentException(sprintf(
                'Option keepalive_rebuild_jitter must be a number, got %s',
                var_export($jitter, true)
            ));
        }
        if ($jitter < 0 || $jitter > 1) {
            throw new InvalidArgumentException(sprintf(
                'Option keepalive_rebuild_jitter must be between 0 and 1, got %s',
                var_export($jitter, true)
            ));
        }
        $this->rebuildJitter = (float) $jitter;
        $this->rebuildConnectTimeout = $this->requirePositiveNumber('keepalive_rebuild_connect_timeout', 20.0);
    }

    /**
     * Reads a positive numeric option (seconds / ratio), failing with the
     * option name and offending value in the message.
     */
    private function requirePositiveNumber(string $option, float $default): float
    {
        $value = $this->options[$option] ?? $default;
        if (! is_int($value) && ! is_float($value)) {
            throw new InvalidArgumentException(sprintf(
                'Option %s must be a number, got %s',
                $option,
                var_export($value, true)
            ));
        }
        if ($value <= 0) {
            throw new InvalidArgumentException(sprintf(
                'Option %s must be a positive number, got %s',
                $option,
                var_export($value, true)
            ));
        }
        return (float) $value;
    }

    public function ping(): bool
    {
        return $this->getHttpClient()->ping();
    }

    /**
     * @param bool|float $yield
     */
    private function wait(int $type, $yield = true): bool
    {
        if (! $this->isConnected()) {
            return false;
        }
        $this->waitStatus = $type;
        if ($this->waitStatus === Status::WAIT_CLOSE) {
            return $this->yield($yield);
        }
        $this->getHttpClient()->close();
        $result = $this->sendYield ? $this->sendChannel->push(0) : true;
        if ($result === true) {
            $this->yield($yield);
        }
        return $result;
    }

    /**
     * @param bool|float $yield
     */
    private function yield($yield = true)
    {
        $yield = $yield === true ? -1 : $yield;
        if ($yield) {
            $this->waitYield = $this->channelPool->get();
            return $this->waitYield->pop($yield);
        }
    }

    private function runReceiveCoroutine()
    {
        // Receive wait
        Coroutine::create(function () {
            $this->recvCoroutineId = Coroutine::id();
            // Start the receive loop
            while (true) {
                $response = $this->getHttpClient()->recv();
                if ($response !== false) {
                    $streamId = $response->streamId;
                    if (! $this->isStreamExist($streamId)) {
                        continue;
                    }
                    // Force close.
                    if ($this->waitStatus === Status::WAIT_CLOSE_FORCE) {
                        if ($this->closeRecv()) {
                            break;
                        }
                    }
                    $channel = $this->recvChannelMap[$streamId];
                    $channel->push($response);
                    // If wait status is equal to WAIT_CLOSE, and no coroutine is waiting, then break the recv loop.
                    if ($this->waitStatus === Status::WAIT_CLOSE && empty($this->recvChannelMap)) {
                        break;
                    }
                } else {
                    if ($this->ping()) {
                        continue;
                    }
                    // If no response, then close all the connection.
                    if ($this->closeRecv()) {
                        break;
                    }
                }
            }

            // The receive coroutine is closed, notity the status to main coroutine.
            if ($this->waitYield instanceof Channel) {
                $this->waitYield->push(true);
                $this->channelPool->release($this->waitYield);
                $this->waitYield = null;
            }

            // Reset the properties.
            $this->recvCoroutineId = 0;
            $this->mainCoroutineId = 0;
            $this->waitStatus = Status::WAIT_PENDDING;
            $this->waitYield = null;
        });
    }

    private function runSendCoroutine()
    {
        if (! $this->sendYield) {
            return;
        }
        Coroutine::create(function () {
            $this->sendCoroutineId = Coroutine::id();
            $this->sendChannel = $this->channelPool->get();
            $this->sendResultChannel = $this->channelPool->get();
            while (true) {
                $data = $this->sendChannel->pop();
                if ($data === 0) {
                    break;
                }
                if ($data instanceof Request) {
                    $result = $this->getHttpClient()->send($data);
                } else {
                    $result = $this->getHttpClient()->write(...$data);
                }
                $this->sendResultChannel->push($result);
            }
            $this->sendCoroutineId = 0;
        });
    }

    private function buildHttp2Client(): SwooleHttp2Client
    {
        $httpClient = new SwooleHttp2Client($this->host, $this->port, $this->ssl);
        $httpClient->set($this->options);
        return $httpClient;
    }
}
