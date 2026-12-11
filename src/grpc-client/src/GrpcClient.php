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

    /**
     * Swoole reports a plain recv() timeout as errno 110 (ETIMEDOUT) — the
     * only recv-failure form that means "no data yet" rather than "the
     * connection is gone".
     */
    private const RECV_TIMEOUT_ERRNO = 110;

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

    /**
     * Close intent, independent of connection existence: once close() is
     * called it must stay observable even while the connection is already
     * torn down (e.g. between a keepalive death and a successful rebuild),
     * because the rebuild loop watches this flag and isConnected() no
     * longer holds in that window. Cleared by start() on a fresh lifecycle.
     */
    private bool $closed = false;

    /**
     * Death-to-rebuilt window: from the moment the connection is declared
     * dead until the rebuild succeeds. Stays true when the rebuild loop is
     * abandoned by close() — the client is gone for good in that lifecycle.
     */
    private bool $rebuilding = false;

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

        // Fresh connection lifecycle: a close() recorded while disconnected
        // (e.g. during a rebuild window of a previous lifecycle) no longer
        // applies.
        $this->closed = false;
        $this->rebuilding = false;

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

        $this->clearRecvChannels();
        return $shouldKill;
    }

    /**
     * Terminates every in-flight stream and recycles the channels. Close
     * flows negate pending pops with -1 (the existing 'No response' /
     * disconnect-exception semantics); the keepalive death teardown passes
     * true so pending pops end with the UNAVAILABLE notice instead.
     */
    private function clearRecvChannels(bool $withUnavailableNotice = false): void
    {
        if (empty($this->recvChannelMap)) {
            return;
        }
        foreach ($this->recvChannelMap as $channel) {
            // If this channel has pending pop, we should push a terminal to negate the pop.
            // Otherwise we should release it directly.
            while ($channel->stats()['consumer_num'] !== 0) {
                $channel->push($withUnavailableNotice ? new UnavailableNotice() : -1);
            }
            $this->channelPool->release($channel);
        }
        $this->recvChannelMap = [];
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
            if ($response instanceof UnavailableNotice) {
                // The liveness-death teardown already released the channel;
                // the notice itself is the terminal delivery.
                unset($this->recvChannelMap[$streamId]);
                return $response;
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
        if ($type === Status::WAIT_CLOSE || $type === Status::WAIT_CLOSE_FORCE) {
            // Record the close intent before any early return: while the
            // connection is already torn down (mid-rebuild window) the
            // rebuild loop must still observe the request.
            $this->closed = true;
        }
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
            // Keepalive liveness state, hosted by this receive loop (no
            // dedicated probe coroutine).
            $lastActivityAt = microtime(true);
            $pingSentAt = null;
            // Start the receive loop
            while (true) {
                $response = $this->getHttpClient()->recv();
                if ($response !== false) {
                    // Any frame arriving is read activity — the only
                    // liveness evidence visible to PHP (the PONG ack of a
                    // ping() is swallowed by Swoole and never surfaces).
                    $lastActivityAt = microtime(true);
                    $pingSentAt = null;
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
                } elseif (! $this->keepaliveEnabled || $this->waitStatus !== Status::WAIT_PENDDING) {
                    if ($this->ping()) {
                        continue;
                    }
                    // If no response, then close all the connection.
                    if ($this->closeRecv()) {
                        break;
                    }
                } else {
                    // Keepalive window: liveness = read activity within the
                    // confirmation window after a probe PING.
                    $now = microtime(true);
                    $dead = false;
                    if ($this->isTooManyPingsGoaway()) {
                        // too_many_pings self-protection: double the probe
                        // interval for this and all following connections.
                        $this->keepaliveInterval *= 2;
                        $dead = true;
                    } elseif ($this->getErrCode() !== self::RECV_TIMEOUT_ERRNO) {
                        // recv() failed without a timeout: the socket-level
                        // close surfaced (FIN/RST/EOF/GOAWAY with another
                        // code). A hard death needs no window — and treating
                        // it here keeps the loop from spinning on instantly
                        // failing recvs.
                        $dead = true;
                    } elseif ($pingSentAt !== null) {
                        if ($now - $pingSentAt >= $this->keepaliveConfirmTimeout) {
                            // No read activity within the confirmation
                            // window: the connection is declared dead.
                            $dead = true;
                        }
                    } elseif ($now - $lastActivityAt >= $this->keepaliveInterval
                        && (! empty($this->recvChannelMap) || $this->keepalivePermitWithoutStream)) {
                        // Silent for a full interval with streams to protect:
                        // probe. ping() is fire-and-forget, but its failure
                        // still exposes a hard-broken socket (an RST stays
                        // invisible to recv).
                        if (! $this->ping()) {
                            $dead = true;
                        } else {
                            $pingSentAt = $now;
                        }
                    }
                    if ($dead) {
                        // Declare death: tear the socket down even when the
                        // peer vanished silently (connected flag may still
                        // read true), end in-flight streams with the
                        // UNAVAILABLE notice, then rebuild.
                        $this->rebuilding = true;
                        $this->getHttpClient()->close();
                        $this->clearRecvChannels(true);
                        if (! $this->rebuildConnection()) {
                            break;
                        }
                        $this->rebuilding = false;
                        $lastActivityAt = microtime(true);
                        $pingSentAt = null;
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

    private function buildHttp2Client(?float $connectTimeout = null): SwooleHttp2Client
    {
        $httpClient = new SwooleHttp2Client($this->host, $this->port, $this->ssl);
        if ($connectTimeout === null) {
            $httpClient->set($this->options);
            return $httpClient;
        }
        // Rebuild attempts are bounded by their own connect timeout; a
        // caller-provided connect_timeout key keeps precedence.
        $httpClient->set(['connect_timeout' => $connectTimeout] + $this->options);
        return $httpClient;
    }

    /**
     * Whether the failed recv() was caused by a GOAWAY frame carrying the
     * too_many_pings signal: Swoole surfaces it as the HTTP/2 error code
     * ENHANCE_YOUR_CALM with the server's debug data as message (and marks
     * the client disconnected).
     */
    private function isTooManyPingsGoaway(): bool
    {
        if (! $this->httpClient instanceof SwooleHttp2Client) {
            return false;
        }
        return $this->httpClient->errCode === SWOOLE_HTTP2_ERROR_ENHANCE_YOUR_CALM
            && str_contains($this->httpClient->errMsg, 'too_many_pings');
    }

    /**
     * Whether a close has been requested: either flagged directly by
     * close() (works while disconnected) or via the wait status of an
     * in-flight close flow.
     */
    private function closeRequested(): bool
    {
        return $this->closed || $this->waitStatus !== Status::WAIT_PENDDING;
    }

    /**
     * Reconnects with the backoff model: each attempt is preceded by a wait
     * that grows from the initial backoff by the multiplier, capped at the
     * maximum, randomized by the jitter; the attempt itself is bounded by
     * the rebuild connect timeout. The failure counter is local to one death
     * episode, so a successful rebuild makes the next one start at the
     * initial backoff again. Returns false when a close was requested
     * meanwhile — the caller must abandon the loop. The close check is
     * flag-based, so a close() landing while disconnected (this very
     * window) is honored too.
     */
    private function rebuildConnection(): bool
    {
        for ($attempt = 1; ! $this->closeRequested(); ++$attempt) {
            $this->sleepInterruptibly($this->rebuildDelay($attempt));
            if ($this->closeRequested()) {
                return false;
            }
            $httpClient = $this->buildHttp2Client($this->rebuildConnectTimeout);
            if ($httpClient->connect()) {
                $this->httpClient = $httpClient;
                return true;
            }
        }
        return false;
    }

    /**
     * Wait before the given 1-based rebuild attempt: initial ×
     * multiplier^(n-1), capped at the max, randomized within ±jitter.
     */
    private function rebuildDelay(int $attempt): float
    {
        $delay = min($this->rebuildInitialBackoff * ($this->rebuildMultiplier ** ($attempt - 1)), $this->rebuildMaxBackoff);
        return $delay * (1 + $this->rebuildJitter * (mt_rand() / mt_getrandmax() * 2 - 1));
    }

    /**
     * Sleeps in slices so a close requested mid-backoff is noticed within
     * half a second instead of after the full (possibly minutes-long) wait.
     */
    private function sleepInterruptibly(float $seconds): void
    {
        $deadline = microtime(true) + $seconds;
        while (! $this->closeRequested() && ($remaining = $deadline - microtime(true)) > 0) {
            Coroutine::sleep(min(0.5, $remaining));
        }
    }
}
