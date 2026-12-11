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

namespace HyperfTest\GrpcClient\Mock;

use Grpc\UserReply;
use Hyperf\Coroutine\Coroutine;
use Hyperf\Grpc\Parser;
use RuntimeException;
use Swoole\Coroutine\Socket;

/**
 * Raw HTTP/2 (h2c) coroutine mock server for keepalive/rebuild scenarios.
 *
 * Frame-level control is the point: Swoole's HTTP server cannot observe or
 * emit PING/GOAWAY frames, and half-open simulation (accept then silence,
 * never RST/FIN — the in-process equivalent of suspending the peer with
 * SIGSTOP) must be expressed at the wire level. Each connection gets a
 * connection id (accept order); the tests steer behavior through the policy
 * methods below.
 */
class Http2MockServer
{
    public const HTTP2_FRAME_SETTINGS = 0x4;

    public const HTTP2_FRAME_HEADERS = 0x1;

    public const HTTP2_FRAME_DATA = 0x0;

    public const HTTP2_FRAME_PING = 0x6;

    public const HTTP2_FRAME_GOAWAY = 0x7;

    public const FLAG_ACK = 0x1;

    public const FLAG_END_STREAM = 0x1;

    public const FLAG_END_HEADERS = 0x4;

    private const PREFACE = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

    private const ENHANCE_YOUR_CALM = 0x0B;

    private ?Socket $listener = null;

    /**
     * @var array<int, Socket>
     */
    private array $connections = [];

    /**
     * @var array<int, bool> connection id => respond to request DATA on it
     */
    private array $respondOnConnection = [];

    /**
     * @var array<int, bool> connection id => send GOAWAY(too_many_pings) once, after the next response
     */
    private array $goawayAfterResponse = [];

    /**
     * @var array<int, float> connection id => seconds to wait before answering
     */
    private array $delayOnConnection = [];

    /**
     * Whether the NEXT accepted connection gets the GOAWAY-after-response treatment.
     */
    private bool $goawayAfterResponseForNew = false;

    /**
     * @var array<int, float> connection id => accept time
     */
    private array $acceptTimes = [];

    /**
     * @var array<int, array<int, float>> connection id => client PING arrival times
     */
    private array $pingTimes = [];

    private bool $serveNewConnections = true;

    private bool $refuseNewConnections = false;

    private int $connectionSequence = 0;

    public function __construct(private string $host, private int $port)
    {
        $listener = new Socket(AF_INET, SOCK_STREAM, 0);
        $listener->setOption(SOL_SOCKET, SO_REUSEADDR, true);
        if (! $listener->bind($this->host, $this->port) || ! $listener->listen(64)) {
            $listener->close();
            throw new RuntimeException(sprintf('Http2MockServer failed to listen on %s:%d', $this->host, $this->port));
        }
        $this->listener = $listener;
        Coroutine::create(function () use ($listener) {
            while (true) {
                $connection = $listener->accept();
                if ($connection === false) {
                    break;
                }
                Coroutine::create(fn () => $this->handle($connection));
            }
        });
    }

    /**
     * Existing connections keep being served and future ones start served.
     */
    public function serveAll(): void
    {
        $this->serveNewConnections = true;
        $this->refuseNewConnections = false;
        foreach (array_keys($this->connections) as $id) {
            $this->respondOnConnection[$id] = true;
        }
    }

    /**
     * Half-open simulation: existing connections go silent (frames are read
     * but nothing is ever answered, no RST/FIN), while new connections start
     * served — the rebuilt connection lands on a healthy server.
     */
    public function silenceCurrentConnections(): void
    {
        foreach (array_keys($this->connections) as $id) {
            $this->respondOnConnection[$id] = false;
        }
    }

    /**
     * Hostile-server simulation: existing connections are closed cleanly
     * (FIN — an instant hard death for the client), and every later accept
     * is answered with an RST so the client's connect() attempt fails fast.
     */
    public function refuse(): void
    {
        $this->refuseNewConnections = true;
        $this->serveNewConnections = false;
        foreach ($this->connections as $id => $connection) {
            $connection->close();
        }
    }

    /**
     * Slow-server simulation: existing connections answer only after the
     * given delay (connection stays healthy, frames keep flowing) — the
     * client's requests hit their own receive timeout while the connection
     * itself stays alive. Passing 0 restores immediate answers.
     */
    public function delayCurrentConnections(float $seconds): void
    {
        foreach (array_keys($this->connections) as $id) {
            $this->delayOnConnection[$id] = $seconds;
        }
    }

    /**
     * After the next served response on each existing connection — and on
     * the next connection to be accepted — send
     * GOAWAY(ENHANCE_YOUR_CALM, "too_many_pings") and hold the connection
     * open (no FIN). Later connections are served normally.
     */
    public function sendGoawayTooManyPingsAfterNextResponse(): void
    {
        $this->goawayAfterResponseForNew = true;
        foreach (array_keys($this->connections) as $id) {
            $this->goawayAfterResponse[$id] = true;
        }
    }

    public function connectionCount(): int
    {
        return $this->connectionSequence;
    }

    /**
     * @return float[]
     */
    public function acceptTimes(): array
    {
        return array_values($this->acceptTimes);
    }

    public function pingCount(?int $connectionId = null): int
    {
        return count($this->pingTimesOf($connectionId));
    }

    /**
     * @return float[]
     */
    public function pingTimes(?int $connectionId = null): array
    {
        return $this->pingTimesOf($connectionId);
    }

    public function resetStats(): void
    {
        $this->acceptTimes = [];
        $this->pingTimes = [];
        $this->connectionSequence = 0;
        $this->connections = [];
        $this->respondOnConnection = [];
        $this->goawayAfterResponse = [];
        $this->goawayAfterResponseForNew = false;
        $this->delayOnConnection = [];
    }

    public function stop(): void
    {
        $this->listener?->close();
        $this->listener = null;
        foreach ($this->connections as $connection) {
            $connection->close();
        }
        $this->connections = [];
    }

    /**
     * @return float[]
     */
    private function pingTimesOf(?int $connectionId): array
    {
        return $connectionId === null
            ? array_merge(...array_values($this->pingTimes ?: [[]]))
            : ($this->pingTimes[$connectionId] ?? []);
    }

    private function handle(Socket $connection): void
    {
        // Refused connections are counted and timestamped too: the RST'd
        // accepts are exactly the observation points of the rebuild loop.
        $id = ++$this->connectionSequence;
        $this->acceptTimes[$id] = microtime(true);
        if ($this->refuseNewConnections) {
            // RST the backlog connection: the client's connect() fails fast.
            $connection->setOption(SOL_SOCKET, SO_LINGER, ['l_onoff' => 1, 'l_linger' => 0]);
            $connection->close();
            return;
        }

        $this->connections[$id] = $connection;
        $this->respondOnConnection[$id] = $this->serveNewConnections;
        $this->goawayAfterResponse[$id] = $this->goawayAfterResponseForNew;
        $this->goawayAfterResponseForNew = false;

        if (! $this->readPreface($connection)) {
            $connection->close();
            $this->forget($id);
            return;
        }
        $connection->send($this->frame(self::HTTP2_FRAME_SETTINGS, 0, 0, ''));

        $buffer = '';
        $lastStreamId = 0;
        $respondedStreams = [];
        while (true) {
            while (strlen($buffer) >= 9) {
                $length = unpack('N', "\0" . substr($buffer, 0, 3))[1];
                $type = ord($buffer[3]);
                $flags = ord($buffer[4]);
                $streamId = unpack('N', substr($buffer, 5, 4))[1] & 0x7FFFFFFF;
                if (strlen($buffer) < 9 + $length) {
                    break;
                }
                $payload = substr($buffer, 9, $length);
                $buffer = substr($buffer, 9 + $length);
                $lastStreamId = max($lastStreamId, $streamId);

                if ($type === self::HTTP2_FRAME_SETTINGS && ($flags & self::FLAG_ACK) === 0) {
                    $connection->send($this->frame(self::HTTP2_FRAME_SETTINGS, self::FLAG_ACK, 0, ''));
                }
                if ($type === self::HTTP2_FRAME_PING && ($flags & self::FLAG_ACK) === 0) {
                    $this->pingTimes[$id][] = microtime(true);
                    $connection->send($this->frame(self::HTTP2_FRAME_PING, self::FLAG_ACK, 0, $payload));
                }
                if ($type === self::HTTP2_FRAME_DATA && ! isset($respondedStreams[$streamId])) {
                    // GrpcClient unary requests arrive as HEADERS + DATA
                    // without END_STREAM: answer as soon as DATA is seen.
                    $respondedStreams[$streamId] = true;
                    if ($this->respondOnConnection[$id] ?? false) {
                        $delay = $this->delayOnConnection[$id] ?? 0;
                        if ($delay > 0) {
                            Coroutine::sleep($delay);
                        }
                        $this->respond($connection, $streamId);
                        if ($this->goawayAfterResponse[$id] ?? false) {
                            $this->goawayAfterResponse[$id] = false;
                            $goawayPayload = pack('NN', $lastStreamId, self::ENHANCE_YOUR_CALM) . 'too_many_pings';
                            $connection->send($this->frame(self::HTTP2_FRAME_GOAWAY, 0, 0, $goawayPayload));
                        }
                    }
                }
            }
            $chunk = $connection->recv(64 * 1024, 35.0);
            if ($chunk === '' || $chunk === false) {
                break;
            }
            $buffer .= $chunk;
        }
        $this->forget($id);
    }

    private function respond(Socket $connection, int $streamId): void
    {
        // HEADERS: :status 200 (HPACK static index 8) + content-type.
        $headers = "\x88" . self::hpackLiteral('content-type', 'application/grpc');
        $connection->send($this->frame(self::HTTP2_FRAME_HEADERS, self::FLAG_END_HEADERS, $streamId, $headers));
        // DATA: one gRPC length-prefixed message.
        $connection->send($this->frame(self::HTTP2_FRAME_DATA, 0, $streamId, Parser::serializeMessage(new UserReply())));
        // Trailers: grpc-status 0, END_STREAM.
        $trailers = self::hpackLiteral('grpc-status', '0');
        $connection->send($this->frame(self::HTTP2_FRAME_HEADERS, self::FLAG_END_HEADERS | self::FLAG_END_STREAM, $streamId, $trailers));
    }

    private function readPreface(Socket $connection): bool
    {
        $buffer = '';
        while (strlen($buffer) < strlen(self::PREFACE)) {
            $chunk = $connection->recv(strlen(self::PREFACE) - strlen($buffer), 5.0);
            if ($chunk === '' || $chunk === false) {
                return false;
            }
            $buffer .= $chunk;
        }
        return $buffer === self::PREFACE;
    }

    private function forget(int $id): void
    {
        unset($this->connections[$id], $this->respondOnConnection[$id], $this->goawayAfterResponse[$id]);
    }

    private function frame(int $type, int $flags, int $streamId, string $payload): string
    {
        return substr(pack('N', strlen($payload)), 1) . pack('C', $type) . pack('C', $flags) . pack('N', $streamId) . $payload;
    }

    /**
     * HPACK literal header field without indexing, new name — the minimal
     * encoding Swoole's HPACK decoder accepts.
     */
    private static function hpackLiteral(string $name, string $value): string
    {
        return "\x00" . chr(strlen($name)) . $name . chr(strlen($value)) . $value;
    }
}
