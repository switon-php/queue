<?php

declare(strict_types=1);

namespace Switon\Queue\Command;

use Switon\Core\Attribute\AiEntry;
use Switon\Core\Attribute\Autowired;
use Switon\Core\ConsoleInterface;
use Switon\Core\Json;
use Switon\Core\RandomInterface;
use Switon\Queue\JobDiscoveryInterface;
use Switon\Queue\QueueEnvelope;
use Switon\Queue\QueueInterface;
use Switon\Redis\ClientInterface;
use Throwable;

use function array_filter;
use function array_map;
use function array_unique;
use function array_values;
use function count;
use function explode;
use function is_array;
use function is_string;
use function microtime;
use function usleep;

/**
 * CLI entrypoints for `queue:stats`, `queue:push`, `queue:run`, `queue:work`, and `queue:migrate-due`.
 *
 * Run a separate migration loop alongside workers for delayed delivery.
 *
 * Road-signs:
 * - queue names and job bindings: JobDiscoveryInterface
 * - message delivery and delayed promotion: QueueInterface
 * - synchronous dispatch failures: QueueFailed
 * - asynchronous runner outcomes: RunnerFinished
 *
 * @see \Switon\Queue\JobDiscoveryInterface
 * @see \Switon\Queue\QueueInterface
 * @see \Switon\Queue\Event\QueueFailed
 * @see \Switon\Executor\Event\RunnerFinished
 */
#[AiEntry('queue-worker', 'worker', 'queue-consumer')]
class QueueCommand
{
    #[Autowired] protected ConsoleInterface $console;
    #[Autowired] protected QueueInterface $queue;
    #[Autowired] protected JobDiscoveryInterface $jobDiscovery;
    #[Autowired] protected ClientInterface $redisQueue;
    #[Autowired] protected RandomInterface $random;

    /** Shows queue stats; default command target. */
    public function defaultAction(string $queue = '', bool $json = true): int
    {
        return $this->statsAction($queue, $json);
    }

    /** Shows queue stats as JSON or table output. */
    public function statsAction(string $queue = '', bool $json = true): int
    {
        $queue = trim($queue);
        if ($queue === '') {
            return $this->console->error('Usage: queue:stats <queue>');
        }

        $stats = $this->queue->stats($queue);
        if ($json) {
            $this->console->writeLn(Json::stringify($stats));
            return 0;
        }

        $this->console->table(
            ['queue', 'ready', 'delayed', 'failed'],
            [[
                $stats['queue'],
                $stats['ready'],
                $stats['delayed'],
                $stats['failed'],
            ]]
        );

        return 0;
    }

    /** Push a JSON object or array to an explicit logical queue. */
    public function pushAction(string $queue = '', string $body = '{}', int $delay = 0): int
    {
        $queue = trim($queue);
        if ($queue === '') {
            return $this->console->error('Usage: queue:push <queue>');
        }

        try {
            $payload = Json::parse($body);
            if (!is_array($payload)) {
                return $this->console->error('Body must be a JSON object or array.');
            }
            $id = $this->queue->push($queue, QueueEnvelope::of($payload), $delay);
            $this->console->writeLn('queued: ' . $id);
            return 0;
        } catch (Throwable $e) {
            return $this->console->error('Push failed: {message}', ['message' => $e->getMessage()]);
        }
    }

    /** Wait up to one second for a ready message. An empty poll also returns exit code zero. */
    public function runAction(string $queue = ''): int
    {
        $names = $this->parseQueueNames($queue);
        if ($names === []) {
            $names = $this->jobDiscovery->queues();
        }
        if ($names === []) {
            return $this->console->error('No queues discovered.');
        }

        try {
            $target = count($names) === 1 ? $names[0] : $names;
            $envelope = $this->queue->pull($target, 1);
            if ($envelope !== null) {
                $this->queue->consume($envelope);
            }

            return 0;
        } catch (Throwable $e) {
            return $this->console->error('Run failed: {message}', ['message' => $e->getMessage()]);
        }
    }

    /**
     * Consume ready messages continuously. Run delayed migration separately.
     * Sleep after an empty poll or worker error. Failed messages are never requeued here.
     */
    public function workAction(string $queue = '', int $timeout = 0, int $sleepMs = 200): int
    {
        $names = $this->parseQueueNames($queue);
        if ($names === []) {
            $names = $this->jobDiscovery->queues();
        }
        if ($names === []) {
            return $this->console->error('No queues discovered.');
        }

        $target = count($names) === 1 ? $names[0] : $names;

        for (; ;) {
            try {
                $envelope = $this->queue->pull($target, $timeout);
                if ($envelope === null) {
                    if ($sleepMs > 0) {
                        usleep($sleepMs * 1000);
                    }
                    continue;
                }

                $this->queue->consume($envelope);
            } catch (Throwable $e) {
                $this->console->error('Worker error: {message}', ['message' => $e->getMessage()]);
                if ($sleepMs > 0) {
                    usleep($sleepMs * 1000);
                }
            }
        }
    }

    /** Continuously promote delayed messages. Use a separate lockKey per independent queue group. */
    public function migrateDueAction(
        string $queue = '',
        int    $sleepMs = 200,
        int    $lockTtl = 15,
        int    $renewEveryMs = 4000,
        int    $limit = 100,
        string $lockKey = 'queue:delay:migrator:leader'
    ): int {
        $names = $this->parseQueueNames($queue);
        if ($names === []) {
            $names = $this->jobDiscovery->queues();
        }
        if ($names === []) {
            return $this->console->error('No queues discovered.');
        }

        if ($lockTtl < 3) {
            return $this->console->error('lockTtl must be >= 3 seconds.');
        }
        if ($renewEveryMs < 200) {
            return $this->console->error('renewEveryMs must be >= 200.');
        }
        if ($limit <= 0) {
            return $this->console->error('limit must be > 0.');
        }

        $token = $this->random->uuid();
        $target = count($names) === 1 ? $names[0] : $names;
        $isLeader = false;
        $lastRenewAtMs = 0;

        for (; ;) {
            try {
                if (!$isLeader) {
                    $isLeader = $this->tryAcquireLeaderLock($lockKey, $token, $lockTtl);
                    if (!$isLeader) {
                        if ($sleepMs > 0) {
                            usleep($sleepMs * 1000);
                        }
                        continue;
                    }

                    $lastRenewAtMs = $this->nowMs();
                }

                $migrated = $this->queue->migrateDue($target, $limit);
                if ($this->nowMs() - $lastRenewAtMs >= $renewEveryMs) {
                    if (!$this->renewLeaderLock($lockKey, $token, $lockTtl)) {
                        $isLeader = false;
                        if ($sleepMs > 0) {
                            usleep($sleepMs * 1000);
                        }
                        continue;
                    }
                    $lastRenewAtMs = $this->nowMs();
                }

                if ($migrated <= 0 && $sleepMs > 0) {
                    usleep($sleepMs * 1000);
                }
            } catch (Throwable $e) {
                $releaseFailure = null;
                if ($isLeader) {
                    $isLeader = false;
                    try {
                        $this->releaseLeaderLock($lockKey, $token);
                    } catch (Throwable $releaseError) {
                        $releaseFailure = $releaseError;
                    }
                }

                $this->console->error('Delay worker error: {message}', ['message' => $e->getMessage()]);
                if ($releaseFailure !== null) {
                    $this->console->error('Delay lock release failed: {message}', ['message' => $releaseFailure->getMessage()]);
                }

                if ($sleepMs > 0) {
                    usleep($sleepMs * 1000);
                }
            }
        }
    }

    /** @return list<string> */
    protected function parseQueueNames(string $queues): array
    {
        if ($queues === '') {
            return [];
        }

        $parts = array_map(trim(...), explode(',', $queues));

        return array_values(array_unique(array_filter($parts, static fn (string $s): bool => $s !== '')));
    }

    protected function tryAcquireLeaderLock(string $key, string $token, int $ttl): bool
    {
        $result = $this->redisQueue->set($key, $token, ['NX', 'EX' => $ttl]);
        return $result === true || $result === 'OK';
    }

    protected function renewLeaderLock(string $key, string $token, int $ttl): bool
    {
        $owner = $this->redisQueue->get($key);
        if (!is_string($owner) || $owner !== $token) {
            return false;
        }

        $result = $this->redisQueue->expire($key, $ttl);
        return $result === true;
    }

    protected function releaseLeaderLock(string $key, string $token): void
    {
        $owner = $this->redisQueue->get($key);
        if (!is_string($owner) || $owner !== $token) {
            return;
        }

        $this->redisQueue->del($key);
    }

    protected function nowMs(): int
    {
        return (int)(microtime(true) * 1000);
    }
}
