<?php

declare(strict_types=1);

namespace Switon\Queue;

use Switon\Core\Attribute\AiEntry;

/**
 * Job queue transport for background workers.
 *
 * Use a logical queue name. Pulling removes the message before the runner starts.
 *
 * Road-signs:
 * - message body and headers: QueueEnvelope
 * - background job declaration: Queued / RunnerInterface
 * - queue mappings: JobDiscoveryInterface
 * - delayed jobs: push() with delay / queue:migrate-due
 * - dispatch failures and runner outcomes: QueueFailed / RunnerFinished
 *
 * @see \Switon\Schedule\Attribute\Scheduled Recurring tasks (switon/schedule)
 * @see \Switon\Rpc\RpcInterface Wait for a worker reply (switon/rpc)
 * @see \Switon\Queue\Attribute\Queued
 * @see \Switon\Queue\QueueEnvelope
 * @see \Switon\Queue\JobDiscoveryInterface
 * @see \Switon\Queue\Command\QueueCommand
 * @see \Switon\Queue\Event\QueueFailed
 * @see \Switon\Executor\Event\RunnerFinished Job execution outcome (switon/executor)
 * @see \Switon\Core\RunnerInterface
 * @see \Switon\Queue\Queue
 */
#[AiEntry('queue', 'message-queue', 'enqueue', 'delayed-job')]
interface QueueInterface
{
    /**
     * Set the envelope queue, fill an empty message ID and replace a non-positive
     * timestamp before encoding. These changes remain even if enqueueing fails.
     *
     * @param int $delay Positive seconds defer delivery until migration. Otherwise enqueue immediately.
     *
     * @return string The envelope's message ID
     *
     * @throws Exception When Redis reports a failed enqueue. Counters and listeners run after the write.
     */
    public function push(string $queue, QueueEnvelope $envelope, int $delay = 0): string;

    /**
     * Remove one ready message. An empty list selects discovered queues.
     * No acknowledgement or automatic retry follows. Delayed entries require migrateDue().
     *
     * @param string|list<string> $queues
     * @param float $timeout Timeout in seconds; 0 means wait indefinitely.
     *
     * @return QueueEnvelope|null Null when discovery finds no queues or Redis returns no message.
     */
    public function pull(string|array $queues, float $timeout = 0): ?QueueEnvelope;

    /**
     * Move due entries into ready lists. An empty list does nothing.
     * Removal and ready-list insertion are separate commands. If Redis explicitly
     * rejects insertion, the adapter attempts to restore the message and stops
     * this pass. A thrown insertion is never replayed automatically.
     *
     * @param string|list<string> $queues
     * @param int $limit Max delayed members read per queue per scan loop.
     *
     * @return int Number of delayed messages promoted to ready lists
     *
     * @throws Exception When Redis rejects a migration command. Earlier moves remain in effect.
     */
    public function migrateDue(string|array $queues, int $limit = 100): int;

    /**
     * Read queue stats for CLI/reporting.
     *
     * The failed list is reported for observers. A thrown job does not populate it.
     *
     * @return array{queue: string, prefix: string, ready: int, delayed: int, failed: int, counter: array<string, mixed>}
     */
    public function stats(string $queue): array;

    /**
     * Pass the entire envelope to the mapped runner. Inline success emits `QueueConsumed`.
     * With coroutines and concurrency above one, a successful handoff returns without
     * that event. Observe `RunnerFinished` for the outcome of a runner that started.
     *
     * Inline execution or submission failures emit `QueueFailed` and propagate.
     * A missing mapping throws before `QueueConsuming` or `QueueFailed`.
     */
    public function consume(QueueEnvelope $envelope): void;
}
