<?php

declare(strict_types=1);

namespace Switon\Queue;

use Switon\Core\Attribute\AiEntry;

/**
 * Transport contract for logical queue messages.
 *
 * Use a logical queue name. Pulling removes the message before the runner starts.
 *
 * Road-signs:
 * - message body and headers: QueueEnvelope
 * - background job declaration: Queued / RunnerInterface
 * - queue mappings: JobDiscoveryInterface
 * - workers and delayed delivery: QueueCommand
 * - dispatch failures and runner outcomes: QueueFailed / RunnerFinished
 *
 * @see \Switon\Queue\Attribute\Queued
 * @see \Switon\Queue\QueueEnvelope
 * @see \Switon\Queue\JobDiscoveryInterface
 * @see \Switon\Queue\Command\QueueCommand
 * @see \Switon\Queue\Event\QueueFailed
 * @see \Switon\Executor\Event\RunnerFinished
 * @see \Switon\Core\RunnerInterface
 * @see \Switon\Queue\Queue
 */
#[AiEntry('queue', 'message-queue', 'enqueue', 'delayed-job')]
interface QueueInterface
{
    /**
     * Enqueue one message to a logical queue name.
     *
     * `queue` is the target logical queue name; `envelope` carries body, headers, and transport metadata.
     *
     * @param int $delay Delay in seconds; 0 means immediate enqueue.
     *
     * @return string Message ID, also assigned to the supplied envelope along with queue and timestamp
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
     * @return QueueEnvelope|null Pulled message, or null when the timeout expires without a message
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
     * Pass the entire envelope to the discovered runner. Concurrent submission may
     * return before the runner finishes. Synchronous failures propagate to the caller.
     */
    public function consume(QueueEnvelope $envelope): void;
}
