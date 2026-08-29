<?php

declare(strict_types=1);

namespace Switon\Queue\Event;

use Switon\Core\SenderAwareInterface;
use Switon\Eventing\Attribute\EventLevel;
use Switon\Eventing\Severity;
use Switon\Queue\QueueEnvelope;

/**
 * Reports synchronous completion only. A coroutine handoff does not emit this event.
 *
 * Log category: `switon.queue.consumed`
 *
 * @see \Switon\Queue\Queue::consume()
 * @see \Switon\Executor\Event\RunnerFinished Runner outcomes including asynchronous jobs
 */
#[EventLevel(Severity::DEBUG)]
class QueueConsumed implements SenderAwareInterface
{
    /**
     * @param class-string<\Switon\Core\RunnerInterface> $jobClass
     */
    public function __construct(
        public \Switon\Queue\QueueInterface $sender,
        public string $queue,
        public QueueEnvelope $envelope,
        public string $jobClass,
        public float $elapsed,
    ) {
    }

    public function getSender(): \Switon\Queue\QueueInterface
    {
        return $this->sender;
    }
}
