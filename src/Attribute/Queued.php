<?php

declare(strict_types=1);

namespace Switon\Queue\Attribute;

use Attribute;
use Switon\Core\Attribute\AiEntry;
use Switon\Core\RunnerInterface;

/**
 * Binds a {@see RunnerInterface} implementation to a logical queue definition for {@see \Switon\Queue\JobDiscovery}.
 *
 * Guidance: one logical queue name per class; duplicates across classes are rejected during discovery scan.
 *
 * Road-signs:
 * - runner input: RunnerInterface::run() / QueueEnvelope
 * - queue name / concurrency discovery: JobDiscovery
 * - publish a job: QueueEnvelope::of() / QueueInterface::push()
 * - poll once / run a worker: queue:run / queue:work
 * - concurrent execution and completion: ExecutorInterface / RunnerFinished
 *
 * @see \Switon\Queue\JobDiscovery
 * @see \Switon\Core\RunnerInterface
 * @see \Switon\Queue\QueueEnvelope
 * @see \Switon\Queue\QueueInterface::push()
 * @see \Switon\Queue\Command\QueueCommand
 * @see \Switon\Executor\ExecutorInterface::submit()
 * @see \Switon\Executor\Event\RunnerFinished
 */
#[AiEntry('job', 'queued', 'background-job')]
#[Attribute(Attribute::TARGET_CLASS)]
class Queued
{
    /**
     * @param string $queue Logical queue name discovered by {@see \Switon\Queue\JobDiscovery}
     * @param int $concurrency Values up to 1 run inline. Higher values limit concurrent
     *     executions through ExecutorInterface::submit(), which schedules a coroutine
     *     when coroutines are enabled and runs inline otherwise.
     */
    public function __construct(
        public string $queue,
        public int    $concurrency = 1,
    ) {
    }
}
