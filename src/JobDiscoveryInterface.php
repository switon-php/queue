<?php

declare(strict_types=1);

namespace Switon\Queue;

use Switon\Core\RunnerInterface;

/**
 * Scans queue jobs and exposes resolved queue definitions.
 *
 * Use when queue workers or tooling need the stable map of logical queue name
 * to runner class and concurrency settings.
 *
 * Road-signs:
 * - queue job declaration: Queued
 * - background worker and delay migrator: QueueCommand
 * - runner dispatch: QueueInterface::consume()
 *
 * @see \Switon\Queue\JobDiscovery
 * @see \Switon\Queue\Attribute\Queued
 * @see \Switon\Queue\Command\QueueCommand
 * @see \Switon\Queue\QueueInterface::consume()
 */
interface JobDiscoveryInterface
{
    /**
     * Returns definitions keyed by queue name. PHP converts integer-like keys to integers.
     *
     * @return array<array-key, array{class: class-string<RunnerInterface>, concurrency: int}> queue => definition
     *
     * @throws \Switon\Core\Exception\MisuseException If a queued class lacks RunnerInterface or bindings conflict.
     */
    public function all(): array;

    /**
     * Returns discovered logical queue names.
     *
     * @return list<string>
     */
    public function queues(): array;
}
