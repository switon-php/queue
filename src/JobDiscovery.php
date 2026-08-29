<?php

declare(strict_types=1);

namespace Switon\Queue;

use ReflectionClass;
use Switon\ComposerExtra\ComposerExtraInterface;
use Switon\Core\Attribute\Autowired;
use Switon\Core\Attributes;
use Switon\Core\ClassScannerInterface;
use Switon\Core\Exception\MisuseException;
use Switon\Core\RunnerInterface;
use Switon\Queue\Attribute\Queued;

use function array_keys;
use function array_map;
use function is_a;
use function strval;
use function trim;

/**
 * Scans queue jobs from application paths and framework package Composer extra metadata.
 *
 * Guidance: Framework package jobs belong in composer.json `extra.switon.jobs`; app jobs under `@app/Job` and `@app/Areas/{area}/Job` are scanned automatically.
 *
 * Road-signs:
 * - application job scan: ClassScannerInterface
 * - package job metadata: ComposerExtraInterface
 * - queue binding and execution: Queued / RunnerInterface
 *
 * @see \Switon\Queue\JobDiscoveryInterface
 * @see \Switon\Core\ClassScannerInterface
 * @see \Switon\Core\RunnerInterface
 * @see \Switon\ComposerExtra\ComposerExtraInterface
 * @see \Switon\Queue\Attribute\Queued
 */
class JobDiscovery implements JobDiscoveryInterface
{
    #[Autowired] protected ClassScannerInterface $classScanner;
    #[Autowired] protected ComposerExtraInterface $composerExtra;

    /** @var array<int|string, string> */
    #[Autowired] protected array $paths
        = [
            '@app/Job/*Job.php' => 'App\\Job\\*Job',
            '@app/Areas/*/Job/*Job.php' => 'App\\Areas\\*\\Job\\*Job',
        ];

    /** @var array<array-key, array{class: class-string<RunnerInterface>, concurrency: int}>|null */
    protected ?array $jobs = null;

    /** {@inheritDoc} */
    public function all(): array
    {
        if ($this->jobs !== null) {
            return $this->jobs;
        }

        $classes = $this->classScanner->scan($this->paths, Queued::class);
        /** @var array<int|string, class-string> $packageJobs */
        $packageJobs = $this->composerExtra->collect('switon.jobs');

        $jobs = [];
        foreach ([...$classes, ...$packageJobs] as $class) {
            $reflection = new ReflectionClass($class);

            $queued = Attributes::first($reflection, Queued::class);
            if ($queued === null) {
                continue;
            }
            if (!is_a($class, RunnerInterface::class, true)) {
                MisuseException::raise(
                    'Queued class must implement {interface}: {class}',
                    ['interface' => RunnerInterface::class, 'class' => $class]
                );
            }

            $queue = trim($queued->queue);
            if ($queue === '') {
                continue;
            }

            $definition = ['class' => $class, 'concurrency' => $queued->concurrency];

            if (isset($jobs[$queue]) && $jobs[$queue] !== $definition) {
                MisuseException::raise(
                    'Duplicate queue job binding for "{queue}" ({existing} vs {class})',
                    ['queue' => $queue, 'existing' => $jobs[$queue]['class'], 'class' => $class]
                );
            }

            $jobs[$queue] = $definition;
        }

        $this->jobs = $jobs;

        return $this->jobs;
    }

    /** {@inheritDoc} */
    public function queues(): array
    {
        return array_map(strval(...), array_keys($this->all()));
    }
}
