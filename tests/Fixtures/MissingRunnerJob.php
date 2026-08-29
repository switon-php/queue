<?php

declare(strict_types=1);

namespace Switon\Queue\Tests\Fixtures;

use Switon\Queue\Attribute\Queued;

#[Queued('missing-runner')]
class MissingRunnerJob
{
}
