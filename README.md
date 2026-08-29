# Switon Queue Package

[![CI](https://img.shields.io/github/actions/workflow/status/switon-php/queue/ci.yml?branch=main&label=CI)](https://github.com/switon-php/queue/actions/workflows/ci.yml) [![PHP 8.3+](https://img.shields.io/badge/PHP-8.3%2B-777BB4)](https://www.php.net/)

Send a catalog refresh to a background worker by queue name. The producer only needs the name and the message.

## Highlights

- Route a JSON-compatible message to a job marked with `#[Queued]`.
- Deliver immediately or delay a message until it becomes eligible for pickup.
- Run one job from the console or keep a worker listening to several queues.

## Installation

```bash
composer require switon/queue
```

## Quick Start

Configure Switon Redis and save the producer as `app/Service/CatalogPublisher.php`.

```php
<?php

namespace App\Service;

use Switon\Core\Attribute\Autowired;
use Switon\Queue\QueueEnvelope;
use Switon\Queue\QueueInterface;

final class CatalogPublisher
{
    #[Autowired] protected QueueInterface $queue;

    public function refresh(int $productId): string
    {
        return $this->queue->push('catalog', QueueEnvelope::of(['productId' => $productId]));
    }
}
```

Place the consumer in `app/Job/RefreshCatalogJob.php`. The filename suffix matters for discovery.

```php
<?php

namespace App\Job;

use Switon\Core\Exception\InvalidArgumentException;
use Switon\Core\RunnerInterface;
use Switon\Queue\Attribute\Queued;
use Switon\Queue\QueueEnvelope;

#[Queued('catalog')]
final class RefreshCatalogJob implements RunnerInterface
{
    public function run(mixed $payload): mixed
    {
        if (!$payload instanceof QueueEnvelope) {
            InvalidArgumentException::raise('Expected a queue envelope');
        }

        $productId = $payload->body['productId'] ?? null;
        if (!is_int($productId) || $productId < 1) {
            InvalidArgumentException::raise('Expected a positive product ID');
        }

        // Refresh this product in the catalog.
        return null;
    }
}
```

Try a single message from the application directory.

```bash
bash bin/console queue:push catalog --body='{"productId":42}'
bash bin/console queue:run catalog
bash bin/console queue:stats catalog
```

On an otherwise idle, empty queue, the first command prints the message ID. The second passes the envelope to `RefreshCatalogJob::run()`, and the last reports `ready` as zero.

Use `queue:work catalog` for continuous consumption. Delayed messages also need [a migration loop](docs/README.md#delayed-migration).

## Documentation

- [Discover jobs and run workers](docs/README.md)
- [Understand delivery guarantees and completion events](docs/design.md)
- [Diagnose missing jobs and unexpected queue counts](docs/faq.md)

## License

MIT.
