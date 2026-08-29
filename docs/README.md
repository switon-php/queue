# Queue Package {#queue-package}

Use `Switon\Queue\QueueInterface` to send work to another process through Redis.
Pulling removes a message before the job runs. There is no acknowledgement or automatic
retry. Track completion in your application when losing a job would matter.

**Key features:**

- Map a logical queue name to a runner with `#[Queued]`.
- Give workers a priority order across multiple queues.
- Move delayed messages into ready lists from a separate process.

## Installation {#installation}

Use PHP 8.3+ and configure [Switon Redis](https://github.com/switon-php/redis/blob/main/docs/README.md) in the application.

```bash
composer require switon/queue
```

## Quick Start {#quick-start}

Install the [catalog job](../README.md#quick-start) in `app/Job/RefreshCatalogJob.php`.
With `Switon\Queue\QueueInterface` injected as `$queue`, enqueue a refresh.

```php
$id = $queue->push('catalog', \Switon\Queue\QueueEnvelope::of(['productId' => 42]));
```

Run `bash bin/console queue:run catalog` in the application directory.
The worker passes the envelope to `RefreshCatalogJob::run()` with `42` in
`$payload->body['productId']`. The producer receives the message ID immediately.

## Core Concepts {#core-concepts}

### Where does my job go? {#discovery}

The [catalog example](../README.md) uses `catalog` as a logical queue name. Producers need only the name and an envelope. Consumers need a discovered `Switon\Core\RunnerInterface` implementation with `#[Queued('catalog')]`.

| Source | Discovery convention |
| --- | --- |
| Application | `@app/Job/*Job.php` → `App\Job\*Job` |
| Area | `@app/Areas/*/Job/*Job.php` → `App\Areas\*\Job\*Job` |
| Composer package | List the job classes under `extra.switon.jobs` |

For both application and package jobs, discovery skips classes without `#[Queued]` and raises `MisuseException` if a marked class lacks `RunnerInterface`.

One name maps to one job definition. Discovery rejects conflicting bindings and caches the map. Restart long-running workers after changing a binding.

### What does the runner receive? {#envelope}

`QueueEnvelope::of($body, $headers)` takes two arrays. The runner receives the entire envelope as `$payload`. Read business data from `$payload->body`. JSON objects inside it return as associative arrays.

`push()` assigns the queue name, generates a missing `message_id` and fills a non-positive `timestamp`. It returns the ID and mutates the supplied envelope. Create a fresh envelope for each distinct message. `type`, `correlation_id`, `reply_to` and `expiration` are optional metadata. The transport does not enforce `expiration`.

### Which process do I run? {#workers}

| Command | Behavior |
| --- | --- |
| `queue:push catalog --body='{"productId":42}'` | Enqueue JSON on one named queue |
| `queue:stats catalog` | Inspect one named queue |
| `queue:run catalog` | Wait up to one second for one ready message and dispatch it if present |
| `queue:work catalog,emails` | Continuously consume ready messages in the specified queue priority order |
| `queue:migrate-due catalog,emails` | Continuously move due messages into ready lists |

Run commands through `bash bin/console`. Omitting names for `run`, `work` or `migrate-due` selects discovered queues. A worker's default pull timeout of zero waits indefinitely. A worker reports synchronous errors and continues. The failed message is not automatically requeued.

### Why is a delayed message still waiting? {#delayed-migration}

```php
$queue->push('catalog', \Switon\Queue\QueueEnvelope::of(['productId' => 42]), delay: 60);
```

After 60 seconds the message becomes eligible. Run these in separate processes to promote and consume it.

```bash
bash bin/console queue:migrate-due catalog
bash bin/console queue:work catalog
```

Neither `pull()` nor `queue:work` promotes delayed messages. A custom loop can call `migrateDue('catalog', 100)`. The limit controls the size of each Redis read. One call drains batches until no due entries remain. Passing `[]` directly to `migrateDue()` does nothing, while `pull([])` uses discovery.

See [migration failures](design.md#migration) before manually resending a delayed message.

## Configuration {#configuration}

The default Redis prefix is `queue:`. Set a distinct prefix in `switon.yml` for each application sharing the same database. Use the same settings on the producer, migrator and consumer.

```yaml
Switon\Queue\QueueInterface:
  prefix: 'shop:queue:'
  dueEvery: 1
```

`dueEvery` sets the minimum seconds between migration passes per queue on the same instance. The migrator uses a separate leader key, default `queue:delay:migrator:leader`. Give independent groups distinct keys, for example `queue:migrate-due catalog --lock-key=shop:catalog:migrator`. Replicas covering the same group should share a leader key.

## Option Discovery {#option-discovery}

In an application with Beacon and Queue installed, inspect the queue service options.

```bash
bash bin/console config:options 'Switon\Queue\QueueInterface'
```

## Next {#next}

- [Understand delivery guarantees and completion events](design.md)
- [Troubleshoot workers and queue counts](faq.md)
