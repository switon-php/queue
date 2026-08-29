# Queue FAQ {#queue-faq}

## Workers and delivery {#workers}

### Why did `push()` succeed but the worker cannot find a runner? {#mapping}

Producers can enqueue without a local job. Check the consumer's filename, namespace, `#[Queued]` name and `RunnerInterface` implementation against the [discovery rules](README.md#discovery). Restart the worker after a mapping change.

### Why is one queue taking all the work? {#priority}

When multiple lists are ready, their order matters. A busy first queue can keep later queues waiting. Use separate workers for independent capacity.

### Do I need Schedule for delayed jobs? {#delay}

No. Start [the migration loop](README.md#delayed-migration) alongside a worker. Use Schedule when the application should create new work at recurring times.

## Queue statistics {#queue-statistics}

### Why does `failed` stay at zero after a job throws? {#failed}

`stats()` reads the length of a Redis list named `failed` for that queue. The built-in consumer emits `QueueFailed` for synchronous dispatch failures and leaves that list untouched. See [delivery behavior](design.md#delivery).

### Why is `pushed` larger than `ready`? {#stats}

`ready` and `delayed` are current depths. `counter.pushed` includes accepted immediate and delayed pushes. Consumption does not decrease it. Counter hashes expire after 30 days without an update. Names starting with `.` skip these counters.
