# Design Rationale {#design-rationale}

## When does the message leave Redis? {#delivery}

Immediate messages enter the ready list with `LPUSH`. `pull()` removes one with `BRPOP` **before** deserialization and runner dispatch. That separation lets an RPC caller read a reply directly without registering a job for its reply queue.

There is no acknowledgement step. A process that exits after pulling can lose that message. A synchronous job exception reaches the caller without automatic retry or a failed-list write. For work that must survive interruption, track completion in application state and make repeated execution safe.

## What can a delayed queue guarantee? {#migration}

The sorted set stores the serialized envelope as the member and its due time as the score. Pushing the identical member again updates its score. Generate a fresh envelope for a distinct job.

Only the migrator that removes a due member can promote it. A zero removal count
means the member is already gone. A failed read or removal stops the pass with an error.

Removal and insertion are separate Redis commands. If `LPUSH` returns `false`, the
migrator tries to put the message back in the delayed set with this pass's timestamp
and reports an error. A restored message is eligible on the next pass. Only a
successful push counts as a move.

If the push throws and its outcome is unknown, the migrator does not resubmit the
message. A process interruption or failed restoration can still lose it.

## Which events indicate completion? {#events}

| Event | What happened |
| --- | --- |
| `QueuePushed` | Redis accepted a ready or delayed write and the counter updates returned |
| `QueuePulled` | A pull returned a message or timed out with a null envelope |
| `QueueConsuming` | A job binding was found and dispatch is about to begin |
| `QueueConsumed` | Synchronous execution returned successfully |
| `QueueFailed` | Invocation or submission threw an exception visible to `consume()` |

With `concurrency: 1` the executor invokes the job inline. Higher values call `submit()`. Without coroutines that still runs inline. With coroutines, successful submission can return before the job finishes. Observe the executor's `RunnerFinished` event for the eventual runner outcome.

A counter or listener exception can occur after enqueue. Check the business operation before retrying a push whose outcome is uncertain.

## See also {#see-also}

- [Run a delayed queue](README.md#delayed-migration)
- [Interpret queue statistics](faq.md#stats)
