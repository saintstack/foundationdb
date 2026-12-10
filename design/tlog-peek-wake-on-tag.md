# TLog held empty peeks: wake on the peeked tag

## Objective

Empty-peek batching (`PEEK_BATCHING_EMPTY_MSG`, 2022) reduced how many empty peek replies a TLog sends. It did not reduce
the work done to decide whether a reply is due: as implemented, every held peek still re-runs its peek lookup on every
version advance, even when the new version holds nothing for its tag. With many peekers on one TLog that polling
saturates the main thread. This document describes `PEEK_BATCHING_WAKE_ON_TAG`, which extends the batching from the reply to the check: a held
peek is re-run only when a message for its tag is appended, or when the batching deadline fires. The replies a peeker
sees are the same.

## Background

A peek asks for `[begin, ...)` of one tag. The TLog replies with the tag's messages and an `end` version; the caller
resumes from `end`. A reply with no messages still matters: its `end` advances the caller's version.

Before batching, a peek returned as soon as the TLog version passed `begin`, with or without messages: one (usually
empty) reply per version per tag.

What batching changed (the reply side). After an empty result, the peek loop in `tLogPeekMessages` holds the peek. It
replies once messages exist, or once `PEEK_BATCHING_EMPTY_MSG_INTERVAL` (5 ms) has elapsed since the peek began to wait.
Replies per peeker are therefore bounded by one per interval.

What batching does not change (the check side). To notice that a message for its tag arrived, the held peek waits on
`logData->version.whenAtLeast(version + 1)` and re-runs the peek logic when the version moves. That signal is shared by
all tags, so every held peek wakes on every version, whether or not anything was appended for its tag. Each wake re-runs
the in-memory lookup (counted by `EmptyPeeks`, which counts lookups and not replies) and allocates a
`Notified::whenAtLeast` waiter and a `delay()` timer. The cost scales as held peeks times versions per second, and
batching does not change it.

With tens of held peeks on one TLog and a high version rate, the lookups reach hundreds of thousands per second (a
synthetic model with tens of held peeks and a saturating ingest loop reached ~370k per second), against at most 200 replies per
second per peeker. At that rate:

- The main thread saturates. Work at lower priority than `TLogCommit` is starved: the 5 ms `delay()` timers
  (`DefaultDelay`), and the spill / pop / free loop (`updateStorage`, priority 3000). The in-memory queue then grows to
  `TLOG_HARD_LIMIT_BYTES` and ingest blocks.
- While timers are starved, each re-run leaves on the order of 100 bytes in `FastAllocator<64>` that cannot be freed until the
  timers run. The allocator never returns pages, so the pool is a high-water mark that can grow to multiple GiB and
  push the process past its memory limit.

## Requirements

1. A message appended for a tag reaches a held peek of that tag no later than it does today, apart from the
   commit finishing before the peek reads.
2. An empty reply is sent within `PEEK_BATCHING_EMPTY_MSG_INTERVAL` of the peek starting to wait, and its `end` covers
   every version up to the TLog version at reply time.
3. A TLog lock (stop) releases every held peek.
4. No wake is missed between the empty peek result and the wait.
5. Off by default; every change is gated on the knob.

## Design

When the knob is on, after an empty result the loop does not wait on the version. Instead:

```
tagWoke = logData->waitingTags[reqTag].getFuture()
wait(tagWoke || delay(interval - elapsed, TaskPriority::TLogPeek))
if tagWoke is ready:  wait(delay(0, TaskPriority::TLogCommit)); re-run peek logic
else:                 mark the deadline reached; re-run peek logic once, then reply
```

`waitingTags` is the existing per-tag `Promise<Void>` map that `ENABLE_VERSION_VECTOR` already uses; it predates
empty-peek batching. `commitMessages`
sends on a tag's promise and erases it when it appends a message for that tag; `unblockWaitingPeeks` does the same for
every tag on lock. The knob enables both for the batching path.

Why no wake is missed (requirement 4). Flow actors are single threaded and only yield at a wait. Between the peek
logic that found nothing and the registration of `waitingTags[reqTag]` there is no wait, so no commit can run in
between. A commit that appends for the tag after registration sends on the promise.

Why the reply is still correct (requirement 2). A held peek is not re-run on versions that carry nothing for its tag.
At the deadline the peek logic runs once more, so the reply's `end` is computed from the TLog version at that moment and
covers the versions that passed. The reply is the same as the version-driven loop would have produced at the deadline.

Priorities.

- The deadline timer runs at `TLogPeek`. If it ran at the default delay priority, a saturated ingest loop would starve it and
  peeks would be held past the interval.
- The resume after a wake hops through `delay(0, TLogCommit)`. The append happens inside `commitMessages` and the version
  is set afterwards; the hop lets the committing task finish before the peek reads, and queues the peek behind the
  commit path at the same priority ingest runs at, so it neither preempts nor is starved by ingest.

Several peeks on one tag share a promise and all wake together.

### Differences from the version-driven loop

1. State changes that are not message appends (a pop of the tag, for example) are seen at the next deadline, at most one
   interval later, not at the next version.
2. Replies are no longer batched by saturation. When the TLog is saturated, held peeks used to wake late and return
   several versions at once. A wake-on-tag peek returns as soon as a message arrives. On a small test cluster whose
   processes share one host, alternating the two modes every 60 s over two 2-hour runs, committed throughput at
   saturation was about 1% lower with the knob on (pooled -0.9%, 95% CI -1.7% to -0.1%). With fewer outstanding
   transactions there was no measurable difference. Data-carrying peek replies were a few percent higher with the knob
   on. A baseline whose peek path was artificially slowed served 64% fewer replies and about 14% more throughput, so
   reply count may matter when processes share cores; this was not confirmed (see the open questions). A cost of this
   size may not appear where each TLog has its own cores.
3. Re-runs of held peeks fall by 85-95% on that cluster and primary-TLog CPU falls by about a third.

## Alternatives considered

- Raise the priority of the held-peek timer (`TLogCommit` or above): removes the starved timers but not the re-runs, so
  the re-run CPU cost remains. A flow-only model showed no pool growth with the higher priority.
- Increase `PEEK_BATCHING_EMPTY_MSG_INTERVAL`: fewer deadline replies, but the per-version re-runs are unchanged.
- Make each re-run cheaper (a constant-time check that the tag has no message at or after `begin`) and keep the
  per-version wake. Not measured. It removes lookup cost but not the wake, the waiter and the timer allocated on every
  version, which are what grow the pool.
- Cap the pool or the queue with a memory limit: treats the symptom and leaves the saturation.

## Testing

- `fdbserver_tlog_test`: `/TLog/PeekBatching/{WakeOnTag,Legacy}/...` run each case with the knob on and off:
  own-tag wake, other-tag commits do not wake, per-tag independence, many waiters on one tag, reply at the deadline,
  reply after lock. Checked by mutating the implementation.
- Simulation with the knob forced on (the knob is also buggified).

## Open questions

- Whether to coalesce data replies (for example, wait a fraction of the interval after a wake before re-running) to
  recover the batching that saturation used to provide, and what that costs in peek latency. Waits of 2 and 4 ms did
  not reduce the reply count on the test cluster, because replies per peeker were already spaced further apart than
  that, so the explanation for the throughput difference above remains unconfirmed. A wait long enough to batch would
  exceed the 5 ms bound on empty replies.
- Whether the default should become true once the knob has had wider use.
