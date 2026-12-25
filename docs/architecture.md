# OutboxFlow Architecture

This document describes how OutboxFlow moves a message from an application transaction to a handler, and which
guarantees each component provides. All type and member names refer to `OutboxFlow.Abstractions` and
`OutboxFlow.Core` v0.1.0.

## 1. Components

| Component                    | Package      | Responsibility                                                                 |
| ---------------------------- | ------------ | ------------------------------------------------------------------------------ |
| `IOutboxStore`               | Abstractions | Durable storage, atomic enqueue, lease-based claiming, guarded transitions.    |
| `IOutboxSignal`              | Abstractions | Coalescing wake-up from producers to the relay poller.                         |
| `IOutboxHandler[<TPayload>]` | Abstractions | Topic-specific processing; returns `OutboxHandleResult`.                       |
| `IOutboxMiddleware`          | Abstractions | Wraps handler invocation (`OutboxHandlerDelegate next`).                       |
| `IInboxStore`                | Abstractions | Records `(consumerName, idempotencyKey) → messageId` ownership.                |
| `IDeadLetterOperator`        | Abstractions | Lists, replays, and purges `DeadLetterEntry` records.                          |
| `OutboxRelayEngine`          | Core         | Poller, bounded channel, worker pool, outcome handling, shutdown.              |
| `LeaseRenewer`               | Core         | Extends a lease while a handler runs; cancels the handler on lease loss.       |
| `RetryBackoffCalculator`     | Core         | Computes retry delays from `RetryBackoffOptions`.                              |
| `OutboxHandlerRegistry`      | Core         | Case-insensitive topic → `IOutboxHandler` map.                                 |
| `JsonOutboxHandlerAdapter<T>`| Core         | Deserializes `PayloadJson` for typed handlers.                                 |
| `InboxDeduplicator`          | Core         | Middleware that acknowledges duplicates without invoking the handler.          |
| `OutboxDiagnostics`          | Core         | `ActivitySource` / `Meter` named `OutboxFlow`.                                 |

## 2. Message lifecycle

`OutboxMessageStatus` defines five states. Every transition out of `Processing` is performed by an `IOutboxStore`
method that succeeds **only** when the message is `Processing`, `LockedBy == workerId`, and `LockedUntilUtc` is in the
future (store clock). A failed guard is reported as a lost lease.

```mermaid
stateDiagram-v2
    direction LR

    [*] --> Pending : EnqueueAsync<br/>(inside caller transaction)

    Pending --> Processing : ClaimBatchAsync<br/>AttemptCount += 1
    RetryScheduled --> Processing : ClaimBatchAsync<br/>(NextAttemptUtc reached)

    Processing --> Succeeded : Ack<br/>MarkSucceededAsync
    Processing --> RetryScheduled : Retry / handler exception<br/>MarkFailedAsync(delay)
    Processing --> RetryScheduled : lease expired<br/>ReclaimExpiredLeasesAsync
    Processing --> DeadLettered : DeadLetter, attempts exhausted,<br/>bad payload, missing handler<br/>MoveToDeadLetterAsync

    DeadLettered --> Pending : IDeadLetterOperator.ReplayAsync<br/>AttemptCount = 0

    Succeeded --> [*]
    DeadLettered --> [*] : PurgeAsync
```

### Claim eligibility

A message is claimable when all of the following hold:

- `Status` is `Pending` or `RetryScheduled`;
- `NextAttemptUtc <= now`;
- `ScheduledUtc` is `null` or `<= now`.

`ClaimBatchAsync` sets `Status = Processing`, `LockedBy = workerId`, `LockedUntilUtc = now + leaseDuration`, and
increments `AttemptCount` atomically for the whole batch.

### Outcome resolution

```mermaid
flowchart TD
    Start([Message dequeued by worker]) --> Exceeded{"AttemptCount > maxAttempts?"}
    Exceeded -- yes --> DL[MoveToDeadLetterAsync]
    Exceeded -- no --> NearExpiry{Lease expires within<br/>LeaseRenewalInterval?}
    NearExpiry -- yes --> Extend[ExtendLeaseAsync]
    Extend -- false --> Lost[Lease lost: abandon attempt]
    Extend -- true --> Resolve
    NearExpiry -- no --> Resolve{Handler registered<br/>for Topic?}
    Resolve -- no --> Missing{DeadLetterOnMissingHandler}
    Missing -- true --> DL
    Missing -- false --> Retry
    Resolve -- yes --> Run[Run middleware + handler<br/>under LeaseRenewer]
    Run -->|lease lost| Lost
    Run -->|Ack| Ack[MarkSucceededAsync]
    Run -->|DeadLetter| DL
    Run -->|Retry or exception| Retry{"AttemptCount >= maxAttempts?"}
    Retry -- yes --> DL
    Retry -- no --> Fail[MarkFailedAsync<br/>delay = explicit ?? backoff]
    Ack -->|false| Lost
    Fail -->|false| Lost
    DL -->|false| Lost
```

`maxAttempts` is `message.MaxAttempts` when positive, otherwise `OutboxOptions.RetryBackoff.MaxAttempts`. The
pre-check `AttemptCount > maxAttempts` catches messages whose previous attempts crashed the worker before any
transition was recorded (attempts are counted on claim).

### Retry delay

`RetryBackoffCalculator.Compute(attempt)` returns a delay in `[0, MaxDelay]`:

| Mode                                     | Formula                                                                          |
| ---------------------------------------- | -------------------------------------------------------------------------------- |
| Decorrelated jitter (default)            | `U[BaseDelay, min(MaxDelay, max(BaseDelay, 3 × previous))]`, where `previous = BaseDelay` for attempt 1, otherwise `min(MaxDelay, BaseDelay × 2^(attempt-2))` |
| Exponential (`UseDecorrelatedJitter = false`) | `BaseDelay × 2^(attempt-1) × (1 ± JitterFactor)`, capped at `MaxDelay`      |

An explicit `OutboxHandleResult.Retry(delay)` bypasses the calculator.

## 3. Bounded channel relay

`OutboxRelayEngine.StartAsync` creates one producer task and `MaxDegreeOfParallelism` consumer tasks connected by
`Channel.CreateBounded<OutboxMessage>(ChannelCapacity)` with `FullMode = Wait`, `SingleWriter = true`,
`SingleReader = false`.

```mermaid
flowchart LR
    subgraph Producers [Application]
        Tx[Business write + EnqueueAsync<br/>same transaction]
        Tx -- after commit --> Notify[IOutboxSignal.Notify]
    end

    subgraph Relay [OutboxRelayEngine]
        direction LR
        Poller[Poller loop]
        Chan[[Bounded channel<br/>capacity = ChannelCapacity<br/>FullMode = Wait]]
        subgraph Pool [Workers × MaxDegreeOfParallelism]
            W1[Worker]
            W2[Worker]
            Wn[Worker]
        end
        Poller -->|WriteAsync| Chan
        Chan --> W1 & W2 & Wn
    end

    Store[(IOutboxStore)]
    Tx --> Store
    Notify -.->|wake-up| Poller
    Poller -->|ReclaimExpiredLeasesAsync<br/>once per LeaseDuration| Store
    Poller -->|ClaimBatchAsync after WaitToWriteAsync<br/>size = min of BatchSize and free slots| Store
    W1 & W2 & Wn -->|MarkSucceeded / MarkFailed /<br/>MoveToDeadLetter / ExtendLease| Store
```

Poller loop, per iteration:

1. Reclaim expired leases when `now >= nextReclaimUtc` (then `nextReclaimUtc = now + LeaseDuration`).
2. `WaitToWriteAsync` — block until the channel has space, so claimed leases do not age in a full buffer.
3. Claim `max(1, min(BatchSize, ChannelCapacity - Count))` messages and write them to the channel.
4. Choose the next interval:
   - full batch claimed → poll again immediately;
   - partial batch → `PollIntervalMin`;
   - empty batch or poll failure → double the interval, capped at `PollIntervalMax`.
5. `IOutboxSignal.WaitAsync(interval)`; a notification resets the interval to `PollIntervalMin`.

Store failures during polling increment `ConsecutivePollFailures`, raise the `Error` event (stage `"poll"`), and never
terminate the loop.

### Shutdown

```mermaid
sequenceDiagram
    autonumber
    participant Host
    participant Engine as OutboxRelayEngine
    participant Poller
    participant Workers

    Host->>Engine: StopAsync()
    Engine->>Poller: cancel stop token
    Poller->>Poller: hand over already-claimed batch, complete channel writer
    Workers->>Workers: drain buffered + in-flight messages
    alt drained within ShutdownDrainTimeout
        Engine-->>Host: stopped
    else timeout or caller token cancelled
        Engine->>Workers: cancel processing token
        Workers-->>Engine: exit within 5 s grace period
        Engine-->>Host: stopped (unfinished messages stay leased, reclaimed after expiry)
    end
```

## 4. Lease renewal

Each processing attempt runs under a `LeaseRenewer(store, id, workerId, LeaseDuration, LeaseRenewalInterval, token)`.
The handler receives `renewer.Token`, not the engine token.

```mermaid
sequenceDiagram
    autonumber
    participant W as Worker
    participant R as LeaseRenewer
    participant H as Middleware + Handler
    participant S as IOutboxStore

    W->>R: start (linked to processing token)
    W->>H: HandleAsync(message, R.Token)
    loop every LeaseRenewalInterval
        R->>S: ExtendLeaseAsync(id, workerId, LeaseDuration)
        alt returns true
            S-->>R: LockedUntilUtc = now + LeaseDuration
        else returns false
            S-->>R: lease no longer owned
            R->>H: cancel R.Token (LeaseLost = true)
        else throws
            Note over R: transient: keep retrying until<br/>time since last success >= LeaseDuration,<br/>then mark lease lost
        end
    end
    H-->>W: OutboxHandleResult
    W->>R: DisposeAsync (stops loop, does not cancel token)
    alt LeaseLost
        W->>W: abandon result, count TotalLeasesLost
    else lease held
        W->>S: apply outcome transition (guarded by lease)
    end
```

Rules:

- `LeaseRenewalInterval` must be shorter than `LeaseDuration` (validated).
- Before invoking the handler, the worker extends the lease once if it expires within `LeaseRenewalInterval` (the
  message may have waited in the channel).
- After a lease is lost, the attempt result is discarded. The message stays `Processing` until
  `ReclaimExpiredLeasesAsync` moves it to `RetryScheduled`, or another worker that reclaimed it completes it.
- Handlers must observe the cancellation token to avoid duplicate side effects after lease loss.

## 5. Inbox deduplication

Enabled by `OutboxOptions.EnableInboxDeduplication = true` with an `IInboxStore` passed to the engine. The engine
places `InboxDeduplicator` first in the pipeline so duplicates short-circuit before any other middleware.

```mermaid
flowchart TD
    In([Message enters pipeline]) --> HasKey{IdempotencyKey<br/>null or empty?}
    HasKey -- yes --> Next[Invoke next middleware / handler]
    HasKey -- no --> Acquire["IInboxStore.TryAcquireAsync(<br/>consumerName ?? Topic,<br/>IdempotencyKey, MessageId)"]
    Acquire --> Owned{Key free or already<br/>owned by this MessageId?}
    Owned -- true --> Next
    Owned -- false --> Dup[Duplicate:<br/>DuplicatesSkipped += 1]
    Dup --> AckDup[Return Ack<br/>handler not invoked]
    Next --> Result([OutboxHandleResult])
    AckDup --> Result
```

Properties:

- **Scope:** uniqueness is per `(consumerName, idempotencyKey)`. The built-in instance uses the message `Topic` as the
  consumer name; construct `InboxDeduplicator(store, consumerName)` manually for a custom scope.
- **Re-entrancy:** acquisition is idempotent for the same `MessageId`, so retries of the owning message proceed.
- **Ordering:** the key is recorded before the handler runs. If the handler then fails, retries of the same message
  are still allowed; other messages with that key remain suppressed.
- **Retention:** call `IInboxStore.PruneAsync(olderThanUtc)` to bound storage growth; keys pruned earlier than the
  longest possible redelivery window can no longer suppress duplicates.

## 6. Delivery guarantees

| Guarantee             | Mechanism                                                                                 |
| --------------------- | ----------------------------------------------------------------------------------------- |
| Atomic publish        | `EnqueueAsync` participates in the caller's `IDbTransaction`.                              |
| At-least-once         | Messages remain in the store until a guarded terminal transition succeeds.                 |
| No concurrent owners  | Lease guard on every transition; `LeaseRenewer` cancels work on lease loss.                |
| Crash recovery        | `ReclaimExpiredLeasesAsync` returns expired `Processing` messages to `RetryScheduled`.     |
| Bounded memory        | Bounded channel with `Wait` mode; claim size limited by free channel slots.               |
| Poison isolation      | Attempt limits and handler `DeadLetter` route messages to the dead-letter queue.           |
| Effectively-once      | Optional: idempotent handlers or inbox deduplication on `IdempotencyKey`.                  |

Ordering is **not** guaranteed: messages are processed concurrently and retries are rescheduled independently.

## 7. Implementing `IOutboxStore`

A durable store must satisfy these invariants (the in-memory store serves as a reference implementation):

1. `EnqueueAsync` / `EnqueueBatchAsync` use the supplied connection and transaction when provided; assign `Id`,
   assign `MessageId` when `Guid.Empty`, set `Status = Pending`, stamp `MaxAttempts` when `<= 0`, and set
   `NextAttemptUtc` to `ScheduledUtc` when it is in the future.
2. `ClaimBatchAsync` is atomic across competing workers (for SQL Server: `UPDLOCK, READPAST, ROWLOCK`).
3. `MarkSucceededAsync`, `MarkFailedAsync`, `MoveToDeadLetterAsync`, and `ExtendLeaseAsync` return `false` unless the
   message is `Processing`, locked by `workerId`, and `LockedUntilUtc > now`. All release the lease except
   `ExtendLeaseAsync`.
4. `MoveToDeadLetterAsync` writes a `DeadLetterEntry` snapshot (see `DeadLetterEntry.FromMessage`).
5. `ReclaimExpiredLeasesAsync` moves expired `Processing` messages to `RetryScheduled` with `NextAttemptUtc = now`.
6. `EnsureSchemaAsync` is idempotent.
7. All timestamps use the store's own clock to avoid cross-node clock skew.
