# OutboxFlow

[![CI](https://github.com/kzxl/outbox-flow/actions/workflows/ci.yml/badge.svg)](https://github.com/kzxl/outbox-flow/actions/workflows/ci.yml)
[![Release](https://github.com/kzxl/outbox-flow/actions/workflows/release.yml/badge.svg)](https://github.com/kzxl/outbox-flow/actions/workflows/release.yml)
[![NuGet](https://img.shields.io/nuget/v/OutboxFlow.Core.svg?label=OutboxFlow.Core)](https://www.nuget.org/packages/OutboxFlow.Core)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![.NET](https://img.shields.io/badge/.NET-netstandard2.0%20%7C%20net8.0%20%7C%20net9.0-512BD4.svg)](#compatibility)

Transactional outbox and inbox deduplication for .NET.

OutboxFlow persists messages in the same database transaction as your state change, then relays them to
topic-based handlers with at-least-once delivery, lease-based claiming, bounded-channel back-pressure,
exponential/decorrelated backoff, a dead-letter queue, and optional idempotency-key deduplication.

## Contents

- [Features](#features)
- [Compatibility](#compatibility)
- [Installation](#installation)
- [Quickstart](#quickstart)
- [Handlers](#handlers)
- [Middleware](#middleware)
- [Inbox deduplication](#inbox-deduplication)
- [Dead-letter queue](#dead-letter-queue)
- [Configuration](#configuration)
- [Observability](#observability)
- [Architecture](#architecture)
- [Building from source](#building-from-source)
- [License](#license)

## Features

- **Atomic enqueue** — `IOutboxStore.EnqueueAsync` accepts the caller's `IDbConnection` and `IDbTransaction`, so the
  message commits or rolls back together with your data.
- **Lease-based claiming** — a worker claims a batch, owns each message until `LockedUntilUtc`, and every state
  transition is rejected when the lease is no longer owned.
- **Automatic lease renewal** — `LeaseRenewer` extends the lease while a handler runs and cancels the handler's token
  when the lease is lost.
- **Bounded channel relay** — one poller feeds `MaxDegreeOfParallelism` workers through a bounded channel
  (`BoundedChannelFullMode.Wait`); the poller waits for buffer space before claiming.
- **Adaptive polling + wake-up signal** — the poll interval doubles while idle (up to `PollIntervalMax`) and resets on
  activity or on `IOutboxSignal.Notify()`.
- **Retry with backoff** — decorrelated jitter (default) or exponential backoff with symmetric jitter, capped at
  `MaxDelay`.
- **Dead-letter queue** — terminal failures are snapshotted as `DeadLetterEntry` and can be listed, replayed, or
  purged via `IDeadLetterOperator`.
- **Inbox deduplication** — messages carrying an `IdempotencyKey` are processed once per consumer scope.
- **Middleware pipeline** — wrap handler invocation for logging, tracing, or custom policies.
- **Graceful shutdown** — `StopAsync` drains buffered and in-flight messages for up to `ShutdownDrainTimeout`.
- **Diagnostics** — `ActivitySource` and `Meter` named `OutboxFlow` (net8.0+), plus `OutboxHealthSnapshot`.

## Compatibility

| Package                   | Target frameworks         | Dependencies                                                      | Notes                                   |
| ------------------------- | ------------------------- | ----------------------------------------------------------------- | --------------------------------------- |
| `OutboxFlow.Abstractions` | `netstandard2.0`          | None (0 dependencies)                                             | Contracts and message model.            |
| `OutboxFlow.Core`         | `netstandard2.0`;`net8.0`;`net9.0` | `OutboxFlow.Abstractions`; `System.Threading.Channels` and `System.Text.Json` on `netstandard2.0` only | Relay engine, backoff, in-memory stores, `net8.0+` diagnostics. |
| `OutboxFlow.SqlServer`    | `netstandard2.0`;`net8.0`;`net9.0` | `OutboxFlow.Abstractions`, `Dapper`, `Microsoft.Data.SqlClient`   | SQL Server 2012+; filtered claim index & `UPDLOCK`/`READPAST` batch claiming. |
| `OutboxFlow.Hosting`      | `net8.0`;`net9.0`         | `OutboxFlow.Core`, `Microsoft.Extensions.*` abstractions          | Generic Host / ASP.NET Core DI, `OutboxBackgroundService` (with auto-prune), `OutboxHealthCheck`. |
| `OutboxFlow.EntityFrameworkCore` | `net8.0`;`net9.0`  | `OutboxFlow.Abstractions`, `Microsoft.EntityFrameworkCore.Relational` | `OutboxSaveChangesInterceptor` + `OutboxTransactionInterceptor` (post-commit signal notify). |

`netstandard2.0` covers .NET Framework 4.6.1+, .NET Core 2.0+, and all modern .NET versions. Tracing and metrics are
emitted from the `net8.0` and `net9.0` builds of `OutboxFlow.Core`; on `netstandard2.0` the instrumentation calls are no-ops.

### What's new in v0.2.0

- **Maintenance & auto-prune:** `IOutboxMaintenanceStore.PruneSucceededAsync` deletes `Status = 3` rows in chunked `DELETE TOP (@BatchSize)` batches backed by filtered index `IX_*_Succeeded_ProcessedUtc WHERE Status = 3`; configure automatic sweeps via `OutboxFlowHostingOptions`.
- **Multi-row batch enqueue:** `SqlServerOutboxStore.EnqueueBatchAsync` chunks inserts (`<= 100` rows) using `OUTPUT INSERTED.Id, INSERTED.MessageId INTO @ids` with duplicate `MessageId` rejection.
- **Coalesced batch lease renewal:** `IBatchLeaseStore` + worker-level `BatchLeaseCoordinator` extend active leases in batches and cancel only the CTS of lost-lease message IDs.
- **Publisher & W3C trace propagation:** `IOutboxPublisher` / `OutboxPublisher` (with `JsonTypeInfo<T>` AOT overload on `net8.0+`) injects W3C `traceparent`/`tracestate` into `HeadersJson`; `OutboxDiagnostics` restores parent `ActivityContext` on consumption.
- **Metrics & lag health checks:** `IOutboxMetricsStore.GetQueueMetricsAsync` powers optional `MaxPendingLag` and `MaxDeadLetterCount` checks in `OutboxHealthCheck`.
- **EF Core integration:** `OutboxSaveChangesInterceptor` enqueues staged messages inside the ambient transaction, and `OutboxTransactionInterceptor` calls `IOutboxSignal.Notify()` only after outer transaction commit.

### SQL Server & Hosting integration

```csharp
var sqlOptions = new SqlServerOutboxOptions
{
    ConnectionString = builder.Configuration.GetConnectionString("Default")!,
    SchemaName = "dbo",
    TablePrefix = "App_",
};

builder.Services.AddOutboxFlow(
    configureOptions: opt =>
    {
        opt.BatchSize = 50;
        opt.EnableInboxDeduplication = true;
    },
    configure: flow => flow
        .UseOutboxStore(_ => new SqlServerOutboxStore(sqlOptions))
        .UseInboxStore(_ => new SqlServerInboxStore(sqlOptions))
        .EnsureSchemaOnStartup(true) // Single-instance / dev convenience; run DDL via migrations in HA setups.
        .AddHandler<ArticlePublished, ArticlePublishedHandler>("article.published"));

builder.Services.AddHealthChecks()
    .AddCheck<OutboxHealthCheck>("outbox");
```

`SqlServerOutboxStatements` exposes every generated DDL/DML string for review or migration tooling. Keep host clocks NTP-synchronized across relay nodes (or provide a shared clock via `SqlServerOutboxOptions.UtcNowProvider`), and keep `ConsumerName <= 150`, `IdempotencyKey <= 250`, `Topic <= 256`, and `WorkerId <= 200` characters.

## Installation

```bash
dotnet add package OutboxFlow.Core
dotnet add package OutboxFlow.SqlServer   # durable SQL Server store
dotnet add package OutboxFlow.Hosting     # Generic Host integration (net8.0+)
```

Pre-release builds are published to GitHub Packages:

```bash
dotnet nuget add source https://nuget.pkg.github.com/kzxl/index.json \
  --name kzxl-github --username <github-user> --password <token-with-read:packages>
```

## Quickstart

### 1. Enqueue atomically with Dapper

Write the business row and the outbox message inside one transaction. `outboxStore` is any durable `IOutboxStore`
that honors the `connection`/`transaction` arguments (such as the SQL Server store from `OutboxFlow.SqlServer`).

```csharp
using System.Text.Json;
using Dapper;
using Microsoft.Data.SqlClient;
using OutboxFlow.Abstractions;

public sealed record ArticlePublished(Guid ArticleId, string Title);

public sealed class ArticleService
{
    private readonly string _connectionString;
    private readonly IOutboxStore _outboxStore;
    private readonly IOutboxSignal _signal;

    public ArticleService(string connectionString, IOutboxStore outboxStore, IOutboxSignal signal)
    {
        _connectionString = connectionString;
        _outboxStore = outboxStore;
        _signal = signal;
    }

    public async Task PublishAsync(Guid articleId, string title, CancellationToken cancellationToken)
    {
        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken);
        await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(cancellationToken);

        await connection.ExecuteAsync(
            "UPDATE dbo.Articles SET Status = 'Published', PublishedUtc = SYSUTCDATETIME() WHERE Id = @Id;",
            new { Id = articleId },
            transaction);

        await _outboxStore.EnqueueAsync(
            new OutboxMessage
            {
                Topic = "article.published",
                PayloadJson = JsonSerializer.Serialize(new ArticlePublished(articleId, title)),
                IdempotencyKey = "article.published:" + articleId,
                CorrelationId = articleId.ToString(),
            },
            connection,
            transaction,
            cancellationToken);

        await transaction.CommitAsync(cancellationToken);

        // Optional: wake the relay immediately instead of waiting for the next poll.
        _signal.Notify();
    }
}
```

If the transaction rolls back, the message is never visible to the relay. Call `Notify()` only after `CommitAsync`.

### 2. Register handlers and run the relay

The example below is fully self-contained and uses the in-memory stores from `OutboxFlow.Core`
(they ignore `connection`/`transaction`; use them for tests and single-process scenarios).

```csharp
using System.Text.Json;
using OutboxFlow.Abstractions;
using OutboxFlow.Core;

var options = new OutboxOptions
{
    BatchSize = 50,
    MaxDegreeOfParallelism = 4,
    LeaseDuration = TimeSpan.FromSeconds(30),
    LeaseRenewalInterval = TimeSpan.FromSeconds(10),
};

var signal = new InMemoryOutboxSignal();
var store = new InMemoryOutboxStore(signal: signal, defaultMaxAttempts: options.DefaultMaxAttempts);

var registry = new OutboxHandlerRegistry()
    .Register<ArticlePublished>("article.published", new ArticlePublishedHandler());

await using var relay = new OutboxRelayEngine(store, registry, options, signal);
relay.Error += (_, e) => Console.Error.WriteLine($"[{e.Stage}] {e.Exception.Message}");

await relay.StartAsync();

await store.EnqueueAsync(new OutboxMessage
{
    Topic = "article.published",
    PayloadJson = JsonSerializer.Serialize(new ArticlePublished(Guid.NewGuid(), "Hello, outbox")),
});

await Task.Delay(TimeSpan.FromSeconds(1));
await relay.StopAsync(); // drains in-flight work for up to ShutdownDrainTimeout
```

For tests, `RunOnceAsync()` performs exactly one cycle (reclaim expired leases, claim one batch, process it) without
starting background loops.

## Handlers

Implement `IOutboxHandler<TPayload>` for JSON payloads. `OutboxHandlerRegistry.Register<TPayload>` wraps it in
`JsonOutboxHandlerAdapter<TPayload>`, which deserializes `PayloadJson` with `System.Text.Json`
(`JsonSerializerDefaults.Web` unless you pass `JsonSerializerOptions`).

```csharp
public sealed class ArticlePublishedHandler : IOutboxHandler<ArticlePublished>
{
    public async Task<OutboxHandleResult> HandleAsync(
        ArticlePublished payload, OutboxMessage message, CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(payload.Title))
        {
            // Permanent failure: retrying cannot fix it.
            return OutboxHandleResult.DeadLetter("Title is empty.");
        }

        try
        {
            await SearchIndex.UpsertAsync(payload.ArticleId, payload.Title, cancellationToken);
            return OutboxHandleResult.Ack();
        }
        catch (HttpRequestException ex)
        {
            // Transient failure: explicit delay overrides the backoff policy.
            return OutboxHandleResult.Retry(TimeSpan.FromSeconds(30), ex.Message);
        }
    }
}
```

| Result                                       | Effect                                                                                       |
| -------------------------------------------- | -------------------------------------------------------------------------------------------- |
| `OutboxHandleResult.Ack()`                   | `MarkSucceededAsync` → `Succeeded`.                                                          |
| `OutboxHandleResult.Retry(delay?, error?)`   | `MarkFailedAsync` → `RetryScheduled`; `delay` omitted → backoff policy. Dead-letters once `AttemptCount >= MaxAttempts`. |
| `OutboxHandleResult.DeadLetter(reason)`      | `MoveToDeadLetterAsync` → `DeadLettered`.                                                    |
| Unhandled exception                          | Treated as `Retry(null, "<ExceptionType>: <message>")`.                                      |

Handler rules:

- Delivery is **at-least-once**. Make handlers idempotent or enable [inbox deduplication](#inbox-deduplication).
- The `cancellationToken` is cancelled on forced shutdown **and when the lease is lost**. Honor it — another worker may
  already be processing the same message.
- Payloads that fail to deserialize, or deserialize to `null`, are dead-lettered by `JsonOutboxHandlerAdapter`.
- Topic lookup is case-insensitive (ordinal). Registering a second handler for the same topic throws
  `InvalidOperationException`. A message with no handler is dead-lettered when `DeadLetterOnMissingHandler` is `true`
  (default), otherwise retried with backoff.
- For raw access to the envelope, implement `IOutboxHandler` and register it with
  `registry.Register(string topic, IOutboxHandler handler)`.

## Middleware

Middleware wraps every handler invocation. Instances run in the order passed to the `OutboxRelayEngine` constructor;
not calling `next` short-circuits the pipeline.

```csharp
public sealed class TimingMiddleware : IOutboxMiddleware
{
    public async Task<OutboxHandleResult> InvokeAsync(
        OutboxMessage message, OutboxHandlerDelegate next, CancellationToken cancellationToken)
    {
        var started = Stopwatch.GetTimestamp();
        OutboxHandleResult result = await next(message, cancellationToken);
        var elapsed = Stopwatch.GetElapsedTime(started);
        Console.WriteLine($"{message.Topic} #{message.Id} attempt {message.AttemptCount}: {result} in {elapsed.TotalMilliseconds:F1} ms");
        return result;
    }
}

var relay = new OutboxRelayEngine(
    store,
    registry,
    options,
    signal,
    middlewares: new IOutboxMiddleware[] { new TimingMiddleware() });
```

## Inbox deduplication

When `OutboxOptions.EnableInboxDeduplication` is `true`, the engine inserts an `InboxDeduplicator` as the **first**
middleware. An `IInboxStore` is then required; the constructor throws `ArgumentException` otherwise.

```csharp
var options = new OutboxOptions { EnableInboxDeduplication = true };
var inbox = new InMemoryInboxStore();

await using var relay = new OutboxRelayEngine(store, registry, options, signal, inboxStore: inbox);
```

- Messages without `IdempotencyKey` pass through unchanged.
- The key is scoped per consumer; the built-in deduplicator uses the message `Topic` as the consumer name.
- `IInboxStore.TryAcquireAsync` is re-entrant per `MessageId`, so retries of the owning message are not duplicates.
- Duplicates are acknowledged (`Ack`) without invoking the handler and end in `Succeeded`.
- Prune old records periodically with `IInboxStore.PruneAsync(DateTime olderThanUtc)`.

To use a custom consumer scope, leave `EnableInboxDeduplication` as `false` and pass
`new InboxDeduplicator(inboxStore, consumerName: "search-indexer")` as the first entry of `middlewares`.

## Dead-letter queue

A message is dead-lettered when a handler returns `DeadLetter`, when retries are exhausted, when the payload cannot be
deserialized, or when no handler is registered (default). The store records a `DeadLetterEntry` snapshot with
`Reason`, `LastError`, `AttemptCount`, and `DeadLetteredUtc`.

Operate on it via `IDeadLetterOperator` (implemented by `InMemoryOutboxStore`):

```csharp
IDeadLetterOperator dlq = store;

IReadOnlyList<DeadLetterEntry> recent = await dlq.ListAsync(topic: "article.published", skip: 0, take: 50);
foreach (DeadLetterEntry entry in recent)
{
    Console.WriteLine($"{entry.Id} {entry.Topic} attempts={entry.AttemptCount} reason={entry.Reason}");
}

bool replayed = await dlq.ReplayAsync(recent[0].Id);               // re-queue one entry
int replayedCount = await dlq.ReplayAllAsync("article.published"); // re-queue all not-yet-replayed entries
int purged = await dlq.PurgeAsync(DateTime.UtcNow.AddDays(-30));   // delete entries older than 30 days
```

Replay returns the originating message to `Pending` with `AttemptCount` reset to `0`. Each entry can be replayed once
(`ReplayedUtc` is set).

## Configuration

### `OutboxOptions`

| Property                     | Default                                | Description                                                                       |
| ---------------------------- | -------------------------------------- | --------------------------------------------------------------------------------- |
| `WorkerId`                   | `MachineName` + `-` + 12 hex chars     | Lease owner identity. Must be unique per relay instance.                          |
| `BatchSize`                  | `100`                                  | Maximum messages claimed per poll.                                                |
| `ChannelCapacity`            | `200`                                  | Capacity of the bounded buffer between poller and workers.                        |
| `MaxDegreeOfParallelism`     | `Environment.ProcessorCount`           | Number of concurrent workers.                                                     |
| `LeaseDuration`              | `00:00:30`                             | Lease granted on claim and on each renewal.                                       |
| `LeaseRenewalInterval`       | `00:00:10`                             | Renewal period while a handler runs. Must be `< LeaseDuration`.                   |
| `PollIntervalMin`            | `00:00:00.100`                         | Poll interval while messages flow.                                                |
| `PollIntervalMax`            | `00:00:05`                             | Upper bound of the adaptive idle interval. Must be `>= PollIntervalMin`.          |
| `DefaultMaxAttempts`         | `10`                                   | Attempt limit intended for stores to stamp at enqueue time (see note below).      |
| `ShutdownDrainTimeout`       | `00:00:30`                             | Maximum drain time in `StopAsync` before handlers are cancelled.                  |
| `RetryBackoff`               | `new RetryBackoffOptions()`            | Retry delay policy.                                                               |
| `EnableInboxDeduplication`   | `false`                                | Enables the built-in `InboxDeduplicator`.                                         |
| `DeadLetterOnMissingHandler` | `true`                                 | Dead-letter (vs. retry) messages whose topic has no handler.                      |

`OutboxOptions.Validate()` runs in the engine constructor and throws `ArgumentException` /
`ArgumentOutOfRangeException` for invalid values.

> **Attempt limits.** The store stamps `MaxAttempts` on enqueue when the message does not set one
> (`InMemoryOutboxStore` takes it as the `defaultMaxAttempts` constructor argument). If a claimed message still has
> `MaxAttempts <= 0`, the engine falls back to `RetryBackoff.MaxAttempts`. Keep both values aligned.

### `RetryBackoffOptions`

| Property                | Default    | Description                                                                                 |
| ----------------------- | ---------- | ------------------------------------------------------------------------------------------- |
| `BaseDelay`             | `00:00:01` | Delay after the first failure.                                                              |
| `MaxDelay`              | `00:05:00` | Upper bound for any computed delay. Must be `>= BaseDelay`.                                 |
| `JitterFactor`          | `0.2`      | Symmetric jitter in `[0, 1]` for exponential mode. Ignored with decorrelated jitter.        |
| `MaxAttempts`           | `10`       | Fallback attempt limit for messages without `MaxAttempts`.                                  |
| `UseDecorrelatedJitter` | `true`     | `true`: delay drawn from `[BaseDelay, 3 × previous]`. `false`: `BaseDelay × 2^(n-1) ± jitter`. |

### `OutboxMessage`

| Property                         | Set by   | Purpose                                                             |
| -------------------------------- | -------- | ------------------------------------------------------------------- |
| `Topic`                          | Caller   | Routing key for handler resolution (required).                      |
| `PayloadJson`                    | Caller   | Serialized payload (required, non-null).                            |
| `HeadersJson`                    | Caller   | Optional JSON object of headers.                                    |
| `IdempotencyKey`                 | Caller   | Optional inbox deduplication key.                                   |
| `CorrelationId`                  | Caller   | Optional tracing correlation.                                       |
| `TenantId`                       | Caller   | Optional partition key.                                             |
| `MaxAttempts`                    | Caller   | Optional per-message attempt limit (`<= 0` → default).              |
| `ScheduledUtc`                   | Caller   | Optional earliest processing time (delayed delivery).               |
| `MessageId`                      | Store    | Assigned when `Guid.Empty`.                                         |
| `Id`, `Status`, `CreatedUtc`, `NextAttemptUtc`, `AttemptCount`, `LockedBy`, `LockedUntilUtc`, `ProcessedUtc`, `LastError` | Store | Lifecycle and lease state. |

## Observability

| Signal                     | Name                             | Details                                                               |
| -------------------------- | -------------------------------- | --------------------------------------------------------------------- |
| `ActivitySource`           | `OutboxFlow`                     | One `outboxflow.process` consumer span per attempt (net8.0+ builds).  |
| `Meter`                    | `OutboxFlow`                     | See instruments below (net8.0+ builds).                               |
| Counter                    | `outboxflow.messages.claimed`    | Messages claimed from the store.                                      |
| Counter                    | `outboxflow.messages.processed`  | Attempts, tagged `messaging.destination.name` and `outboxflow.outcome`. |
| Histogram (ms)             | `outboxflow.process.duration`    | Attempt duration, same tags.                                          |

`outboxflow.outcome` values: `succeeded`, `retried`, `dead_lettered`, `lease_lost`, `cancelled`, `error`.

```csharp
builder.Services.AddOpenTelemetry()
    .WithTracing(t => t.AddSource(OutboxDiagnostics.ActivitySourceName))
    .WithMetrics(m => m.AddMeter(OutboxDiagnostics.MeterName));
```

`OutboxRelayEngine.GetHealthSnapshot()` returns an `OutboxHealthSnapshot` with counters (`TotalClaimed`,
`TotalSucceeded`, `TotalRetried`, `TotalDeadLettered`, `TotalLeasesLost`, `TotalErrors`), live gauges (`InFlight`,
`ChannelDepth`, `CurrentPollInterval`), and `IsHealthy` (`IsRunning && ConsecutivePollFailures == 0`). The `Error`
event reports store and infrastructure failures (stage `"poll"` or `"process"`); handler exceptions are converted to
retries and are not raised there.

## Architecture

```mermaid
flowchart LR
    App[Application transaction] -->|EnqueueAsync conn + tx| Store[(IOutboxStore)]
    App -.->|Notify| Signal[IOutboxSignal]
    Signal -.-> Poller
    Poller[Poller<br/>adaptive interval] -->|ClaimBatchAsync| Store
    Poller -->|WriteAsync| Channel[[Bounded channel]]
    Channel --> W1[Worker 1]
    Channel --> Wn[Worker N]
    W1 & Wn --> Pipeline[Middleware → Handler]
    Pipeline -->|Ack / Retry / DeadLetter| Store
```

- **Producer:** a single poller reclaims expired leases (at most once per `LeaseDuration`), waits for channel space,
  claims `min(BatchSize, free slots)` messages, and writes them to the channel.
- **Consumers:** `MaxDegreeOfParallelism` workers read from the channel, refresh near-expiry leases, run the pipeline
  under a `LeaseRenewer`, and apply the resulting transition.
- **Safety:** every transition is conditional on lease ownership; a lost lease aborts the attempt and the message is
  reclaimed after expiry.

See [docs/architecture.md](docs/architecture.md) for the message lifecycle state machine, lease renewal sequence, and
inbox deduplication flow.

## Building from source

Requires the .NET 9 SDK (9.0.200 or later for `.slnx` support).

```bash
dotnet restore OutboxFlow.slnx
dotnet build OutboxFlow.slnx -c Release --no-restore
dotnet test OutboxFlow.slnx -c Release --no-build --verbosity minimal
dotnet pack OutboxFlow.slnx -c Release --no-build -o artifacts
```

## License

[MIT](LICENSE) © 2026 kzxl
