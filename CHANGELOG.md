# Changelog

All notable changes to this project are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0] - 2026-12-25

Initial public release.

### Added

#### OutboxFlow.Abstractions (`netstandard2.0`, zero dependencies)

- `OutboxMessage` envelope with topic routing, JSON payload/headers, idempotency key, correlation and tenant
  identifiers, scheduled delivery (`ScheduledUtc`), attempt tracking, and lease fields.
- `OutboxMessageStatus` lifecycle: `Pending`, `Processing`, `RetryScheduled`, `Succeeded`, `DeadLettered`.
- `IOutboxStore` contract: atomic `EnqueueAsync`/`EnqueueBatchAsync` with caller-owned `IDbConnection` and
  `IDbTransaction`, `ClaimBatchAsync`, lease-guarded `MarkSucceededAsync`, `MarkFailedAsync`,
  `MoveToDeadLetterAsync`, `ExtendLeaseAsync`, plus `ReclaimExpiredLeasesAsync` and `EnsureSchemaAsync`.
- `IOutboxHandler` and `IOutboxHandler<TPayload>` handler contracts.
- `IOutboxMiddleware` and `OutboxHandlerDelegate` pipeline contracts.
- `OutboxHandleResult` (`Ack`, `Retry(delay?, error?)`, `DeadLetter(reason)`) and `OutboxHandleOutcome`.
- `IInboxStore` with re-entrant `TryAcquireAsync` and `PruneAsync`.
- `IDeadLetterOperator` (`ListAsync`, `ReplayAsync`, `ReplayAllAsync`, `PurgeAsync`) and `DeadLetterEntry`.
- `IOutboxSignal` wake-up contract.
- `OutboxOptions` and `RetryBackoffOptions` with `Validate()`.

#### OutboxFlow.Core (`netstandard2.0`; `net8.0`; `net9.0`)

- `OutboxRelayEngine`: single adaptive poller feeding a bounded channel (`BoundedChannelFullMode.Wait`) consumed by
  `MaxDegreeOfParallelism` workers; graceful drain on `StopAsync`; `RunOnceAsync` for deterministic tests;
  `GetHealthSnapshot()` and `Error` event.
- `LeaseRenewer`: periodic lease extension with handler cancellation on lease loss.
- `RetryBackoffCalculator`: decorrelated jitter (default) or exponential backoff with symmetric jitter.
- `OutboxHandlerRegistry` with case-insensitive topic lookup and typed registration through
  `JsonOutboxHandlerAdapter<TPayload>` (System.Text.Json; undeserializable payloads are dead-lettered).
- `InboxDeduplicator` middleware, enabled via `OutboxOptions.EnableInboxDeduplication`.
- `InMemoryOutboxStore` (`IOutboxStore` + `IDeadLetterOperator`), `InMemoryInboxStore`, and `InMemoryOutboxSignal`
  for tests and single-process scenarios.
- `OutboxDiagnostics`: `ActivitySource` and `Meter` named `OutboxFlow` with `outboxflow.messages.claimed`,
  `outboxflow.messages.processed`, and `outboxflow.process.duration` (net8.0+ builds).
- `ITimeProvider` / `SystemTimeProvider` clock abstraction.

#### OutboxFlow.SqlServer (`netstandard2.0`; `net8.0`; `net9.0`)

- `SqlServerOutboxOptions`, `SqlServerOutboxStatements`, `SqlServerOutboxStore` (`IOutboxStore`, `IDeadLetterOperator`), and `SqlServerInboxStore` (`IInboxStore`) targeting SQL Server 2012+ with Dapper, filtered claim index (`WHERE Status IN (0, 2)`), `UPDLOCK`/`READPAST`/`ROWLOCK` batch claiming, explicit column length validation, and caller-owned connection/transaction borrowing.

#### OutboxFlow.Hosting (`net8.0`; `net9.0`)

- `AddOutboxFlow`, `OutboxFlowBuilder`, `OutboxFlowHostingOptions`, `OutboxHealthCheckOptions`, `OutboxBackgroundService`, and `OutboxHealthCheck` for Generic Host / ASP.NET Core dependency injection and scoped per-message handlers.

#### Repository

- MIT license, central package management, deterministic builds, and SourceLink-ready symbol packages (`.snupkg`).
- GitHub Actions CI (Ubuntu + Windows) and tag-driven release workflow publishing to GitHub Packages and,
  optionally, NuGet.org.

[Unreleased]: https://github.com/kzxl/outbox-flow/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/kzxl/outbox-flow/releases/tag/v0.1.0
