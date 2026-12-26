using System;
using System.Collections.Generic;
using System.Data;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using OutboxFlow.Abstractions;

namespace OutboxFlow.Core
{
    /// <summary>
    /// Thread-safe in-memory implementation of <see cref="IOutboxStore"/> and <see cref="IDeadLetterOperator"/>.
    /// Intended for tests and single-process scenarios; it applies the same scheduling, lease, and dead-letter rules
    /// as durable stores.
    /// </summary>
    /// <remarks>
    /// Messages are copied on the way in and out, so callers never observe or mutate internal state.
    /// The <see cref="IDbConnection"/> and <see cref="IDbTransaction"/> arguments are ignored.
    /// </remarks>
    public sealed class InMemoryOutboxStore
        : IOutboxStore, IDeadLetterOperator, IOutboxMaintenanceStore, IBatchLeaseStore, IOutboxMetricsStore
    {
        private readonly object _gate = new object();
        private readonly Dictionary<long, OutboxMessage> _messages = new Dictionary<long, OutboxMessage>();
        private readonly Dictionary<long, DeadLetterEntry> _deadLetters = new Dictionary<long, DeadLetterEntry>();
        private readonly ITimeProvider _timeProvider;
        private readonly IOutboxSignal? _signal;
        private readonly int _defaultMaxAttempts;
        private long _nextMessageId;
        private long _nextDeadLetterId;

        /// <summary>Initializes a new instance.</summary>
        /// <param name="timeProvider">Clock used for scheduling and leases; defaults to the system clock.</param>
        /// <param name="signal">Optional signal notified whenever messages become claimable through enqueue or replay.</param>
        /// <param name="defaultMaxAttempts">Attempt limit stamped on messages enqueued without one.</param>
        public InMemoryOutboxStore(ITimeProvider? timeProvider = null, IOutboxSignal? signal = null, int defaultMaxAttempts = 10)
        {
            _timeProvider = timeProvider ?? SystemTimeProvider.Instance;
            _signal = signal;
            _defaultMaxAttempts = Guard.Positive(defaultMaxAttempts, nameof(defaultMaxAttempts));
        }

        /// <summary>Gets the number of stored messages (all states).</summary>
        public int Count
        {
            get
            {
                lock (_gate)
                {
                    return _messages.Count;
                }
            }
        }

        /// <summary>Returns a copy of a stored message.</summary>
        /// <param name="id">Message identifier.</param>
        /// <returns>The message copy, or <see langword="null"/> when not found.</returns>
        public OutboxMessage? Find(long id)
        {
            lock (_gate)
            {
                return _messages.TryGetValue(id, out OutboxMessage? message) ? message.Clone() : null;
            }
        }

        /// <summary>Returns copies of all stored messages ordered by identifier.</summary>
        /// <returns>The message snapshot.</returns>
        public IReadOnlyList<OutboxMessage> Snapshot()
        {
            lock (_gate)
            {
                return _messages.Values.OrderBy(m => m.Id).Select(m => m.Clone()).ToList();
            }
        }

        /// <summary>Counts messages in a given state.</summary>
        /// <param name="status">State to count.</param>
        /// <returns>The number of messages in <paramref name="status"/>.</returns>
        public int CountByStatus(OutboxMessageStatus status)
        {
            lock (_gate)
            {
                return _messages.Values.Count(m => m.Status == status);
            }
        }

        /// <inheritdoc />
        public Task<long> EnqueueAsync(
            OutboxMessage message,
            IDbConnection? connection = null,
            IDbTransaction? transaction = null,
            CancellationToken cancellationToken = default)
        {
            Guard.NotNull(message, nameof(message));
            cancellationToken.ThrowIfCancellationRequested();
            Validate(message);

            long id;
            lock (_gate)
            {
                id = AddUnderLock(message, _timeProvider.UtcNow);
            }

            _signal?.Notify();
            return Task.FromResult(id);
        }

        /// <inheritdoc />
        public Task<int> EnqueueBatchAsync(
            IReadOnlyList<OutboxMessage> messages,
            IDbConnection? connection = null,
            IDbTransaction? transaction = null,
            CancellationToken cancellationToken = default)
        {
            Guard.NotNull(messages, nameof(messages));
            cancellationToken.ThrowIfCancellationRequested();

            // Validate everything first so the batch is all-or-nothing.
            for (int i = 0; i < messages.Count; i++)
            {
                OutboxMessage? message = messages[i];
                if (message is null)
                {
                    throw new ArgumentException("Batch must not contain null messages.", nameof(messages));
                }

                Validate(message);
            }

            if (messages.Count == 0)
            {
                return Task.FromResult(0);
            }

            lock (_gate)
            {
                DateTime now = _timeProvider.UtcNow;
                for (int i = 0; i < messages.Count; i++)
                {
                    AddUnderLock(messages[i], now);
                }
            }

            _signal?.Notify();
            return Task.FromResult(messages.Count);
        }

        /// <inheritdoc />
        public Task<IReadOnlyList<OutboxMessage>> ClaimBatchAsync(
            string workerId,
            int batchSize,
            TimeSpan leaseDuration,
            CancellationToken cancellationToken = default)
        {
            Guard.NotNullOrWhiteSpace(workerId, nameof(workerId));
            Guard.Positive(batchSize, nameof(batchSize));
            Guard.Positive(leaseDuration, nameof(leaseDuration));
            cancellationToken.ThrowIfCancellationRequested();

            lock (_gate)
            {
                DateTime now = _timeProvider.UtcNow;
                List<OutboxMessage> due = _messages.Values
                    .Where(m => IsClaimable(m, now))
                    .OrderBy(m => m.NextAttemptUtc)
                    .ThenBy(m => m.Id)
                    .Take(batchSize)
                    .ToList();

                List<OutboxMessage> claimed = new List<OutboxMessage>(due.Count);
                foreach (OutboxMessage message in due)
                {
                    message.Status = OutboxMessageStatus.Processing;
                    message.LockedBy = workerId;
                    message.LockedUntilUtc = now + leaseDuration;
                    message.AttemptCount++;
                    claimed.Add(message.Clone());
                }

                return Task.FromResult<IReadOnlyList<OutboxMessage>>(claimed);
            }
        }

        /// <inheritdoc />
        public Task<bool> MarkSucceededAsync(long id, string workerId, CancellationToken cancellationToken = default)
        {
            Guard.NotNull(workerId, nameof(workerId));
            cancellationToken.ThrowIfCancellationRequested();

            lock (_gate)
            {
                DateTime now = _timeProvider.UtcNow;
                if (!TryGetOwned(id, workerId, now, out OutboxMessage? message))
                {
                    return Task.FromResult(false);
                }

                message.Status = OutboxMessageStatus.Succeeded;
                message.ProcessedUtc = now;
                ReleaseLease(message);
                return Task.FromResult(true);
            }
        }

        /// <inheritdoc />
        public Task<bool> MarkFailedAsync(
            long id,
            string workerId,
            TimeSpan retryDelay,
            string? error,
            CancellationToken cancellationToken = default)
        {
            Guard.NotNull(workerId, nameof(workerId));
            if (retryDelay < TimeSpan.Zero)
            {
                throw new ArgumentOutOfRangeException(nameof(retryDelay), "Retry delay must not be negative.");
            }

            cancellationToken.ThrowIfCancellationRequested();

            lock (_gate)
            {
                DateTime now = _timeProvider.UtcNow;
                if (!TryGetOwned(id, workerId, now, out OutboxMessage? message))
                {
                    return Task.FromResult(false);
                }

                message.Status = OutboxMessageStatus.RetryScheduled;
                message.NextAttemptUtc = now + retryDelay;
                message.LastError = error;
                ReleaseLease(message);
                return Task.FromResult(true);
            }
        }

        /// <inheritdoc />
        public Task<bool> MoveToDeadLetterAsync(
            long id,
            string workerId,
            string reason,
            CancellationToken cancellationToken = default)
        {
            Guard.NotNull(workerId, nameof(workerId));
            Guard.NotNull(reason, nameof(reason));
            cancellationToken.ThrowIfCancellationRequested();

            lock (_gate)
            {
                DateTime now = _timeProvider.UtcNow;
                if (!TryGetOwned(id, workerId, now, out OutboxMessage? message))
                {
                    return Task.FromResult(false);
                }

                string? previousError = message.LastError;
                message.Status = OutboxMessageStatus.DeadLettered;
                message.ProcessedUtc = now;
                message.LastError = reason;
                ReleaseLease(message);

                DeadLetterEntry entry = DeadLetterEntry.FromMessage(message, reason, now);
                entry.LastError = previousError;
                entry.Id = ++_nextDeadLetterId;
                _deadLetters.Add(entry.Id, entry);
                return Task.FromResult(true);
            }
        }

        /// <inheritdoc />
        public Task<bool> ExtendLeaseAsync(
            long id,
            string workerId,
            TimeSpan leaseDuration,
            CancellationToken cancellationToken = default)
        {
            Guard.NotNull(workerId, nameof(workerId));
            Guard.Positive(leaseDuration, nameof(leaseDuration));
            cancellationToken.ThrowIfCancellationRequested();

            lock (_gate)
            {
                DateTime now = _timeProvider.UtcNow;
                if (!TryGetOwned(id, workerId, now, out OutboxMessage? message))
                {
                    return Task.FromResult(false);
                }

                message.LockedUntilUtc = now + leaseDuration;
                return Task.FromResult(true);
            }
        }

        /// <inheritdoc />
        public Task<int> ReclaimExpiredLeasesAsync(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();

            int reclaimed = 0;
            lock (_gate)
            {
                DateTime now = _timeProvider.UtcNow;
                foreach (OutboxMessage message in _messages.Values)
                {
                    if (message.Status == OutboxMessageStatus.Processing
                        && (!message.LockedUntilUtc.HasValue || message.LockedUntilUtc.Value <= now))
                    {
                        message.Status = OutboxMessageStatus.RetryScheduled;
                        message.NextAttemptUtc = now;
                        message.LastError = "Lease held by '" + message.LockedBy + "' expired before completion.";
                        ReleaseLease(message);
                        reclaimed++;
                    }
                }
            }

            if (reclaimed > 0)
            {
                _signal?.Notify();
            }

            return Task.FromResult(reclaimed);
        }

        /// <inheritdoc />
        public Task EnsureSchemaAsync(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.CompletedTask;
        }

        /// <inheritdoc />
        public Task<IReadOnlyList<DeadLetterEntry>> ListAsync(
            string? topic = null,
            int skip = 0,
            int take = 100,
            CancellationToken cancellationToken = default)
        {
            if (skip < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(skip), "Skip must not be negative.");
            }

            Guard.Positive(take, nameof(take));
            cancellationToken.ThrowIfCancellationRequested();

            lock (_gate)
            {
                List<DeadLetterEntry> page = _deadLetters.Values
                    .Where(e => MatchesTopic(e, topic))
                    .OrderByDescending(e => e.DeadLetteredUtc)
                    .ThenByDescending(e => e.Id)
                    .Skip(skip)
                    .Take(take)
                    .Select(e => e.Clone())
                    .ToList();

                return Task.FromResult<IReadOnlyList<DeadLetterEntry>>(page);
            }
        }

        /// <inheritdoc />
        public Task<bool> ReplayAsync(long deadLetterId, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();

            bool replayed;
            lock (_gate)
            {
                replayed = _deadLetters.TryGetValue(deadLetterId, out DeadLetterEntry? entry)
                    && ReplayUnderLock(entry, _timeProvider.UtcNow);
            }

            if (replayed)
            {
                _signal?.Notify();
            }

            return Task.FromResult(replayed);
        }

        /// <inheritdoc />
        public Task<int> ReplayAllAsync(string? topic = null, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();

            int replayed = 0;
            lock (_gate)
            {
                DateTime now = _timeProvider.UtcNow;
                foreach (DeadLetterEntry entry in _deadLetters.Values.OrderBy(e => e.Id).ToList())
                {
                    if (MatchesTopic(entry, topic) && ReplayUnderLock(entry, now))
                    {
                        replayed++;
                    }
                }
            }

            if (replayed > 0)
            {
                _signal?.Notify();
            }

            return Task.FromResult(replayed);
        }

        /// <inheritdoc />
        public Task<int> PurgeAsync(DateTime? olderThanUtc = null, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();

            lock (_gate)
            {
                List<DeadLetterEntry> purge = _deadLetters.Values
                    .Where(e => !olderThanUtc.HasValue || e.DeadLetteredUtc < olderThanUtc.Value)
                    .ToList();

                foreach (DeadLetterEntry entry in purge)
                {
                    _deadLetters.Remove(entry.Id);

                    // Drop the originating message only while it is still dead-lettered (not replayed and re-queued).
                    if (_messages.TryGetValue(entry.OutboxMessageId, out OutboxMessage? message)
                        && message.Status == OutboxMessageStatus.DeadLettered)
                    {
                        _messages.Remove(entry.OutboxMessageId);
                    }
                }

                return Task.FromResult(purge.Count);
            }
        }

        /// <inheritdoc />
        public Task<int> PruneSucceededAsync(DateTime olderThanUtc, int batchSize, CancellationToken cancellationToken = default)
        {
            Guard.Positive(batchSize, nameof(batchSize));
            cancellationToken.ThrowIfCancellationRequested();

            // Mirrors the chunked delete of durable stores: each chunk is applied under its own lock acquisition.
            int total = 0;
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                int deleted;
                lock (_gate)
                {
                    List<long> chunk = _messages.Values
                        .Where(m => m.Status == OutboxMessageStatus.Succeeded
                            && m.ProcessedUtc.HasValue
                            && m.ProcessedUtc.Value < olderThanUtc)
                        .OrderBy(m => m.ProcessedUtc)
                        .ThenBy(m => m.Id)
                        .Take(batchSize)
                        .Select(m => m.Id)
                        .ToList();

                    foreach (long id in chunk)
                    {
                        _messages.Remove(id);
                    }

                    deleted = chunk.Count;
                }

                total += deleted;
                if (deleted < batchSize)
                {
                    return Task.FromResult(total);
                }
            }
        }

        /// <inheritdoc />
        public Task<IReadOnlyDictionary<long, bool>> ExtendLeaseBatchAsync(
            IReadOnlyList<long> ids,
            string workerId,
            TimeSpan leaseDuration,
            CancellationToken cancellationToken = default)
        {
            Guard.NotNull(ids, nameof(ids));
            Guard.NotNull(workerId, nameof(workerId));
            Guard.Positive(leaseDuration, nameof(leaseDuration));
            cancellationToken.ThrowIfCancellationRequested();

            Dictionary<long, bool> result = new Dictionary<long, bool>(ids.Count);
            lock (_gate)
            {
                DateTime now = _timeProvider.UtcNow;
                foreach (long id in ids)
                {
                    if (result.ContainsKey(id))
                    {
                        continue;
                    }

                    if (TryGetOwned(id, workerId, now, out OutboxMessage? message))
                    {
                        message.LockedUntilUtc = now + leaseDuration;
                        result[id] = true;
                    }
                    else
                    {
                        result[id] = false;
                    }
                }
            }

            return Task.FromResult<IReadOnlyDictionary<long, bool>>(result);
        }

        /// <inheritdoc />
        public Task<OutboxQueueMetrics> GetQueueMetricsAsync(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();

            OutboxQueueMetrics metrics = new OutboxQueueMetrics();
            lock (_gate)
            {
                foreach (OutboxMessage message in _messages.Values)
                {
                    switch (message.Status)
                    {
                        case OutboxMessageStatus.Pending:
                            metrics.PendingCount++;
                            break;
                        case OutboxMessageStatus.RetryScheduled:
                            metrics.RetryScheduledCount++;
                            break;
                        case OutboxMessageStatus.DeadLettered:
                            metrics.DeadLetterCount++;
                            break;
                        default:
                            continue;
                    }

                    if (message.Status != OutboxMessageStatus.DeadLettered
                        && (!metrics.OldestPendingUtc.HasValue || message.NextAttemptUtc < metrics.OldestPendingUtc.Value))
                    {
                        metrics.OldestPendingUtc = message.NextAttemptUtc;
                    }
                }
            }

            return Task.FromResult(metrics);
        }

        private static void Validate(OutboxMessage message)
        {
            if (string.IsNullOrWhiteSpace(message.Topic))
            {
                throw new ArgumentException("Message topic must be provided.", nameof(message));
            }

            if (message.PayloadJson is null)
            {
                throw new ArgumentException("Message payload must not be null.", nameof(message));
            }
        }

        private static bool IsClaimable(OutboxMessage message, DateTime now) =>
            (message.Status == OutboxMessageStatus.Pending || message.Status == OutboxMessageStatus.RetryScheduled)
            && message.NextAttemptUtc <= now
            && (!message.ScheduledUtc.HasValue || message.ScheduledUtc.Value <= now);

        private static bool MatchesTopic(DeadLetterEntry entry, string? topic) =>
            topic is null || string.Equals(entry.Topic, topic, StringComparison.OrdinalIgnoreCase);

        private static void ReleaseLease(OutboxMessage message)
        {
            message.LockedBy = null;
            message.LockedUntilUtc = null;
        }

        private long AddUnderLock(OutboxMessage source, DateTime now)
        {
            OutboxMessage stored = source.Clone();
            stored.Id = ++_nextMessageId;
            if (stored.MessageId == Guid.Empty)
            {
                stored.MessageId = Guid.NewGuid();
            }

            stored.Status = OutboxMessageStatus.Pending;
            stored.AttemptCount = 0;
            stored.MaxAttempts = stored.MaxAttempts > 0 ? stored.MaxAttempts : _defaultMaxAttempts;
            if (stored.ScheduledUtc.HasValue)
            {
                stored.ScheduledUtc = stored.ScheduledUtc.Value.Kind == DateTimeKind.Local
                    ? stored.ScheduledUtc.Value.ToUniversalTime()
                    : DateTime.SpecifyKind(stored.ScheduledUtc.Value, DateTimeKind.Utc);
            }

            stored.CreatedUtc = now;
            stored.NextAttemptUtc = stored.ScheduledUtc.HasValue && stored.ScheduledUtc.Value > now
                ? stored.ScheduledUtc.Value
                : now;
            stored.LockedBy = null;
            stored.LockedUntilUtc = null;
            stored.ProcessedUtc = null;
            stored.LastError = null;
            _messages.Add(stored.Id, stored);

            // Reflect store-assigned values back to the caller's instance.
            source.Id = stored.Id;
            source.MessageId = stored.MessageId;
            source.Status = stored.Status;
            source.MaxAttempts = stored.MaxAttempts;
            source.CreatedUtc = stored.CreatedUtc;
            source.NextAttemptUtc = stored.NextAttemptUtc;
            return stored.Id;
        }

        private bool TryGetOwned(long id, string workerId, DateTime now, out OutboxMessage message)
        {
            if (_messages.TryGetValue(id, out OutboxMessage? found)
                && found.Status == OutboxMessageStatus.Processing
                && string.Equals(found.LockedBy, workerId, StringComparison.Ordinal)
                && found.LockedUntilUtc.HasValue
                && found.LockedUntilUtc.Value > now)
            {
                message = found;
                return true;
            }

            message = null!;
            return false;
        }

        private bool ReplayUnderLock(DeadLetterEntry entry, DateTime now)
        {
            if (entry.ReplayedUtc.HasValue)
            {
                return false;
            }

            if (_messages.TryGetValue(entry.OutboxMessageId, out OutboxMessage? message))
            {
                if (message.Status != OutboxMessageStatus.DeadLettered)
                {
                    return false;
                }
            }
            else
            {
                // The originating message is gone; rebuild it from the snapshot.
                message = new OutboxMessage
                {
                    Id = entry.OutboxMessageId,
                    MessageId = entry.MessageId,
                    TenantId = entry.TenantId,
                    Topic = entry.Topic,
                    PayloadJson = entry.PayloadJson,
                    HeadersJson = entry.HeadersJson,
                    IdempotencyKey = entry.IdempotencyKey,
                    CorrelationId = entry.CorrelationId,
                    MaxAttempts = entry.MaxAttempts,
                    CreatedUtc = entry.CreatedUtc,
                };
                _messages[message.Id] = message;
            }

            message.Status = OutboxMessageStatus.Pending;
            message.AttemptCount = 0;
            message.NextAttemptUtc = now;
            message.ScheduledUtc = null;
            message.ProcessedUtc = null;
            message.LastError = null;
            ReleaseLease(message);
            entry.ReplayedUtc = now;
            return true;
        }
    }
}
