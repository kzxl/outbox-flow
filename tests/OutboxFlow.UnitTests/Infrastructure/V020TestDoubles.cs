using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Data;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using OutboxFlow.Abstractions;

namespace OutboxFlow.UnitTests.Infrastructure
{
    /// <summary>Signal that counts notifications.</summary>
    public sealed class CountingSignal : IOutboxSignal
    {
        private int _count;

        public int Count => Volatile.Read(ref _count);

        public void Notify() => Interlocked.Increment(ref _count);

        public Task<bool> WaitAsync(TimeSpan timeout, CancellationToken cancellationToken = default) =>
            Task.Delay(timeout, cancellationToken).ContinueWith(_ => false, TaskScheduler.Default);
    }

    /// <summary>Scriptable <see cref="IBatchLeaseStore"/> recording every call.</summary>
    public sealed class FakeBatchLeaseStore : IBatchLeaseStore
    {
        private readonly ConcurrentQueue<long[]> _calls = new ConcurrentQueue<long[]>();

        public Func<IReadOnlyList<long>, Task<IReadOnlyDictionary<long, bool>>> Responder { get; set; } =
            ids => Task.FromResult<IReadOnlyDictionary<long, bool>>(ids.Distinct().ToDictionary(id => id, _ => true));

        public IReadOnlyList<long[]> Calls => _calls.ToArray();

        public Task<IReadOnlyDictionary<long, bool>> ExtendLeaseBatchAsync(
            IReadOnlyList<long> ids,
            string workerId,
            TimeSpan leaseDuration,
            CancellationToken cancellationToken = default)
        {
            _calls.Enqueue(ids.ToArray());
            return Responder(ids);
        }

        public static Task<IReadOnlyDictionary<long, bool>> Result(IReadOnlyList<long> ids, params long[] lost) =>
            Task.FromResult<IReadOnlyDictionary<long, bool>>(ids.Distinct().ToDictionary(id => id, id => !lost.Contains(id)));
    }

    /// <summary>
    /// Delegating store that exposes <see cref="IBatchLeaseStore"/> with an optional override and counts per-message renewals.
    /// </summary>
    public sealed class BatchCapableStore : IOutboxStore, IBatchLeaseStore
    {
        private readonly IOutboxStore _inner;
        private readonly IBatchLeaseStore _innerBatch;
        private int _singleExtendCalls;
        private int _batchExtendCalls;

        public BatchCapableStore(Core.InMemoryOutboxStore inner)
        {
            _inner = inner;
            _innerBatch = inner;
        }

        public Func<IReadOnlyList<long>, Task<IReadOnlyDictionary<long, bool>>>? BatchOverride { get; set; }

        public int SingleExtendCalls => Volatile.Read(ref _singleExtendCalls);

        public int BatchExtendCalls => Volatile.Read(ref _batchExtendCalls);

        public Task<long> EnqueueAsync(OutboxMessage message, IDbConnection? connection = null, IDbTransaction? transaction = null, CancellationToken cancellationToken = default) =>
            _inner.EnqueueAsync(message, connection, transaction, cancellationToken);

        public Task<int> EnqueueBatchAsync(IReadOnlyList<OutboxMessage> messages, IDbConnection? connection = null, IDbTransaction? transaction = null, CancellationToken cancellationToken = default) =>
            _inner.EnqueueBatchAsync(messages, connection, transaction, cancellationToken);

        public Task<IReadOnlyList<OutboxMessage>> ClaimBatchAsync(string workerId, int batchSize, TimeSpan leaseDuration, CancellationToken cancellationToken = default) =>
            _inner.ClaimBatchAsync(workerId, batchSize, leaseDuration, cancellationToken);

        public Task<bool> MarkSucceededAsync(long id, string workerId, CancellationToken cancellationToken = default) =>
            _inner.MarkSucceededAsync(id, workerId, cancellationToken);

        public Task<bool> MarkFailedAsync(long id, string workerId, TimeSpan retryDelay, string? error, CancellationToken cancellationToken = default) =>
            _inner.MarkFailedAsync(id, workerId, retryDelay, error, cancellationToken);

        public Task<bool> MoveToDeadLetterAsync(long id, string workerId, string reason, CancellationToken cancellationToken = default) =>
            _inner.MoveToDeadLetterAsync(id, workerId, reason, cancellationToken);

        public Task<bool> ExtendLeaseAsync(long id, string workerId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _singleExtendCalls);
            return _inner.ExtendLeaseAsync(id, workerId, leaseDuration, cancellationToken);
        }

        public Task<int> ReclaimExpiredLeasesAsync(CancellationToken cancellationToken = default) =>
            _inner.ReclaimExpiredLeasesAsync(cancellationToken);

        public Task EnsureSchemaAsync(CancellationToken cancellationToken = default) =>
            _inner.EnsureSchemaAsync(cancellationToken);

        public Task<IReadOnlyDictionary<long, bool>> ExtendLeaseBatchAsync(IReadOnlyList<long> ids, string workerId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _batchExtendCalls);
            return BatchOverride is not null
                ? BatchOverride(ids)
                : _innerBatch.ExtendLeaseBatchAsync(ids, workerId, leaseDuration, cancellationToken);
        }
    }

    /// <summary>Store that never yields work and answers queue metrics from a delegate.</summary>
    public sealed class StubMetricsStore : IOutboxStore, IOutboxMetricsStore
    {
        public Func<OutboxQueueMetrics> Metrics { get; set; } = () => new OutboxQueueMetrics();

        public Task<long> EnqueueAsync(OutboxMessage message, IDbConnection? connection = null, IDbTransaction? transaction = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(1L);

        public Task<int> EnqueueBatchAsync(IReadOnlyList<OutboxMessage> messages, IDbConnection? connection = null, IDbTransaction? transaction = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(messages.Count);

        public Task<IReadOnlyList<OutboxMessage>> ClaimBatchAsync(string workerId, int batchSize, TimeSpan leaseDuration, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<OutboxMessage>>(Array.Empty<OutboxMessage>());

        public Task<bool> MarkSucceededAsync(long id, string workerId, CancellationToken cancellationToken = default) => Task.FromResult(false);

        public Task<bool> MarkFailedAsync(long id, string workerId, TimeSpan retryDelay, string? error, CancellationToken cancellationToken = default) =>
            Task.FromResult(false);

        public Task<bool> MoveToDeadLetterAsync(long id, string workerId, string reason, CancellationToken cancellationToken = default) =>
            Task.FromResult(false);

        public Task<bool> ExtendLeaseAsync(long id, string workerId, TimeSpan leaseDuration, CancellationToken cancellationToken = default) =>
            Task.FromResult(false);

        public Task<int> ReclaimExpiredLeasesAsync(CancellationToken cancellationToken = default) => Task.FromResult(0);

        public Task EnsureSchemaAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task<OutboxQueueMetrics> GetQueueMetricsAsync(CancellationToken cancellationToken = default) =>
            Task.FromResult(Metrics());
    }
}
