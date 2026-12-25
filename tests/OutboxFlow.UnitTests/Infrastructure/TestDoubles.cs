using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Data;
using System.Threading;
using System.Threading.Tasks;
using OutboxFlow.Abstractions;
using OutboxFlow.Core;

namespace OutboxFlow.UnitTests.Infrastructure
{
    /// <summary>Common factories for tests.</summary>
    public static class TestData
    {
        public static readonly TimeSpan Timeout = TimeSpan.FromSeconds(15);

        public static OutboxMessage Message(string topic = "topic.alpha", string payload = "{}", string? idempotencyKey = null) =>
            new OutboxMessage { Topic = topic, PayloadJson = payload, IdempotencyKey = idempotencyKey };

        public static OutboxOptions Options(Action<OutboxOptions>? configure = null)
        {
            OutboxOptions options = new OutboxOptions
            {
                WorkerId = "worker-1",
                BatchSize = 50,
                ChannelCapacity = 50,
                MaxDegreeOfParallelism = 4,
                LeaseDuration = TimeSpan.FromSeconds(30),
                LeaseRenewalInterval = TimeSpan.FromSeconds(10),
                PollIntervalMin = TimeSpan.FromMilliseconds(5),
                PollIntervalMax = TimeSpan.FromMilliseconds(20),
                ShutdownDrainTimeout = TimeSpan.FromSeconds(15),
                RetryBackoff = new RetryBackoffOptions
                {
                    BaseDelay = TimeSpan.FromSeconds(1),
                    MaxDelay = TimeSpan.FromMinutes(1),
                    JitterFactor = 0,
                    UseDecorrelatedJitter = false,
                    MaxAttempts = 5,
                },
            };

            configure?.Invoke(options);
            return options;
        }

        public static async Task WaitUntilAsync(Func<bool> condition, string description)
        {
            using CancellationTokenSource cts = new CancellationTokenSource(Timeout);
            while (!condition())
            {
                if (cts.IsCancellationRequested)
                {
                    throw new TimeoutException("Condition not met in time: " + description);
                }

                await Task.Delay(1).ConfigureAwait(false);
            }
        }
    }

    /// <summary>Handler delegating to a function.</summary>
    public sealed class DelegateHandler : IOutboxHandler
    {
        private readonly Func<OutboxMessage, CancellationToken, Task<OutboxHandleResult>> _handle;
        private int _calls;

        public DelegateHandler(Func<OutboxMessage, CancellationToken, Task<OutboxHandleResult>> handle)
        {
            _handle = handle;
        }

        public int Calls => Volatile.Read(ref _calls);

        public static DelegateHandler Ack() => new DelegateHandler((_, _) => Task.FromResult(OutboxHandleResult.Ack()));

        public Task<OutboxHandleResult> HandleAsync(OutboxMessage message, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _calls);
            return _handle(message, cancellationToken);
        }
    }

    /// <summary>Middleware recording entry and exit into a shared journal.</summary>
    public sealed class RecordingMiddleware : IOutboxMiddleware
    {
        private readonly string _name;
        private readonly ConcurrentQueue<string> _journal;

        public RecordingMiddleware(string name, ConcurrentQueue<string> journal)
        {
            _name = name;
            _journal = journal;
        }

        public async Task<OutboxHandleResult> InvokeAsync(OutboxMessage message, OutboxHandlerDelegate next, CancellationToken cancellationToken)
        {
            _journal.Enqueue(_name + ":before");
            OutboxHandleResult result = await next(message, cancellationToken).ConfigureAwait(false);
            _journal.Enqueue(_name + ":after");
            return result;
        }
    }

    /// <summary>Middleware delegating to a function.</summary>
    public sealed class DelegateMiddleware : IOutboxMiddleware
    {
        private readonly Func<OutboxMessage, OutboxHandlerDelegate, CancellationToken, Task<OutboxHandleResult>> _invoke;

        public DelegateMiddleware(Func<OutboxMessage, OutboxHandlerDelegate, CancellationToken, Task<OutboxHandleResult>> invoke)
        {
            _invoke = invoke;
        }

        public Task<OutboxHandleResult> InvokeAsync(OutboxMessage message, OutboxHandlerDelegate next, CancellationToken cancellationToken) =>
            _invoke(message, next, cancellationToken);
    }

    /// <summary>
    /// Decorator over an <see cref="IOutboxStore"/> that records claims and allows lease renewal and polling to be
    /// overridden.
    /// </summary>
    public sealed class ObservableOutboxStore : IOutboxStore
    {
        private readonly IOutboxStore _inner;
        private readonly ConcurrentQueue<int> _requestedBatchSizes = new ConcurrentQueue<int>();
        private int _extendCalls;
        private long _claimed;

        public ObservableOutboxStore(IOutboxStore inner)
        {
            _inner = inner;
        }

        public Func<long, Task<bool>>? ExtendLeaseOverride { get; set; }

        public Func<Task<IReadOnlyList<OutboxMessage>>>? ClaimOverride { get; set; }

        public Action<int>? Claimed { get; set; }

        public Action? ExtendCalled { get; set; }

        public int ExtendCalls => Volatile.Read(ref _extendCalls);

        public long TotalClaimed => Interlocked.Read(ref _claimed);

        public IReadOnlyCollection<int> RequestedBatchSizes => _requestedBatchSizes.ToArray();

        public Task<long> EnqueueAsync(OutboxMessage message, IDbConnection? connection = null, IDbTransaction? transaction = null, CancellationToken cancellationToken = default) =>
            _inner.EnqueueAsync(message, connection, transaction, cancellationToken);

        public Task<int> EnqueueBatchAsync(IReadOnlyList<OutboxMessage> messages, IDbConnection? connection = null, IDbTransaction? transaction = null, CancellationToken cancellationToken = default) =>
            _inner.EnqueueBatchAsync(messages, connection, transaction, cancellationToken);

        public async Task<IReadOnlyList<OutboxMessage>> ClaimBatchAsync(string workerId, int batchSize, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
        {
            _requestedBatchSizes.Enqueue(batchSize);
            IReadOnlyList<OutboxMessage> batch = ClaimOverride is not null
                ? await ClaimOverride().ConfigureAwait(false)
                : await _inner.ClaimBatchAsync(workerId, batchSize, leaseDuration, cancellationToken).ConfigureAwait(false);
            long total = Interlocked.Add(ref _claimed, batch.Count);
            Claimed?.Invoke((int)total);
            return batch;
        }

        public Task<bool> MarkSucceededAsync(long id, string workerId, CancellationToken cancellationToken = default) =>
            _inner.MarkSucceededAsync(id, workerId, cancellationToken);

        public Task<bool> MarkFailedAsync(long id, string workerId, TimeSpan retryDelay, string? error, CancellationToken cancellationToken = default) =>
            _inner.MarkFailedAsync(id, workerId, retryDelay, error, cancellationToken);

        public Task<bool> MoveToDeadLetterAsync(long id, string workerId, string reason, CancellationToken cancellationToken = default) =>
            _inner.MoveToDeadLetterAsync(id, workerId, reason, cancellationToken);

        public Task<bool> ExtendLeaseAsync(long id, string workerId, TimeSpan leaseDuration, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _extendCalls);
            ExtendCalled?.Invoke();
            return ExtendLeaseOverride is not null
                ? ExtendLeaseOverride(id)
                : _inner.ExtendLeaseAsync(id, workerId, leaseDuration, cancellationToken);
        }

        public Task<int> ReclaimExpiredLeasesAsync(CancellationToken cancellationToken = default) =>
            _inner.ReclaimExpiredLeasesAsync(cancellationToken);

        public Task EnsureSchemaAsync(CancellationToken cancellationToken = default) =>
            _inner.EnsureSchemaAsync(cancellationToken);
    }
}
