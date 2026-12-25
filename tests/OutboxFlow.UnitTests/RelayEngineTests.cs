using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using OutboxFlow.Abstractions;
using OutboxFlow.Core;
using OutboxFlow.UnitTests.Infrastructure;

namespace OutboxFlow.UnitTests
{
    public sealed class RelayEngineTests
    {
        private readonly FakeTimeProvider _clock = new FakeTimeProvider();
        private readonly InMemoryOutboxStore _store;
        private readonly OutboxHandlerRegistry _registry = new OutboxHandlerRegistry();

        public RelayEngineTests()
        {
            _store = new InMemoryOutboxStore(_clock);
        }

        [Fact]
        public async Task Middleware_RunsInRegistrationOrder_AroundHandler()
        {
            ConcurrentQueue<string> journal = new ConcurrentQueue<string>();
            _registry.Register("topic.alpha", new DelegateHandler((_, _) =>
            {
                journal.Enqueue("handler");
                return Task.FromResult(OutboxHandleResult.Ack());
            }));
            await _store.EnqueueAsync(TestData.Message());

            await using OutboxRelayEngine engine = CreateEngine(
                middlewares: new IOutboxMiddleware[] { new RecordingMiddleware("outer", journal), new RecordingMiddleware("inner", journal) });
            await engine.RunOnceAsync();

            Assert.Equal(
                new[] { "outer:before", "inner:before", "handler", "inner:after", "outer:after" },
                journal.ToArray());
        }

        [Fact]
        public async Task Middleware_ShortCircuit_SkipsHandlerAndAcknowledges()
        {
            DelegateHandler handler = DelegateHandler.Ack();
            _registry.Register("topic.alpha", handler);
            long id = await _store.EnqueueAsync(TestData.Message());

            await using OutboxRelayEngine engine = CreateEngine(
                middlewares: new IOutboxMiddleware[] { new DelegateMiddleware((_, _, _) => Task.FromResult(OutboxHandleResult.Ack())) });
            await engine.RunOnceAsync();

            Assert.Equal(0, handler.Calls);
            Assert.Equal(OutboxMessageStatus.Succeeded, _store.Find(id)!.Status);
        }

        [Fact]
        public async Task Middleware_Exception_SchedulesRetryWithBackoff()
        {
            _registry.Register("topic.alpha", DelegateHandler.Ack());
            long id = await _store.EnqueueAsync(TestData.Message());

            await using OutboxRelayEngine engine = CreateEngine(
                middlewares: new IOutboxMiddleware[]
                {
                    new DelegateMiddleware((_, _, _) => throw new InvalidOperationException("middleware exploded")),
                });
            await engine.RunOnceAsync();

            OutboxMessage message = _store.Find(id)!;
            Assert.Equal(OutboxMessageStatus.RetryScheduled, message.Status);
            Assert.Contains("middleware exploded", message.LastError, StringComparison.Ordinal);
            Assert.Equal(_clock.UtcNow + TimeSpan.FromSeconds(1), message.NextAttemptUtc);
            Assert.Equal(1, engine.GetHealthSnapshot().TotalRetried);
        }

        [Fact]
        public async Task HandlerException_OnFinalAttempt_DeadLetters()
        {
            _registry.Register("topic.alpha", new DelegateHandler((_, _) => throw new InvalidOperationException("handler exploded")));
            OutboxMessage message = TestData.Message();
            message.MaxAttempts = 1;
            await _store.EnqueueAsync(message);

            await using OutboxRelayEngine engine = CreateEngine();
            await engine.RunOnceAsync();

            Assert.Equal(OutboxMessageStatus.DeadLettered, _store.Find(message.Id)!.Status);
            DeadLetterEntry entry = Assert.Single(await _store.ListAsync());
            Assert.Contains("handler exploded", entry.Reason, StringComparison.Ordinal);
        }

        [Fact]
        public async Task HandlerDeadLetterResult_MovesMessageToDeadLetterQueue()
        {
            _registry.Register("topic.alpha", new DelegateHandler((_, _) => Task.FromResult(OutboxHandleResult.DeadLetter("not processable"))));
            await _store.EnqueueAsync(TestData.Message());

            await using OutboxRelayEngine engine = CreateEngine();
            await engine.RunOnceAsync();

            Assert.Equal("not processable", Assert.Single(await _store.ListAsync()).Reason);
        }

        [Fact]
        public async Task MissingHandler_DeadLettersByDefault()
        {
            await _store.EnqueueAsync(TestData.Message("topic.unknown"));

            await using OutboxRelayEngine engine = CreateEngine();
            await engine.RunOnceAsync();

            Assert.Contains("topic.unknown", Assert.Single(await _store.ListAsync()).Reason, StringComparison.Ordinal);
        }

        [Fact]
        public async Task MissingHandler_RetriesWhenDeadLetteringIsDisabled()
        {
            long id = await _store.EnqueueAsync(TestData.Message("topic.unknown"));

            await using OutboxRelayEngine engine = CreateEngine(TestData.Options(o => o.DeadLetterOnMissingHandler = false));
            await engine.RunOnceAsync();

            Assert.Equal(OutboxMessageStatus.RetryScheduled, _store.Find(id)!.Status);
            Assert.Empty(await _store.ListAsync());
        }

        [Fact]
        public async Task ExplicitRetryDelay_OverridesBackoffPolicy()
        {
            _registry.Register("topic.alpha", new DelegateHandler((_, _) =>
                Task.FromResult(OutboxHandleResult.Retry(TimeSpan.FromMinutes(7), "later"))));
            long id = await _store.EnqueueAsync(TestData.Message());

            await using OutboxRelayEngine engine = CreateEngine();
            await engine.RunOnceAsync();

            OutboxMessage message = _store.Find(id)!;
            Assert.Equal(_clock.UtcNow + TimeSpan.FromMinutes(7), message.NextAttemptUtc);
            Assert.Equal("later", message.LastError);
        }

        [Fact]
        public async Task ScheduledMessage_IsRelayedOnlyAfterScheduledUtc()
        {
            DelegateHandler handler = DelegateHandler.Ack();
            _registry.Register("topic.alpha", handler);
            OutboxMessage message = TestData.Message();
            message.ScheduledUtc = _clock.UtcNow.AddMinutes(10);
            await _store.EnqueueAsync(message);

            await using OutboxRelayEngine engine = CreateEngine();
            Assert.Equal(0, await engine.RunOnceAsync());
            Assert.Equal(0, handler.Calls);

            _clock.Advance(TimeSpan.FromMinutes(10));
            Assert.Equal(1, await engine.RunOnceAsync());
            Assert.Equal(1, handler.Calls);
        }

        [Fact]
        public async Task RunOnce_EnforcesMaxDegreeOfParallelism()
        {
            int current = 0;
            int max = 0;
            TaskCompletionSource saturated = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            TaskCompletionSource release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _registry.Register("topic.alpha", new DelegateHandler(async (_, _) =>
            {
                int now = Interlocked.Increment(ref current);
                UpdateMax(ref max, now);
                if (now == 3)
                {
                    saturated.TrySetResult();
                }

                await release.Task;
                Interlocked.Decrement(ref current);
                return OutboxHandleResult.Ack();
            }));
            await _store.EnqueueBatchAsync(Enumerable.Range(0, 9).Select(_ => TestData.Message()).ToList());

            await using OutboxRelayEngine engine = CreateEngine(TestData.Options(o => o.MaxDegreeOfParallelism = 3));
            Task<int> run = engine.RunOnceAsync();

            await saturated.Task.WaitAsync(TestData.Timeout);
            Assert.Equal(3, Volatile.Read(ref current));
            release.SetResult();

            Assert.Equal(9, await run.WaitAsync(TestData.Timeout));
            Assert.Equal(3, Volatile.Read(ref max));
            Assert.Equal(9, _store.CountByStatus(OutboxMessageStatus.Succeeded));
        }

        [Fact]
        public async Task Running_BoundedChannel_AppliesBackpressureToClaims()
        {
            ObservableOutboxStore store = new ObservableOutboxStore(_store);
            TaskCompletionSource entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            TaskCompletionSource release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _registry.Register("topic.alpha", new DelegateHandler(async (_, _) =>
            {
                entered.TrySetResult();
                await release.Task;
                return OutboxHandleResult.Ack();
            }));
            await _store.EnqueueBatchAsync(Enumerable.Range(0, 20).Select(_ => TestData.Message()).ToList());

            OutboxOptions options = TestData.Options(o =>
            {
                o.ChannelCapacity = 2;
                o.BatchSize = 10;
                o.MaxDegreeOfParallelism = 1;
            });
            await using OutboxRelayEngine engine = new OutboxRelayEngine(store, _registry, options, timeProvider: _clock);
            await engine.StartAsync();

            await entered.Task.WaitAsync(TestData.Timeout);
            await TestData.WaitUntilAsync(() => store.TotalClaimed >= 3, "buffer filled");

            // One message in the handler plus a full buffer; the poller cannot claim more until the handler completes.
            Assert.Equal(3, store.TotalClaimed);
            Assert.All(store.RequestedBatchSizes, size => Assert.InRange(size, 1, 2));
            Assert.InRange(engine.GetHealthSnapshot().ChannelDepth, 0, 2);
            Assert.Equal(1, engine.GetHealthSnapshot().InFlight);

            release.SetResult();
            await TestData.WaitUntilAsync(() => _store.CountByStatus(OutboxMessageStatus.Succeeded) == 20, "all relayed");
            await engine.StopAsync();

            Assert.All(store.RequestedBatchSizes, size => Assert.InRange(size, 1, 2));
        }

        [Fact]
        public async Task StopAsync_DrainsInFlightMessagesGracefully()
        {
            TaskCompletionSource entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            TaskCompletionSource release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _registry.Register("topic.alpha", new DelegateHandler(async (_, ct) =>
            {
                entered.TrySetResult();
                await release.Task.WaitAsync(ct);
                return OutboxHandleResult.Ack();
            }));
            long id = await _store.EnqueueAsync(TestData.Message());

            await using OutboxRelayEngine engine = CreateEngine();
            await engine.StartAsync();
            await entered.Task.WaitAsync(TestData.Timeout);

            Task stopping = engine.StopAsync();
            Assert.False(engine.IsRunning);
            Assert.False(stopping.IsCompleted);

            release.SetResult();
            await stopping.WaitAsync(TestData.Timeout);

            Assert.Equal(OutboxMessageStatus.Succeeded, _store.Find(id)!.Status);
            OutboxHealthSnapshot snapshot = engine.GetHealthSnapshot();
            Assert.False(snapshot.IsRunning);
            Assert.Equal(0, snapshot.InFlight);
            Assert.Equal(1, snapshot.TotalSucceeded);
        }

        [Fact]
        public async Task StopAsync_AfterDrainTimeout_CancelsHandlersAndKeepsLease()
        {
            TaskCompletionSource entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            bool cancelled = false;
            _registry.Register("topic.alpha", new DelegateHandler(async (_, ct) =>
            {
                entered.TrySetResult();
                try
                {
                    await Task.Delay(Timeout.Infinite, ct);
                }
                catch (OperationCanceledException)
                {
                    cancelled = true;
                    throw;
                }

                return OutboxHandleResult.Ack();
            }));
            long id = await _store.EnqueueAsync(TestData.Message());

            await using OutboxRelayEngine engine = CreateEngine(TestData.Options(o => o.ShutdownDrainTimeout = TimeSpan.Zero));
            await engine.StartAsync();
            await entered.Task.WaitAsync(TestData.Timeout);

            await engine.StopAsync().WaitAsync(TestData.Timeout);

            Assert.True(cancelled);
            Assert.Equal(OutboxMessageStatus.Processing, _store.Find(id)!.Status);
            Assert.Equal(0, engine.GetHealthSnapshot().TotalSucceeded);
        }

        [Fact]
        public async Task HealthSnapshot_TracksOutcomeCounters()
        {
            _registry.Register("topic.ack", DelegateHandler.Ack());
            _registry.Register("topic.retry", new DelegateHandler((_, _) => Task.FromResult(OutboxHandleResult.Retry())));
            _registry.Register("topic.dead", new DelegateHandler((_, _) => Task.FromResult(OutboxHandleResult.DeadLetter("bad"))));
            await _store.EnqueueAsync(TestData.Message("topic.ack"));
            await _store.EnqueueAsync(TestData.Message("topic.ack"));
            await _store.EnqueueAsync(TestData.Message("topic.ack"));
            await _store.EnqueueAsync(TestData.Message("topic.retry"));
            await _store.EnqueueAsync(TestData.Message("topic.dead"));

            await using OutboxRelayEngine engine = CreateEngine();
            Assert.Equal(5, await engine.RunOnceAsync());

            OutboxHealthSnapshot snapshot = engine.GetHealthSnapshot();
            Assert.Equal("worker-1", snapshot.WorkerId);
            Assert.False(snapshot.IsRunning);
            Assert.False(snapshot.IsHealthy);
            Assert.Equal(5, snapshot.TotalClaimed);
            Assert.Equal(5, snapshot.LastClaimCount);
            Assert.Equal(3, snapshot.TotalSucceeded);
            Assert.Equal(1, snapshot.TotalRetried);
            Assert.Equal(1, snapshot.TotalDeadLettered);
            Assert.Equal(0, snapshot.TotalLeasesLost);
            Assert.Equal(_clock.UtcNow, snapshot.LastPollUtc);
        }

        [Fact]
        public async Task Lifecycle_RejectsDoubleStartAndRunOnceWhileRunning()
        {
            await using OutboxRelayEngine engine = CreateEngine();
            await engine.StartAsync();

            await Assert.ThrowsAsync<InvalidOperationException>(() => engine.StartAsync());
            await Assert.ThrowsAsync<InvalidOperationException>(() => engine.RunOnceAsync());

            await engine.StopAsync();
            Assert.False(engine.IsRunning);
        }

        private static void UpdateMax(ref int max, int candidate)
        {
            int observed;
            do
            {
                observed = Volatile.Read(ref max);
                if (candidate <= observed)
                {
                    return;
                }
            }
            while (Interlocked.CompareExchange(ref max, candidate, observed) != observed);
        }

        private OutboxRelayEngine CreateEngine(OutboxOptions? options = null, IOutboxMiddleware[]? middlewares = null) =>
            new OutboxRelayEngine(_store, _registry, options ?? TestData.Options(), middlewares: middlewares, timeProvider: _clock);
    }
}
