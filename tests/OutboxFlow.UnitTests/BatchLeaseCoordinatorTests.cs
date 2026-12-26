using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using OutboxFlow.Abstractions;
using OutboxFlow.Core;
using OutboxFlow.UnitTests.Infrastructure;

namespace OutboxFlow.UnitTests
{
    public sealed class BatchLeaseCoordinatorTests
    {
        // Long intervals keep the background loop idle so that RenewNowAsync drives renewal deterministically.
        private static readonly TimeSpan IdleLease = TimeSpan.FromMinutes(10);
        private static readonly TimeSpan IdleInterval = TimeSpan.FromMinutes(5);

        private readonly FakeBatchLeaseStore _store = new FakeBatchLeaseStore();

        [Fact]
        public async Task RenewNow_CoalescesAllRegistrationsIntoOneCall()
        {
            await using BatchLeaseCoordinator coordinator = new BatchLeaseCoordinator(_store, "worker-1", IdleLease, IdleInterval);
            await using BatchLeaseRegistration first = coordinator.Register(1, CancellationToken.None);
            await using BatchLeaseRegistration second = coordinator.Register(2, CancellationToken.None);
            await using BatchLeaseRegistration third = coordinator.Register(3, CancellationToken.None);

            await coordinator.RenewNowAsync();

            long[] call = Assert.Single(_store.Calls);
            Assert.Equal(new long[] { 1, 2, 3 }, call.OrderBy(id => id).ToArray());
            Assert.Equal(1, coordinator.RenewalRounds);
            Assert.False(first.LeaseLost || second.LeaseLost || third.LeaseLost);
            Assert.False(first.Token.IsCancellationRequested);
        }

        [Fact]
        public async Task RenewNow_CancelsOnlyRegistrationsReportedAsLost()
        {
            _store.Responder = ids => FakeBatchLeaseStore.Result(ids, 2);
            await using BatchLeaseCoordinator coordinator = new BatchLeaseCoordinator(_store, "worker-1", IdleLease, IdleInterval);
            await using BatchLeaseRegistration first = coordinator.Register(1, CancellationToken.None);
            await using BatchLeaseRegistration second = coordinator.Register(2, CancellationToken.None);
            await using BatchLeaseRegistration third = coordinator.Register(3, CancellationToken.None);

            await coordinator.RenewNowAsync();

            Assert.True(second.LeaseLost);
            Assert.True(second.Token.IsCancellationRequested);
            Assert.False(first.LeaseLost);
            Assert.False(first.Token.IsCancellationRequested);
            Assert.False(third.Token.IsCancellationRequested);

            // A lost lease is no longer renewed.
            await coordinator.RenewNowAsync();
            Assert.Equal(new long[] { 1, 3 }, _store.Calls[1].OrderBy(id => id).ToArray());
        }

        [Fact]
        public async Task RenewNow_IdentifiersMissingFromTheResultAreNotCancelled()
        {
            _store.Responder = _ => Task.FromResult<IReadOnlyDictionary<long, bool>>(new Dictionary<long, bool>());
            await using BatchLeaseCoordinator coordinator = new BatchLeaseCoordinator(_store, "worker-1", IdleLease, IdleInterval);
            await using BatchLeaseRegistration registration = coordinator.Register(1, CancellationToken.None);

            await coordinator.RenewNowAsync();

            Assert.False(registration.LeaseLost);
        }

        [Fact]
        public async Task DisposedRegistration_IsNeverRenewedAgain()
        {
            await using BatchLeaseCoordinator coordinator = new BatchLeaseCoordinator(_store, "worker-1", IdleLease, IdleInterval);
            BatchLeaseRegistration first = coordinator.Register(1, CancellationToken.None);
            await using BatchLeaseRegistration second = coordinator.Register(2, CancellationToken.None);

            await first.DisposeAsync();
            await coordinator.RenewNowAsync();

            Assert.Equal(new long[] { 2 }, Assert.Single(_store.Calls));
            Assert.Equal(1, coordinator.ActiveCount);
            Assert.False(first.LeaseLost);
        }

        [Fact]
        public async Task NoRegistrations_DoesNotCallTheStore()
        {
            await using BatchLeaseCoordinator coordinator = new BatchLeaseCoordinator(_store, "worker-1", IdleLease, IdleInterval);

            await coordinator.RenewNowAsync();

            Assert.Empty(_store.Calls);
        }

        [Fact]
        public async Task RegistrationDispose_WaitsForTheRenewalInFlight()
        {
            TaskCompletionSource<IReadOnlyDictionary<long, bool>> gate =
                new TaskCompletionSource<IReadOnlyDictionary<long, bool>>(TaskCreationOptions.RunContinuationsAsynchronously);
            _store.Responder = _ => gate.Task;
            await using BatchLeaseCoordinator coordinator = new BatchLeaseCoordinator(_store, "worker-1", IdleLease, IdleInterval);
            BatchLeaseRegistration registration = coordinator.Register(1, CancellationToken.None);

            Task renewal = coordinator.RenewNowAsync();
            await TestData.WaitUntilAsync(() => _store.Calls.Count == 1, "renewal started");
            Task dispose = registration.DisposeAsync().AsTask();
            await Task.Delay(50);

            Assert.False(dispose.IsCompleted);
            gate.SetResult(new Dictionary<long, bool> { [1] = true });
            await renewal.WaitAsync(TestData.Timeout);
            await dispose.WaitAsync(TestData.Timeout);
        }

        [Fact]
        public async Task TransientFailure_KeepsRecentlyConfirmedLeases()
        {
            _store.Responder = _ => throw new TimeoutException("transport timeout");
            await using BatchLeaseCoordinator coordinator = new BatchLeaseCoordinator(_store, "worker-1", IdleLease, IdleInterval);
            await using BatchLeaseRegistration registration = coordinator.Register(1, CancellationToken.None);

            await coordinator.RenewNowAsync();

            Assert.False(registration.LeaseLost);
            Assert.IsType<TimeoutException>(coordinator.LastError);
            Assert.Equal(0, coordinator.RenewalRounds);
        }

        [Fact]
        public async Task PersistentFailure_MarksLeaseLostAfterTheLeaseDuration()
        {
            _store.Responder = _ => throw new TimeoutException("transport timeout");
            await using BatchLeaseCoordinator coordinator = new BatchLeaseCoordinator(
                _store, "worker-1", TimeSpan.FromMilliseconds(300), TimeSpan.FromMilliseconds(40));
            await using BatchLeaseRegistration registration = coordinator.Register(1, CancellationToken.None);

            await TestData.WaitUntilAsync(() => registration.LeaseLost, "lease lost after repeated failures");

            Assert.True(registration.Token.IsCancellationRequested);
            Assert.True(_store.Calls.Count >= 2);
        }

        [Fact]
        public async Task BackgroundLoop_RenewsPeriodically()
        {
            await using BatchLeaseCoordinator coordinator = new BatchLeaseCoordinator(
                _store, "worker-1", TimeSpan.FromSeconds(5), TimeSpan.FromMilliseconds(20));
            await using BatchLeaseRegistration registration = coordinator.Register(7, CancellationToken.None);

            await TestData.WaitUntilAsync(() => coordinator.RenewalRounds >= 2, "two renewal rounds");

            Assert.All(_store.Calls, call => Assert.Equal(new long[] { 7 }, call));
        }

        [Fact]
        public async Task Dispose_StopsTheLoop_WithoutCancellingRegistrations()
        {
            BatchLeaseCoordinator coordinator = new BatchLeaseCoordinator(
                _store, "worker-1", TimeSpan.FromSeconds(5), TimeSpan.FromMilliseconds(20));
            BatchLeaseRegistration registration = coordinator.Register(7, CancellationToken.None);
            await TestData.WaitUntilAsync(() => coordinator.RenewalRounds >= 1, "first renewal");

            await coordinator.DisposeAsync();
            int calls = _store.Calls.Count;
            await Task.Delay(100);

            Assert.Equal(calls, _store.Calls.Count);
            Assert.False(registration.Token.IsCancellationRequested);
            Assert.Throws<ObjectDisposedException>(() => coordinator.Register(8, CancellationToken.None));
            await registration.DisposeAsync();
            await coordinator.DisposeAsync();
        }

        [Fact]
        public async Task ParentCancellation_CancelsRegistrationToken_AndDuplicateRegistrationIsRejected()
        {
            using CancellationTokenSource parent = new CancellationTokenSource();
            await using BatchLeaseCoordinator coordinator = new BatchLeaseCoordinator(_store, "worker-1", IdleLease, IdleInterval);
            await using BatchLeaseRegistration registration = coordinator.Register(1, parent.Token);

            Assert.False(coordinator.TryRegister(1, CancellationToken.None, out BatchLeaseRegistration? duplicate));
            Assert.Null(duplicate);
            Assert.Throws<InvalidOperationException>(() => coordinator.Register(1, CancellationToken.None));

            parent.Cancel();
            Assert.True(registration.Token.IsCancellationRequested);
            Assert.False(registration.LeaseLost);
        }

        [Fact]
        public void Constructor_ValidatesArguments()
        {
            Assert.Throws<ArgumentNullException>(() => new BatchLeaseCoordinator(null!, "w", IdleLease, IdleInterval));
            Assert.Throws<ArgumentException>(() => new BatchLeaseCoordinator(_store, " ", IdleLease, IdleInterval));
            Assert.Throws<ArgumentOutOfRangeException>(() => new BatchLeaseCoordinator(_store, "w", IdleInterval, IdleLease));
        }

        [Fact]
        public async Task Engine_UsesCoalescedRenewal_WhenStoreSupportsBatches()
        {
            FakeTimeProvider clock = new FakeTimeProvider();
            BatchCapableStore store = new BatchCapableStore(new InMemoryOutboxStore(clock));
            OutboxHandlerRegistry registry = new OutboxHandlerRegistry();
            registry.Register("topic.alpha", new DelegateHandler(async (_, _) =>
            {
                await TestData.WaitUntilAsync(() => store.BatchExtendCalls >= 1, "batch renewal");
                return OutboxHandleResult.Ack();
            }));
            await store.EnqueueAsync(TestData.Message());
            await using OutboxRelayEngine engine = new OutboxRelayEngine(
                store,
                registry,
                TestData.Options(o =>
                {
                    o.LeaseDuration = TimeSpan.FromSeconds(5);
                    o.LeaseRenewalInterval = TimeSpan.FromMilliseconds(20);
                }),
                timeProvider: clock);

            await engine.RunOnceAsync();

            Assert.True(store.BatchExtendCalls >= 1);
            Assert.Equal(0, store.SingleExtendCalls);
            Assert.Equal(1, engine.GetHealthSnapshot().TotalSucceeded);
            Assert.Same(store, engine.Store);
            Assert.Same(clock, engine.TimeProvider);
        }

        [Fact]
        public async Task Engine_BatchLeaseLoss_CancelsHandlerAndAbandonsResult()
        {
            FakeTimeProvider clock = new FakeTimeProvider();
            InMemoryOutboxStore inner = new InMemoryOutboxStore(clock);
            BatchCapableStore store = new BatchCapableStore(inner)
            {
                BatchOverride = ids => FakeBatchLeaseStore.Result(ids, ids.ToArray()),
            };
            OutboxHandlerRegistry registry = new OutboxHandlerRegistry();
            registry.Register("topic.alpha", new DelegateHandler(async (_, token) =>
            {
                await Task.Delay(Timeout.Infinite, token);
                return OutboxHandleResult.Ack();
            }));
            long id = await store.EnqueueAsync(TestData.Message());
            await using OutboxRelayEngine engine = new OutboxRelayEngine(
                store,
                registry,
                TestData.Options(o =>
                {
                    o.LeaseDuration = TimeSpan.FromSeconds(5);
                    o.LeaseRenewalInterval = TimeSpan.FromMilliseconds(20);
                }),
                timeProvider: clock);

            await engine.RunOnceAsync().WaitAsync(TestData.Timeout);

            Assert.Equal(1, engine.GetHealthSnapshot().TotalLeasesLost);
            Assert.Equal(OutboxMessageStatus.Processing, inner.Find(id)!.Status);
        }

        [Fact]
        public async Task Engine_FallsBackToPerMessageRenewal_WhenBatchRenewalIsDisabled()
        {
            FakeTimeProvider clock = new FakeTimeProvider();
            BatchCapableStore store = new BatchCapableStore(new InMemoryOutboxStore(clock));
            OutboxHandlerRegistry registry = new OutboxHandlerRegistry();
            registry.Register("topic.alpha", new DelegateHandler(async (_, _) =>
            {
                await TestData.WaitUntilAsync(() => store.SingleExtendCalls >= 1, "per-message renewal");
                return OutboxHandleResult.Ack();
            }));
            await store.EnqueueAsync(TestData.Message());
            await using OutboxRelayEngine engine = new OutboxRelayEngine(
                store,
                registry,
                TestData.Options(o =>
                {
                    o.LeaseDuration = TimeSpan.FromSeconds(5);
                    o.LeaseRenewalInterval = TimeSpan.FromMilliseconds(20);
                    o.UseBatchLeaseRenewal = false;
                }),
                timeProvider: clock);

            await engine.RunOnceAsync();

            Assert.Equal(0, store.BatchExtendCalls);
            Assert.Equal(1, engine.GetHealthSnapshot().TotalSucceeded);
        }

        [Fact]
        public async Task Engine_StopAsync_StopsCoordinatorCleanly()
        {
            FakeTimeProvider clock = new FakeTimeProvider();
            InMemoryOutboxStore inner = new InMemoryOutboxStore(clock);
            BatchCapableStore store = new BatchCapableStore(inner);
            OutboxHandlerRegistry registry = new OutboxHandlerRegistry();
            registry.Register("topic.alpha", DelegateHandler.Ack());
            OutboxRelayEngine engine = new OutboxRelayEngine(
                store,
                registry,
                TestData.Options(o =>
                {
                    o.LeaseDuration = TimeSpan.FromSeconds(5);
                    o.LeaseRenewalInterval = TimeSpan.FromMilliseconds(20);
                }),
                timeProvider: clock);

            await engine.StartAsync();
            await store.EnqueueAsync(TestData.Message());
            await TestData.WaitUntilAsync(() => inner.CountByStatus(OutboxMessageStatus.Succeeded) == 1, "message relayed");
            await engine.StopAsync().WaitAsync(TestData.Timeout);
            int calls = store.BatchExtendCalls;
            await Task.Delay(100);

            Assert.Equal(calls, store.BatchExtendCalls);
            await engine.DisposeAsync();
        }
    }
}
