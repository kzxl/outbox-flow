using System;
using System.Threading;
using System.Threading.Tasks;
using OutboxFlow.Abstractions;
using OutboxFlow.Core;
using OutboxFlow.UnitTests.Infrastructure;

namespace OutboxFlow.UnitTests
{
    public sealed class LeaseRenewerTests
    {
        private static readonly TimeSpan Lease = TimeSpan.FromSeconds(30);
        private static readonly TimeSpan FastRenewal = TimeSpan.FromMilliseconds(10);

        private readonly FakeTimeProvider _clock = new FakeTimeProvider();
        private readonly InMemoryOutboxStore _inner;
        private readonly ObservableOutboxStore _store;

        public LeaseRenewerTests()
        {
            _inner = new InMemoryOutboxStore(_clock);
            _store = new ObservableOutboxStore(_inner);
        }

        [Fact]
        public async Task Renewer_ExtendsLeaseRepeatedly_WhileWorkRuns()
        {
            long id = await EnqueueAndClaimAsync();
            _clock.Advance(TimeSpan.FromSeconds(20));

            await using LeaseRenewer renewer = new LeaseRenewer(_store, id, "worker-1", Lease, FastRenewal, CancellationToken.None);
            await TestData.WaitUntilAsync(() => renewer.RenewalCount >= 3, "three renewals");

            Assert.False(renewer.LeaseLost);
            Assert.False(renewer.Token.IsCancellationRequested);
            Assert.Equal(_clock.UtcNow + Lease, _inner.Find(id)!.LockedUntilUtc);
        }

        [Fact]
        public async Task Renewer_CancelsToken_WhenLeaseOwnershipIsLost()
        {
            long id = await EnqueueAndClaimAsync();
            _store.ExtendLeaseOverride = _ => Task.FromResult(false);

            await using LeaseRenewer renewer = new LeaseRenewer(_store, id, "worker-1", Lease, FastRenewal, CancellationToken.None);
            await WhenCancelledAsync(renewer.Token);

            Assert.True(renewer.LeaseLost);
            Assert.Equal(0, renewer.RenewalCount);
        }

        [Fact]
        public async Task Renewer_ParentCancellation_CancelsTokenWithoutLeaseLoss()
        {
            long id = await EnqueueAndClaimAsync();
            using CancellationTokenSource parent = new CancellationTokenSource();

            await using LeaseRenewer renewer = new LeaseRenewer(_store, id, "worker-1", Lease, TimeSpan.FromSeconds(10), parent.Token);
            parent.Cancel();

            Assert.True(renewer.Token.IsCancellationRequested);
            Assert.False(renewer.LeaseLost);
        }

        [Fact]
        public async Task Renewer_Dispose_StopsWithoutCancellingToken()
        {
            long id = await EnqueueAndClaimAsync();
            LeaseRenewer renewer = new LeaseRenewer(_store, id, "worker-1", Lease, TimeSpan.FromSeconds(10), CancellationToken.None);
            CancellationToken token = renewer.Token;

            await renewer.DisposeAsync();

            Assert.False(token.IsCancellationRequested);
            Assert.False(renewer.LeaseLost);
            Assert.Equal(0, _store.ExtendCalls);
        }

        [Fact]
        public void Renewer_RejectsRenewalIntervalNotShorterThanLease()
        {
            Assert.Throws<ArgumentOutOfRangeException>(() =>
                new LeaseRenewer(_store, 1, "worker-1", Lease, Lease, CancellationToken.None));
        }

        [Fact]
        public async Task Relay_SlowHandler_IsCancelledWhenLeaseIsLost()
        {
            long id = await EnqueueOnlyAsync();
            _store.ExtendLeaseOverride = _ => Task.FromResult(false);
            bool observedCancellation = false;
            OutboxHandlerRegistry registry = new OutboxHandlerRegistry().Register("topic.alpha", new DelegateHandler(async (_, ct) =>
            {
                try
                {
                    await Task.Delay(Timeout.Infinite, ct);
                }
                catch (OperationCanceledException)
                {
                    observedCancellation = true;
                    throw;
                }

                return OutboxHandleResult.Ack();
            }));

            await using OutboxRelayEngine engine = new OutboxRelayEngine(
                _store,
                registry,
                TestData.Options(o => o.LeaseRenewalInterval = FastRenewal),
                timeProvider: _clock);

            Assert.Equal(1, await engine.RunOnceAsync().WaitAsync(TestData.Timeout));

            Assert.True(observedCancellation);
            OutboxHealthSnapshot snapshot = engine.GetHealthSnapshot();
            Assert.Equal(1, snapshot.TotalLeasesLost);
            Assert.Equal(0, snapshot.TotalSucceeded);
            Assert.Equal(OutboxMessageStatus.Processing, _inner.Find(id)!.Status);
        }

        [Fact]
        public async Task Relay_SlowHandler_KeepsLeaseThroughRenewals_AndSucceeds()
        {
            long id = await EnqueueOnlyAsync();
            OutboxHandlerRegistry registry = new OutboxHandlerRegistry().Register("topic.alpha", new DelegateHandler(async (_, ct) =>
            {
                await TestData.WaitUntilAsync(() => _store.ExtendCalls >= 2, "two renewals");
                return OutboxHandleResult.Ack();
            }));

            await using OutboxRelayEngine engine = new OutboxRelayEngine(
                _store,
                registry,
                TestData.Options(o => o.LeaseRenewalInterval = FastRenewal),
                timeProvider: _clock);

            Assert.Equal(1, await engine.RunOnceAsync().WaitAsync(TestData.Timeout));

            Assert.Equal(OutboxMessageStatus.Succeeded, _inner.Find(id)!.Status);
            Assert.Equal(0, engine.GetHealthSnapshot().TotalLeasesLost);
        }

        private static Task WhenCancelledAsync(CancellationToken token)
        {
            TaskCompletionSource tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            token.Register(() => tcs.TrySetResult());
            return tcs.Task.WaitAsync(TestData.Timeout);
        }

        private async Task<long> EnqueueOnlyAsync() => await _store.EnqueueAsync(TestData.Message());

        private async Task<long> EnqueueAndClaimAsync()
        {
            long id = await EnqueueOnlyAsync();
            Assert.Single(await _store.ClaimBatchAsync("worker-1", 10, Lease));
            return id;
        }
    }
}
