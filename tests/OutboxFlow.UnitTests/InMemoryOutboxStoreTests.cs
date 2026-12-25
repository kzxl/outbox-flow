using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using OutboxFlow.Abstractions;
using OutboxFlow.Core;
using OutboxFlow.UnitTests.Infrastructure;

namespace OutboxFlow.UnitTests
{
    public sealed class InMemoryOutboxStoreTests
    {
        private static readonly TimeSpan Lease = TimeSpan.FromSeconds(30);

        [Fact]
        public async Task ClaimBatch_EightConcurrentWorkers_ClaimEveryMessageExactlyOnce()
        {
            FakeTimeProvider clock = new FakeTimeProvider();
            InMemoryOutboxStore store = new InMemoryOutboxStore(clock);
            await store.EnqueueBatchAsync(Enumerable.Range(0, 100).Select(_ => TestData.Message()).ToList());

            ConcurrentBag<long> claimed = new ConcurrentBag<long>();
            TaskCompletionSource start = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            Task[] workers = Enumerable.Range(0, 8).Select(w => Task.Run(async () =>
            {
                await start.Task;
                while (true)
                {
                    IReadOnlyList<OutboxMessage> batch = await store.ClaimBatchAsync("worker-" + w, 7, Lease);
                    if (batch.Count == 0)
                    {
                        return;
                    }

                    foreach (OutboxMessage message in batch)
                    {
                        claimed.Add(message.Id);
                    }
                }
            })).ToArray();

            start.SetResult();
            await Task.WhenAll(workers).WaitAsync(TestData.Timeout);

            Assert.Equal(100, claimed.Count);
            Assert.Equal(100, claimed.Distinct().Count());
            Assert.Equal(100, store.CountByStatus(OutboxMessageStatus.Processing));
        }

        [Fact]
        public async Task ClaimBatch_OrdersByNextAttemptThenId_AndSetsLease()
        {
            FakeTimeProvider clock = new FakeTimeProvider();
            InMemoryOutboxStore store = new InMemoryOutboxStore(clock);
            long first = await store.EnqueueAsync(TestData.Message());
            clock.Advance(TimeSpan.FromSeconds(1));
            long second = await store.EnqueueAsync(TestData.Message());
            clock.Advance(TimeSpan.FromSeconds(1));

            IReadOnlyList<OutboxMessage> batch = await store.ClaimBatchAsync("worker-1", 10, Lease);

            Assert.Equal(new[] { first, second }, batch.Select(m => m.Id).ToArray());
            Assert.All(batch, m =>
            {
                Assert.Equal(OutboxMessageStatus.Processing, m.Status);
                Assert.Equal("worker-1", m.LockedBy);
                Assert.Equal(clock.UtcNow + Lease, m.LockedUntilUtc);
                Assert.Equal(1, m.AttemptCount);
            });
        }

        [Fact]
        public async Task ScheduledMessage_IsNotClaimedBeforeScheduledUtc()
        {
            FakeTimeProvider clock = new FakeTimeProvider();
            InMemoryOutboxStore store = new InMemoryOutboxStore(clock);
            OutboxMessage message = TestData.Message();
            message.ScheduledUtc = clock.UtcNow.AddMinutes(5);
            await store.EnqueueAsync(message);

            Assert.Empty(await store.ClaimBatchAsync("worker-1", 10, Lease));

            clock.Advance(TimeSpan.FromMinutes(4).Add(TimeSpan.FromSeconds(59)));
            Assert.Empty(await store.ClaimBatchAsync("worker-1", 10, Lease));

            clock.Advance(TimeSpan.FromSeconds(1));
            IReadOnlyList<OutboxMessage> batch = await store.ClaimBatchAsync("worker-1", 10, Lease);
            Assert.Single(batch);
            Assert.Equal(message.Id, batch[0].Id);
        }

        [Fact]
        public async Task ExpiredLease_RejectsOwnerTransitions_AndReclaimMakesMessageClaimableAgain()
        {
            FakeTimeProvider clock = new FakeTimeProvider();
            InMemoryOutboxStore store = new InMemoryOutboxStore(clock);
            long id = await store.EnqueueAsync(TestData.Message());
            await store.ClaimBatchAsync("crashed-worker", 10, Lease);

            // The worker crashes; its lease expires.
            clock.Advance(Lease + TimeSpan.FromSeconds(1));
            Assert.False(await store.MarkSucceededAsync(id, "crashed-worker"));
            Assert.False(await store.ExtendLeaseAsync(id, "crashed-worker", Lease));

            Assert.Equal(1, await store.ReclaimExpiredLeasesAsync());
            OutboxMessage? reclaimed = store.Find(id);
            Assert.NotNull(reclaimed);
            Assert.Equal(OutboxMessageStatus.RetryScheduled, reclaimed!.Status);
            Assert.Null(reclaimed.LockedBy);
            Assert.Contains("crashed-worker", reclaimed.LastError, StringComparison.Ordinal);

            IReadOnlyList<OutboxMessage> batch = await store.ClaimBatchAsync("worker-2", 10, Lease);
            Assert.Single(batch);
            Assert.Equal(2, batch[0].AttemptCount);
            Assert.True(await store.MarkSucceededAsync(id, "worker-2"));
        }

        [Fact]
        public async Task ReclaimExpiredLeases_DoesNotTouchActiveLeases()
        {
            FakeTimeProvider clock = new FakeTimeProvider();
            InMemoryOutboxStore store = new InMemoryOutboxStore(clock);
            await store.EnqueueAsync(TestData.Message());
            await store.ClaimBatchAsync("worker-1", 10, Lease);

            clock.Advance(Lease - TimeSpan.FromSeconds(1));

            Assert.Equal(0, await store.ReclaimExpiredLeasesAsync());
            Assert.Equal(1, store.CountByStatus(OutboxMessageStatus.Processing));
        }

        [Fact]
        public async Task OwnerTransitions_RejectForeignWorker()
        {
            FakeTimeProvider clock = new FakeTimeProvider();
            InMemoryOutboxStore store = new InMemoryOutboxStore(clock);
            long id = await store.EnqueueAsync(TestData.Message());
            await store.ClaimBatchAsync("worker-1", 10, Lease);

            Assert.False(await store.MarkSucceededAsync(id, "intruder"));
            Assert.False(await store.MarkFailedAsync(id, "intruder", TimeSpan.Zero, "boom"));
            Assert.False(await store.MoveToDeadLetterAsync(id, "intruder", "reason"));
            Assert.False(await store.ExtendLeaseAsync(id, "intruder", Lease));
            Assert.True(await store.ExtendLeaseAsync(id, "worker-1", TimeSpan.FromMinutes(2)));
            Assert.Equal(clock.UtcNow + TimeSpan.FromMinutes(2), store.Find(id)!.LockedUntilUtc);
        }

        [Fact]
        public async Task MarkFailed_SchedulesNextAttempt_NotClaimableUntilDue()
        {
            FakeTimeProvider clock = new FakeTimeProvider();
            InMemoryOutboxStore store = new InMemoryOutboxStore(clock);
            long id = await store.EnqueueAsync(TestData.Message());
            await store.ClaimBatchAsync("worker-1", 10, Lease);

            Assert.True(await store.MarkFailedAsync(id, "worker-1", TimeSpan.FromSeconds(10), "transient"));
            Assert.Empty(await store.ClaimBatchAsync("worker-1", 10, Lease));

            clock.Advance(TimeSpan.FromSeconds(10));
            Assert.Single(await store.ClaimBatchAsync("worker-1", 10, Lease));
        }

        [Fact]
        public async Task EnqueueBatch_WithInvalidMessage_PersistsNothing()
        {
            InMemoryOutboxStore store = new InMemoryOutboxStore(new FakeTimeProvider());
            List<OutboxMessage> batch = new List<OutboxMessage> { TestData.Message(), TestData.Message(topic: " ") };

            await Assert.ThrowsAsync<ArgumentException>(() => store.EnqueueBatchAsync(batch));
            Assert.Equal(0, store.Count);
        }
    }
}
