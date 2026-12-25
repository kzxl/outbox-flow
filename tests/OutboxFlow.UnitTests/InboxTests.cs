using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using OutboxFlow.Abstractions;
using OutboxFlow.Core;
using OutboxFlow.UnitTests.Infrastructure;

namespace OutboxFlow.UnitTests
{
    public sealed class InboxTests
    {
        [Fact]
        public async Task InMemoryInbox_AcquireIsUniquePerConsumer_AndReentrantPerMessage()
        {
            InMemoryInboxStore store = new InMemoryInboxStore(new FakeTimeProvider());
            Guid owner = Guid.NewGuid();

            Assert.True(await store.TryAcquireAsync("consumer-a", "key-1", owner));
            Assert.True(await store.TryAcquireAsync("consumer-a", "key-1", owner));
            Assert.False(await store.TryAcquireAsync("consumer-a", "key-1", Guid.NewGuid()));
            Assert.True(await store.TryAcquireAsync("consumer-b", "key-1", Guid.NewGuid()));
            Assert.Equal(2, store.Count);
        }

        [Fact]
        public async Task InMemoryInbox_ConcurrentAcquirers_ExactlyOneWins()
        {
            InMemoryInboxStore store = new InMemoryInboxStore(new FakeTimeProvider());
            TaskCompletionSource start = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            Task<bool>[] attempts = Enumerable.Range(0, 32)
                .Select(_ => Task.Run(async () =>
                {
                    await start.Task;
                    return await store.TryAcquireAsync("consumer-a", "shared-key", Guid.NewGuid());
                }))
                .ToArray();

            start.SetResult();
            bool[] results = await Task.WhenAll(attempts).WaitAsync(TestData.Timeout);

            Assert.Equal(1, results.Count(r => r));
        }

        [Fact]
        public async Task InMemoryInbox_Prune_RemovesOnlyOlderRecords()
        {
            FakeTimeProvider clock = new FakeTimeProvider();
            InMemoryInboxStore store = new InMemoryInboxStore(clock);
            await store.TryAcquireAsync("consumer-a", "old", Guid.NewGuid());
            clock.Advance(TimeSpan.FromDays(2));
            DateTime cutoff = clock.UtcNow;
            await store.TryAcquireAsync("consumer-a", "new", Guid.NewGuid());

            Assert.Equal(1, await store.PruneAsync(cutoff));
            Assert.Equal(1, store.Count);

            // A pruned key can be acquired again by a different message.
            Assert.True(await store.TryAcquireAsync("consumer-a", "old", Guid.NewGuid()));
        }

        [Fact]
        public async Task Deduplicator_SkipsDuplicate_WithoutInvokingNext()
        {
            InboxDeduplicator deduplicator = new InboxDeduplicator(new InMemoryInboxStore(new FakeTimeProvider()), "consumer-a");
            int nextCalls = 0;
            OutboxHandlerDelegate next = (_, _) =>
            {
                Interlocked.Increment(ref nextCalls);
                return Task.FromResult(OutboxHandleResult.Retry());
            };

            OutboxMessage first = new OutboxMessage { MessageId = Guid.NewGuid(), Topic = "topic.alpha", IdempotencyKey = "key-1" };
            OutboxMessage duplicate = new OutboxMessage { MessageId = Guid.NewGuid(), Topic = "topic.alpha", IdempotencyKey = "key-1" };

            Assert.Equal(OutboxHandleOutcome.Retry, (await deduplicator.InvokeAsync(first, next, CancellationToken.None)).Outcome);
            Assert.Equal(OutboxHandleOutcome.Ack, (await deduplicator.InvokeAsync(duplicate, next, CancellationToken.None)).Outcome);

            // A retry of the owning message is not a duplicate.
            Assert.Equal(OutboxHandleOutcome.Retry, (await deduplicator.InvokeAsync(first, next, CancellationToken.None)).Outcome);
            Assert.Equal(2, nextCalls);
            Assert.Equal(1, deduplicator.DuplicatesSkipped);
        }

        [Fact]
        public async Task Deduplicator_PassesThroughMessagesWithoutKey()
        {
            InboxDeduplicator deduplicator = new InboxDeduplicator(new InMemoryInboxStore(new FakeTimeProvider()));
            int nextCalls = 0;
            OutboxHandlerDelegate next = (_, _) =>
            {
                nextCalls++;
                return Task.FromResult(OutboxHandleResult.Ack());
            };

            OutboxMessage message = new OutboxMessage { MessageId = Guid.NewGuid(), Topic = "topic.alpha" };
            await deduplicator.InvokeAsync(message, next, CancellationToken.None);
            await deduplicator.InvokeAsync(message, next, CancellationToken.None);

            Assert.Equal(2, nextCalls);
            Assert.Equal(0, deduplicator.DuplicatesSkipped);
        }

        [Fact]
        public async Task Relay_WithInboxDeduplication_InvokesHandlerOncePerIdempotencyKey()
        {
            FakeTimeProvider clock = new FakeTimeProvider();
            InMemoryOutboxStore store = new InMemoryOutboxStore(clock);
            DelegateHandler handler = DelegateHandler.Ack();
            OutboxHandlerRegistry registry = new OutboxHandlerRegistry().Register("topic.alpha", handler);
            await store.EnqueueAsync(TestData.Message(idempotencyKey: "same-key"));
            await store.EnqueueAsync(TestData.Message(idempotencyKey: "same-key"));
            await store.EnqueueAsync(TestData.Message(idempotencyKey: "other-key"));

            await using OutboxRelayEngine engine = new OutboxRelayEngine(
                store,
                registry,
                TestData.Options(o => o.EnableInboxDeduplication = true),
                inboxStore: new InMemoryInboxStore(clock),
                timeProvider: clock);

            Assert.Equal(3, await engine.RunOnceAsync());

            Assert.Equal(2, handler.Calls);
            Assert.Equal(3, store.CountByStatus(OutboxMessageStatus.Succeeded));
        }

        [Fact]
        public void Relay_WithInboxDeduplication_RequiresInboxStore()
        {
            Assert.Throws<ArgumentException>(() => new OutboxRelayEngine(
                new InMemoryOutboxStore(),
                new OutboxHandlerRegistry(),
                TestData.Options(o => o.EnableInboxDeduplication = true)));
        }
    }
}
