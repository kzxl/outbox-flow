using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using OutboxFlow.Abstractions;
using OutboxFlow.Core;
using OutboxFlow.UnitTests.Infrastructure;

namespace OutboxFlow.UnitTests
{
    public sealed class DeadLetterOperatorTests
    {
        private static readonly TimeSpan Lease = TimeSpan.FromSeconds(30);

        private readonly FakeTimeProvider _clock = new FakeTimeProvider();
        private readonly InMemoryOutboxStore _store;

        public DeadLetterOperatorTests()
        {
            _store = new InMemoryOutboxStore(_clock);
        }

        [Fact]
        public async Task List_ReturnsMostRecentFirst_WithTopicFilterAndPaging()
        {
            await DeadLetterAsync("topic.alpha", "first");
            _clock.Advance(TimeSpan.FromSeconds(1));
            await DeadLetterAsync("topic.beta", "second");
            _clock.Advance(TimeSpan.FromSeconds(1));
            await DeadLetterAsync("topic.alpha", "third");

            IReadOnlyList<DeadLetterEntry> all = await _store.ListAsync();
            Assert.Equal(new[] { "third", "second", "first" }, all.Select(e => e.Reason).ToArray());

            IReadOnlyList<DeadLetterEntry> alpha = await _store.ListAsync("TOPIC.ALPHA");
            Assert.Equal(new[] { "third", "first" }, alpha.Select(e => e.Reason).ToArray());

            IReadOnlyList<DeadLetterEntry> page = await _store.ListAsync(skip: 1, take: 1);
            Assert.Equal("second", Assert.Single(page).Reason);
        }

        [Fact]
        public async Task Replay_RequeuesMessageWithResetAttempts_AndOnlyOnce()
        {
            long messageId = await DeadLetterAsync("topic.alpha", "poison");
            DeadLetterEntry entry = Assert.Single(await _store.ListAsync());
            Assert.Equal(messageId, entry.OutboxMessageId);

            Assert.True(await _store.ReplayAsync(entry.Id));
            Assert.False(await _store.ReplayAsync(entry.Id));

            OutboxMessage message = _store.Find(messageId)!;
            Assert.Equal(OutboxMessageStatus.Pending, message.Status);
            Assert.Equal(0, message.AttemptCount);
            Assert.Null(message.LastError);
            Assert.NotNull(Assert.Single(await _store.ListAsync()).ReplayedUtc);
            Assert.Single(await _store.ClaimBatchAsync("worker-1", 10, Lease));
        }

        [Fact]
        public async Task Replay_UnknownEntry_ReturnsFalse()
        {
            Assert.False(await _store.ReplayAsync(12345));
        }

        [Fact]
        public async Task ReplayAll_ReplaysOnlyMatchingTopic()
        {
            await DeadLetterAsync("topic.alpha", "a1");
            await DeadLetterAsync("topic.alpha", "a2");
            await DeadLetterAsync("topic.beta", "b1");

            Assert.Equal(2, await _store.ReplayAllAsync("topic.alpha"));
            Assert.Equal(1, await _store.ReplayAllAsync());
            Assert.Equal(0, await _store.ReplayAllAsync());
            Assert.Equal(3, _store.CountByStatus(OutboxMessageStatus.Pending));
        }

        [Fact]
        public async Task Purge_WithCutoff_RemovesOnlyOlderEntries()
        {
            await DeadLetterAsync("topic.alpha", "old");
            _clock.Advance(TimeSpan.FromHours(1));
            DateTime cutoff = _clock.UtcNow;
            await DeadLetterAsync("topic.alpha", "new");

            Assert.Equal(1, await _store.PurgeAsync(cutoff));
            Assert.Equal("new", Assert.Single(await _store.ListAsync()).Reason);
            Assert.Equal(1, _store.Count);
        }

        [Fact]
        public async Task Purge_WithoutCutoff_RemovesAll_ButKeepsReplayedMessages()
        {
            await DeadLetterAsync("topic.alpha", "one");
            await DeadLetterAsync("topic.alpha", "two");
            DeadLetterEntry replayed = (await _store.ListAsync()).First();
            await _store.ReplayAsync(replayed.Id);

            Assert.Equal(2, await _store.PurgeAsync());
            Assert.Empty(await _store.ListAsync());
            Assert.Equal(1, _store.Count);
            Assert.Equal(1, _store.CountByStatus(OutboxMessageStatus.Pending));
        }

        private async Task<long> DeadLetterAsync(string topic, string reason)
        {
            long id = await _store.EnqueueAsync(TestData.Message(topic));
            IReadOnlyList<OutboxMessage> batch = await _store.ClaimBatchAsync("worker-1", 1, Lease);
            Assert.Equal(id, Assert.Single(batch).Id);
            Assert.True(await _store.MoveToDeadLetterAsync(id, "worker-1", reason));
            return id;
        }
    }
}
