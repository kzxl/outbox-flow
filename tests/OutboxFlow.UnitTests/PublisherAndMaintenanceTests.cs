using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using System.Threading;
using System.Threading.Tasks;
using OutboxFlow.Abstractions;
using OutboxFlow.Core;
using OutboxFlow.UnitTests.Infrastructure;

namespace OutboxFlow.UnitTests
{
    public sealed class PublisherAndMaintenanceTests
    {
        private const string RemoteTraceParent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

        private static readonly ActivitySource TestSource = new ActivitySource("OutboxFlow.UnitTests.Publisher");

        private readonly FakeTimeProvider _clock = new FakeTimeProvider();

        [Fact]
        public async Task InMemory_PruneSucceeded_RemovesOnlyOldSucceededMessagesInChunks()
        {
            InMemoryOutboxStore store = new InMemoryOutboxStore(_clock);
            for (int i = 0; i < 5; i++)
            {
                await store.EnqueueAsync(TestData.Message());
            }

            IReadOnlyList<OutboxMessage> claimed = await store.ClaimBatchAsync("worker-1", 4, TimeSpan.FromMinutes(1));
            foreach (OutboxMessage message in claimed.Take(3))
            {
                Assert.True(await store.MarkSucceededAsync(message.Id, "worker-1"));
            }

            Assert.True(await store.MoveToDeadLetterAsync(claimed[3].Id, "worker-1", "poison"));
            _clock.Advance(TimeSpan.FromDays(8));

            Assert.Equal(3, await store.PruneSucceededAsync(_clock.UtcNow.AddDays(-7), batchSize: 2));

            Assert.Equal(2, store.Count);
            Assert.Equal(1, store.CountByStatus(OutboxMessageStatus.Pending));
            Assert.Equal(1, store.CountByStatus(OutboxMessageStatus.DeadLettered));
            Assert.Equal(0, await store.PruneSucceededAsync(_clock.UtcNow, batchSize: 10));
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => store.PruneSucceededAsync(_clock.UtcNow, 0));
        }

        [Fact]
        public async Task InMemory_PruneSucceeded_KeepsRecentSucceededMessages()
        {
            InMemoryOutboxStore store = new InMemoryOutboxStore(_clock);
            long id = await store.EnqueueAsync(TestData.Message());
            await store.ClaimBatchAsync("worker-1", 1, TimeSpan.FromMinutes(1));
            await store.MarkSucceededAsync(id, "worker-1");

            Assert.Equal(0, await store.PruneSucceededAsync(_clock.UtcNow.AddDays(-7), 100));
            Assert.Equal(1, store.Count);
        }

        [Fact]
        public async Task InMemory_ExtendLeaseBatch_ReportsOwnershipPerIdentifier()
        {
            InMemoryOutboxStore store = new InMemoryOutboxStore(_clock);
            long owned = await store.EnqueueAsync(TestData.Message());
            long other = await store.EnqueueAsync(TestData.Message());
            await store.ClaimBatchAsync("worker-1", 1, TimeSpan.FromSeconds(30));
            await store.ClaimBatchAsync("worker-2", 1, TimeSpan.FromSeconds(30));

            IReadOnlyDictionary<long, bool> result = await store.ExtendLeaseBatchAsync(
                new[] { owned, other, owned, 999L }, "worker-1", TimeSpan.FromMinutes(2));

            Assert.Equal(3, result.Count);
            Assert.True(result[owned]);
            Assert.False(result[other]);
            Assert.False(result[999L]);
            Assert.Equal(_clock.UtcNow.AddMinutes(2), store.Find(owned)!.LockedUntilUtc);
            Assert.Equal(_clock.UtcNow.AddSeconds(30), store.Find(other)!.LockedUntilUtc);
        }

        [Fact]
        public async Task InMemory_QueueMetrics_CountsStatesAndOldestEligibility()
        {
            InMemoryOutboxStore store = new InMemoryOutboxStore(_clock);
            Assert.Null((await store.GetQueueMetricsAsync()).OldestPendingUtc);

            DateTime first = _clock.UtcNow;
            long a = await store.EnqueueAsync(TestData.Message());
            _clock.Advance(TimeSpan.FromMinutes(1));
            await store.EnqueueAsync(TestData.Message());
            long c = await store.EnqueueAsync(TestData.Message());
            await store.ClaimBatchAsync("worker-1", 1, TimeSpan.FromMinutes(5));
            await store.MarkFailedAsync(a, "worker-1", TimeSpan.FromMinutes(10), "boom");
            OutboxMessage claimedC = (await store.ClaimBatchAsync("worker-1", 2, TimeSpan.FromMinutes(5))).Single(m => m.Id == c);
            await store.MoveToDeadLetterAsync(claimedC.Id, "worker-1", "poison");

            OutboxQueueMetrics metrics = await store.GetQueueMetricsAsync();

            Assert.Equal(0, metrics.PendingCount);
            Assert.Equal(1, metrics.RetryScheduledCount);
            Assert.Equal(1, metrics.DeadLetterCount);
            Assert.Equal(_clock.UtcNow.AddMinutes(10), metrics.OldestPendingUtc);
            Assert.NotEqual(first, metrics.OldestPendingUtc);
        }

        [Fact]
        public async Task Publisher_SerializesPayload_AppliesEnvelope_AndNotifiesWithoutTransaction()
        {
            InMemoryOutboxStore store = new InMemoryOutboxStore(_clock);
            CountingSignal signal = new CountingSignal();
            OutboxPublisher publisher = new OutboxPublisher(store, signal);
            Guid messageId = Guid.NewGuid();

            long id = await publisher.PublishAsync(
                "topic.alpha",
                new SamplePayload { Name = "widget", Count = 3 },
                options: new OutboxPublishOptions
                {
                    MessageId = messageId,
                    TenantId = "tenant-a",
                    IdempotencyKey = "key-1",
                    CorrelationId = "corr-1",
                    MaxAttempts = 4,
                    Headers = new Dictionary<string, string> { ["source"] = "unit-test" },
                });

            OutboxMessage stored = store.Find(id)!;
            Assert.Equal("{\"name\":\"widget\",\"count\":3}", stored.PayloadJson);
            Assert.Equal(messageId, stored.MessageId);
            Assert.Equal("tenant-a", stored.TenantId);
            Assert.Equal("key-1", stored.IdempotencyKey);
            Assert.Equal("corr-1", stored.CorrelationId);
            Assert.Equal(4, stored.MaxAttempts);
            Assert.Equal("unit-test", ReadHeader(stored.HeadersJson, "source"));
            Assert.Equal(1, signal.Count);
        }

        [Theory]
        [InlineData(OutboxNotifyMode.Auto, 0)]
        [InlineData(OutboxNotifyMode.Immediate, 1)]
        [InlineData(OutboxNotifyMode.None, 0)]
        public async Task Publisher_WithExplicitTransaction_NotifiesOnlyWhenOptedIn(OutboxNotifyMode mode, int expected)
        {
            CountingSignal signal = new CountingSignal();
            OutboxPublisher publisher = new OutboxPublisher(new InMemoryOutboxStore(_clock), signal);
            using FakeDbConnection connection = new FakeDbConnection();
            connection.Open();
            using System.Data.Common.DbTransaction transaction = connection.BeginTransaction();

            await publisher.PublishAsync("topic.alpha", 42, connection, transaction, new OutboxPublishOptions { NotifyMode = mode });

            Assert.Equal(expected, signal.Count);
        }

        [Fact]
        public async Task Publisher_NotifyModeNone_SuppressesNotificationWithoutTransaction()
        {
            CountingSignal signal = new CountingSignal();
            OutboxPublisher publisher = new OutboxPublisher(new InMemoryOutboxStore(_clock), signal);

            await publisher.PublishAsync("topic.alpha", 1, options: new OutboxPublishOptions { NotifyMode = OutboxNotifyMode.None });
            await publisher.PublishAsync(TestData.Message());

            Assert.Equal(1, signal.Count);
        }

        [Fact]
        public async Task Publisher_JsonTypeInfoOverload_UsesTheSuppliedMetadata()
        {
            InMemoryOutboxStore store = new InMemoryOutboxStore(_clock);
            OutboxPublisher publisher = new OutboxPublisher(store);
            JsonSerializerOptions options = new JsonSerializerOptions
            {
                TypeInfoResolver = new DefaultJsonTypeInfoResolver(),
            };
            JsonTypeInfo<SamplePayload> typeInfo = (JsonTypeInfo<SamplePayload>)options.GetTypeInfo(typeof(SamplePayload));

            long id = await publisher.PublishAsync("topic.alpha", new SamplePayload { Name = "aot", Count = 1 }, typeInfo);

            Assert.Equal("{\"Name\":\"aot\",\"Count\":1}", store.Find(id)!.PayloadJson);
        }

        [Fact]
        public async Task Publisher_InjectsW3CTraceContext_WithoutOverwritingExistingHeaders()
        {
            using ActivityListener listener = ListenTo(TestSource.Name);
            InMemoryOutboxStore store = new InMemoryOutboxStore(_clock);
            OutboxPublisher publisher = new OutboxPublisher(store);

            using Activity activity = TestSource.StartActivity("publish")!;
            activity.TraceStateString = "vendor=value";
            long withTrace = await publisher.PublishAsync("topic.alpha", 1);
            OutboxMessage prepared = TestData.Message();
            prepared.HeadersJson = "{\"traceparent\":\"" + RemoteTraceParent + "\",\"x\":1}";
            long preserved = await publisher.PublishAsync(prepared);
            long suppressed = await publisher.PublishAsync("topic.alpha", 1, options: new OutboxPublishOptions { PropagateTraceContext = false });
            OutboxMessage invalid = TestData.Message();
            invalid.HeadersJson = "[1,2,3]";
            long untouched = await publisher.PublishAsync(invalid);

            Assert.Equal(activity.Id, ReadHeader(store.Find(withTrace)!.HeadersJson, "traceparent"));
            Assert.Equal("vendor=value", ReadHeader(store.Find(withTrace)!.HeadersJson, "tracestate"));
            Assert.Equal(RemoteTraceParent, ReadHeader(store.Find(preserved)!.HeadersJson, "traceparent"));
            Assert.Contains("\"x\":1", store.Find(preserved)!.HeadersJson, StringComparison.Ordinal);
            Assert.Null(store.Find(suppressed)!.HeadersJson);
            Assert.Equal("[1,2,3]", store.Find(untouched)!.HeadersJson);
        }

        [Fact]
        public void TraceContext_InjectCurrent_WithoutActivity_ReturnsHeadersUnchanged()
        {
            Activity? previous = Activity.Current;
            Activity.Current = null;
            try
            {
                Assert.Null(OutboxTraceContext.InjectCurrent(null));
                Assert.Equal("{\"a\":\"b\"}", OutboxTraceContext.InjectCurrent("{\"a\":\"b\"}"));
            }
            finally
            {
                Activity.Current = previous;
            }
        }

        [Fact]
        public async Task Relay_ProcessActivity_UsesValidTraceParentFromHeadersAsParent()
        {
            ConcurrentQueue<Activity> started = new ConcurrentQueue<Activity>();
            using ActivityListener listener = ListenTo(OutboxDiagnostics.ActivitySourceName, started);
            InMemoryOutboxStore store = new InMemoryOutboxStore(_clock);
            OutboxHandlerRegistry registry = new OutboxHandlerRegistry();
            registry.Register("topic.trace", DelegateHandler.Ack());
            OutboxMessage valid = TestData.Message("topic.trace");
            valid.HeadersJson = "{\"traceparent\":\"" + RemoteTraceParent + "\",\"tracestate\":\"vendor=value\"}";
            OutboxMessage garbage = TestData.Message("topic.trace");
            garbage.HeadersJson = "{\"traceparent\":\"not-a-trace\"}";
            OutboxMessage notJson = TestData.Message("topic.trace");
            notJson.HeadersJson = "not json";
            await store.EnqueueBatchAsync(new[] { valid, garbage, notJson });

            await using OutboxRelayEngine engine = new OutboxRelayEngine(store, registry, TestData.Options(), timeProvider: _clock);
            Assert.Equal(3, await engine.RunOnceAsync());

            Activity validActivity = FindByMessageId(started, valid.MessageId);
            Assert.Equal("0af7651916cd43dd8448eb211c80319c", validActivity.TraceId.ToHexString());
            Assert.Equal("b7ad6b7169203331", validActivity.ParentSpanId.ToHexString());
            Assert.Equal("vendor=value", validActivity.TraceStateString);

            Assert.NotEqual("0af7651916cd43dd8448eb211c80319c", FindByMessageId(started, garbage.MessageId).TraceId.ToHexString());
            Assert.NotNull(FindByMessageId(started, notJson.MessageId));
            Assert.Equal(3, store.CountByStatus(OutboxMessageStatus.Succeeded));
        }

        private static Activity FindByMessageId(IEnumerable<Activity> activities, Guid messageId) =>
            activities.Single(a => (string?)a.GetTagItem("messaging.message.id") == messageId.ToString());

        private static ActivityListener ListenTo(string sourceName, ConcurrentQueue<Activity>? started = null)
        {
            ActivityListener listener = new ActivityListener
            {
                ShouldListenTo = source => source.Name == sourceName,
                Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
                ActivityStarted = activity => started?.Enqueue(activity),
            };
            ActivitySource.AddActivityListener(listener);
            return listener;
        }

        private static string? ReadHeader(string? headersJson, string name)
        {
            if (headersJson is null)
            {
                return null;
            }

            using JsonDocument document = JsonDocument.Parse(headersJson);
            return document.RootElement.TryGetProperty(name, out JsonElement value) ? value.GetString() : null;
        }

        public sealed class SamplePayload
        {
            public string Name { get; set; } = string.Empty;

            public int Count { get; set; }
        }
    }
}
