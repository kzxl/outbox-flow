using System;
using System.Threading;
using System.Threading.Tasks;
using OutboxFlow.Abstractions;
using OutboxFlow.Core;
using OutboxFlow.UnitTests.Infrastructure;

namespace OutboxFlow.UnitTests
{
    public sealed class JsonOutboxHandlerAdapterTests
    {
        [Fact]
        public async Task ValidJson_IsDeserializedAndPassedToTypedHandler()
        {
            RecordingTypedHandler inner = new RecordingTypedHandler();
            JsonOutboxHandlerAdapter<SamplePayload> adapter = new JsonOutboxHandlerAdapter<SamplePayload>(inner);
            OutboxMessage message = new OutboxMessage { Topic = "topic.alpha", PayloadJson = "{\"name\":\"alpha\",\"quantity\":3}" };

            OutboxHandleResult result = await adapter.HandleAsync(message, CancellationToken.None);

            Assert.Equal(OutboxHandleOutcome.Ack, result.Outcome);
            Assert.NotNull(inner.Received);
            Assert.Equal("alpha", inner.Received!.Name);
            Assert.Equal(3, inner.Received.Quantity);
            Assert.Same(message, inner.ReceivedMessage);
        }

        [Theory]
        [InlineData("{not json")]
        [InlineData("")]
        [InlineData("{\"quantity\":\"not-a-number\"}")]
        public async Task MalformedJson_IsDeadLetteredWithoutInvokingHandler(string payload)
        {
            RecordingTypedHandler inner = new RecordingTypedHandler();
            JsonOutboxHandlerAdapter<SamplePayload> adapter = new JsonOutboxHandlerAdapter<SamplePayload>(inner);

            OutboxHandleResult result = await adapter.HandleAsync(
                new OutboxMessage { Topic = "topic.alpha", PayloadJson = payload },
                CancellationToken.None);

            Assert.Equal(OutboxHandleOutcome.DeadLetter, result.Outcome);
            Assert.Contains("deserialization", result.Error, StringComparison.OrdinalIgnoreCase);
            Assert.Null(inner.Received);
        }

        [Fact]
        public async Task NullJson_IsDeadLettered()
        {
            RecordingTypedHandler inner = new RecordingTypedHandler();
            JsonOutboxHandlerAdapter<SamplePayload> adapter = new JsonOutboxHandlerAdapter<SamplePayload>(inner);

            OutboxHandleResult result = await adapter.HandleAsync(
                new OutboxMessage { Topic = "topic.alpha", PayloadJson = "null" },
                CancellationToken.None);

            Assert.Equal(OutboxHandleOutcome.DeadLetter, result.Outcome);
            Assert.Contains("null", result.Error, StringComparison.Ordinal);
        }

        [Fact]
        public async Task Relay_TypedRegistration_DeadLettersMalformedPayload_AndAcksValidPayload()
        {
            FakeTimeProvider clock = new FakeTimeProvider();
            InMemoryOutboxStore store = new InMemoryOutboxStore(clock);
            RecordingTypedHandler inner = new RecordingTypedHandler();
            OutboxHandlerRegistry registry = new OutboxHandlerRegistry().Register<SamplePayload>("topic.alpha", inner);
            long valid = await store.EnqueueAsync(TestData.Message(payload: "{\"name\":\"ok\",\"quantity\":1}"));
            long malformed = await store.EnqueueAsync(TestData.Message(payload: "<xml/>"));

            await using OutboxRelayEngine engine = new OutboxRelayEngine(store, registry, TestData.Options(), timeProvider: clock);
            await engine.RunOnceAsync();

            Assert.Equal(OutboxMessageStatus.Succeeded, store.Find(valid)!.Status);
            Assert.Equal(OutboxMessageStatus.DeadLettered, store.Find(malformed)!.Status);
        }

        public sealed class SamplePayload
        {
            public string Name { get; set; } = string.Empty;

            public int Quantity { get; set; }
        }

        private sealed class RecordingTypedHandler : IOutboxHandler<SamplePayload>
        {
            public SamplePayload? Received { get; private set; }

            public OutboxMessage? ReceivedMessage { get; private set; }

            public Task<OutboxHandleResult> HandleAsync(SamplePayload payload, OutboxMessage message, CancellationToken cancellationToken)
            {
                Received = payload;
                ReceivedMessage = message;
                return Task.FromResult(OutboxHandleResult.Ack());
            }
        }
    }
}
