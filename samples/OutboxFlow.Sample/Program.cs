using System.Text.Json;
using OutboxFlow.Abstractions;
using OutboxFlow.Core;

var options = new OutboxOptions
{
    BatchSize = 20,
    MaxDegreeOfParallelism = 2,
    LeaseDuration = TimeSpan.FromSeconds(15),
    LeaseRenewalInterval = TimeSpan.FromSeconds(5),
    EnableInboxDeduplication = true
};

var signal = new InMemoryOutboxSignal();
var store = new InMemoryOutboxStore(signal: signal, defaultMaxAttempts: options.DefaultMaxAttempts);
var inbox = new InMemoryInboxStore();
var handled = new List<string>();

var registry = new OutboxHandlerRegistry()
    .Register<OrderPlaced>("order.placed", new OrderPlacedHandler(handled));

await using var relay = new OutboxRelayEngine(store, registry, options, signal, inboxStore: inbox);

var orderId = Guid.NewGuid();
var validPayload = JsonSerializer.Serialize(new OrderPlaced(orderId, 149.50m));

// 1. Enqueue original message and a duplicate with the same idempotency key.
await store.EnqueueAsync(new OutboxMessage
{
    Topic = "order.placed",
    PayloadJson = validPayload,
    IdempotencyKey = $"order.placed:{orderId}"
});
await store.EnqueueAsync(new OutboxMessage
{
    Topic = "order.placed",
    PayloadJson = validPayload,
    IdempotencyKey = $"order.placed:{orderId}"
});

// 2. Enqueue a poison message that triggers a dead-letter entry.
await store.EnqueueAsync(new OutboxMessage
{
    Topic = "order.placed",
    PayloadJson = JsonSerializer.Serialize(new OrderPlaced(Guid.NewGuid(), -1m))
});

await relay.RunOnceAsync();

var dlq = await store.ListAsync(topic: "order.placed", skip: 0, take: 10);
var health = relay.GetHealthSnapshot();

Console.WriteLine($"Handled count (deduplicated): {handled.Count}");
Console.WriteLine($"Dead-letter entries: {dlq.Count}");
Console.WriteLine($"Health: claimed={health.TotalClaimed}, succeeded={health.TotalSucceeded}, deadLettered={health.TotalDeadLettered}");

internal sealed record OrderPlaced(Guid OrderId, decimal Total);

internal sealed class OrderPlacedHandler(List<string> handled) : IOutboxHandler<OrderPlaced>
{
    public Task<OutboxHandleResult> HandleAsync(
        OrderPlaced payload,
        OutboxMessage message,
        CancellationToken cancellationToken)
    {
        if (payload.Total <= 0m)
        {
            return Task.FromResult(OutboxHandleResult.DeadLetter("Order total must be positive."));
        }

        lock (handled)
        {
            handled.Add($"{payload.OrderId}:{payload.Total}");
        }

        return Task.FromResult(OutboxHandleResult.Ack());
    }
}
