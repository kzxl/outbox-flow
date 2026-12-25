using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.DependencyInjection;
using OutboxFlow.Abstractions;
using OutboxFlow.Core;
using OutboxFlow.Hosting;
using OutboxFlow.SqlServer;
using OutboxFlow.UnitTests.Infrastructure;

namespace OutboxFlow.UnitTests
{
    public sealed class ReviewHardeningRegressionTests
    {
        [Fact]
        public async Task SqlServerOutboxStore_RejectsOversizedIdentifiersInsteadOfTruncating()
        {
            var store = new SqlServerOutboxStore(new SqlServerOutboxOptions { ConnectionString = "Server=unused" });

            await Assert.ThrowsAsync<ArgumentException>(() =>
                store.EnqueueAsync(new OutboxMessage { Topic = new string('t', 257), PayloadJson = "{}" }));
            await Assert.ThrowsAsync<ArgumentException>(() =>
                store.EnqueueAsync(new OutboxMessage { Topic = "ok", PayloadJson = "{}", IdempotencyKey = new string('k', 251) }));
            await Assert.ThrowsAsync<ArgumentException>(() =>
                store.ClaimBatchAsync(new string('w', 201), 10, TimeSpan.FromSeconds(30)));
        }

        [Fact]
        public async Task SqlServerInboxStore_RejectsOversizedConsumerOrKey()
        {
            var store = new SqlServerInboxStore(new SqlServerOutboxOptions { ConnectionString = "Server=unused" });

            await Assert.ThrowsAsync<ArgumentException>(() =>
                store.TryAcquireAsync(new string('c', 151), "k", Guid.NewGuid()));
            await Assert.ThrowsAsync<ArgumentException>(() =>
                store.TryAcquireAsync("c", new string('k', 251), Guid.NewGuid()));
        }

        [Fact]
        public void SqlServerOutboxStatements_RejectsIndexNameOver128Chars()
        {
            Assert.Throws<ArgumentException>(() => new SqlServerOutboxStatements(new SqlServerOutboxOptions
            {
                ConnectionString = "Server=unused",
                DeadLetterTableName = new string('d', 110),
            }));
        }

        [Fact]
        public void OutboxOptions_Validate_RejectsTimeSpanExceedingInt32Ms()
        {
            var options = new OutboxOptions { ShutdownDrainTimeout = TimeSpan.MaxValue };
            Assert.Throws<ArgumentOutOfRangeException>(() => options.Validate());
        }

        [Fact]
        public async Task InboxDeduplicator_SkipsWhitespaceIdempotencyKey()
        {
            var inbox = new InMemoryInboxStore();
            var middleware = new InboxDeduplicator(inbox);
            int calls = 0;

            var msg = new OutboxMessage { Topic = "orders", PayloadJson = "{}", IdempotencyKey = "   ", MessageId = Guid.NewGuid() };
            var result = await middleware.InvokeAsync(msg, (_, __) =>
            {
                calls++;
                return Task.FromResult(OutboxHandleResult.Ack());
            }, CancellationToken.None);

            Assert.Equal(OutboxHandleOutcome.Ack, result.Outcome);
            Assert.Equal(1, calls);
        }

        [Fact]
        public async Task InMemoryOutboxStore_MoveToDeadLetter_PreservesPreviousLastError()
        {
            var store = new InMemoryOutboxStore();
            var msg = new OutboxMessage { Topic = "t", PayloadJson = "{}", MaxAttempts = 3 };
            await store.EnqueueAsync(msg);

            var claimed1 = await store.ClaimBatchAsync("w1", 1, TimeSpan.FromSeconds(30));
            Assert.True(await store.MarkFailedAsync(claimed1[0].Id, "w1", TimeSpan.Zero, "transient-boom"));

            var claimed2 = await store.ClaimBatchAsync("w1", 1, TimeSpan.FromSeconds(30));
            Assert.True(await store.MoveToDeadLetterAsync(claimed2[0].Id, "w1", "fatal-reason"));

            var dlq = await store.ListAsync(skip: 0, take: 10);
            Assert.Single(dlq);
            Assert.Equal("transient-boom", dlq[0].LastError);
            Assert.Equal("fatal-reason", dlq[0].Reason);
        }

        [Fact]
        public void OutboxFlowBuilder_UseOutboxStoreFactory_RemovesStaleDeadLetterOperator()
        {
            var services = new ServiceCollection();
            services.AddOutboxFlow(configure: b =>
            {
                b.UseInMemoryStores();
                b.UseOutboxStore(_ => new InMemoryOutboxStore());
            });

            using var provider = services.BuildServiceProvider();
            Assert.Null(provider.GetService<IDeadLetterOperator>());
        }
    }
}
