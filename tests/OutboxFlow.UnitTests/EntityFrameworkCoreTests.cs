using System;
using System.Collections.Generic;
using System.Data;
using System.Diagnostics;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using OutboxFlow.Abstractions;
using OutboxFlow.Core;
using OutboxFlow.EntityFrameworkCore;
using OutboxFlow.UnitTests.Infrastructure;

namespace OutboxFlow.UnitTests
{
    public sealed class EntityFrameworkCoreTests
    {
        private readonly InMemoryOutboxStore _store = new InMemoryOutboxStore(new FakeTimeProvider());
        private readonly CountingSignal _signal = new CountingSignal();

        [Fact]
        public async Task SaveChangesAsync_EnqueuesStagedMessages_AndNotifiesOnce()
        {
            await using WidgetContext context = CreateContext();
            context.Widgets.Add(new Widget { Name = "first" });
            context.EnqueueOutbox("widget.created", new { Name = "first" });
            context.EnqueueOutbox(TestData.Message("widget.audited"));

            Assert.Equal(2, context.GetPendingOutboxMessages().Count);
            await context.SaveChangesAsync();

            Assert.Equal(1, await context.Widgets.CountAsync());
            Assert.Equal(2, _store.Count);
            Assert.Equal(new[] { "widget.created", "widget.audited" }, _store.Snapshot().Select(m => m.Topic).ToArray());
            Assert.Empty(context.GetPendingOutboxMessages());
            Assert.Equal(1, _signal.Count);
        }

        [Fact]
        public void SaveChanges_Synchronous_EnqueuesStagedMessages()
        {
            using WidgetContext context = CreateContext();
            context.Widgets.Add(new Widget { Name = "sync" });
            context.EnqueueOutbox("widget.created", 1);

            context.SaveChanges();

            Assert.Equal(1, _store.Count);
            Assert.Equal(1, _signal.Count);
            Assert.Empty(context.GetPendingOutboxMessages());
        }

        [Fact]
        public async Task SaveChanges_WithoutStagedMessages_DoesNotEnqueueOrNotify()
        {
            await using WidgetContext context = CreateContext();
            context.Widgets.Add(new Widget { Name = "plain" });

            await context.SaveChangesAsync();

            Assert.Equal(0, _store.Count);
            Assert.Equal(0, _signal.Count);
        }

        [Fact]
        public async Task SaveChanges_StoreFailure_KeepsMessagesStaged_AndDoesNotNotify()
        {
            FailingStore failing = new FailingStore();
            await using WidgetContext context = CreateContext(failing);
            context.Widgets.Add(new Widget { Name = "failing" });
            context.EnqueueOutbox("widget.created", 1);

            await Assert.ThrowsAsync<InvalidOperationException>(() => context.SaveChangesAsync());

            Assert.Single(context.GetPendingOutboxMessages());
            Assert.Equal(0, _signal.Count);
        }

        [Fact]
        public async Task SaveChanges_LaterInterceptorFailure_KeepsMessagesStaged_AndDoesNotNotify()
        {
            await using WidgetContext context = CreateContext(extra: new ThrowingInterceptor());
            context.Widgets.Add(new Widget { Name = "abort" });
            context.EnqueueOutbox("widget.created", 1);

            await Assert.ThrowsAsync<InvalidOperationException>(() => context.SaveChangesAsync());

            Assert.Single(context.GetPendingOutboxMessages());
            Assert.Equal(0, _signal.Count);
        }

        [Fact]
        public async Task EnqueueOutbox_Generic_AppliesOptionsMessageIdAndTraceContext()
        {
            using ActivitySource source = new ActivitySource("OutboxFlow.UnitTests.Ef");
            using ActivityListener listener = new ActivityListener
            {
                ShouldListenTo = s => s.Name == source.Name,
                Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            };
            ActivitySource.AddActivityListener(listener);
            await using WidgetContext context = CreateContext();

            OutboxMessage staged;
            using (Activity activity = source.StartActivity("stage")!)
            {
                staged = context.EnqueueOutbox(
                    "widget.created",
                    new { Name = "traced" },
                    new OutboxPublishOptions { TenantId = "tenant-a", IdempotencyKey = "key-1" });
                Assert.Contains(activity.Id!, staged.HeadersJson, StringComparison.Ordinal);
            }

            Assert.NotEqual(Guid.Empty, staged.MessageId);
            Assert.Equal("{\"name\":\"traced\"}", staged.PayloadJson);
            Assert.Equal("tenant-a", staged.TenantId);
            Assert.Equal("key-1", staged.IdempotencyKey);

            OutboxMessage untraced = context.EnqueueOutbox(
                "widget.created",
                1,
                new OutboxPublishOptions { PropagateTraceContext = false });
            Assert.Null(untraced.HeadersJson);
        }

        [Fact]
        public async Task EnqueueOutbox_ValidatesArguments()
        {
            await using WidgetContext context = CreateContext();

            Assert.Throws<ArgumentNullException>(() => context.EnqueueOutbox((OutboxMessage)null!));
            Assert.Throws<ArgumentException>(() => context.EnqueueOutbox(TestData.Message(topic: " ")));
            Assert.Throws<ArgumentNullException>(() => ((DbContext)null!).EnqueueOutbox(TestData.Message()));
            Assert.Empty(context.GetPendingOutboxMessages());
        }

        [Fact]
        public async Task TransactionInterceptor_NotifiesOncePerCommittedOutboxWrite()
        {
            await using WidgetContext context = CreateContext();
            OutboxTransactionInterceptor interceptor = new OutboxTransactionInterceptor(_signal);

            // A context that never staged messages does not notify.
            interceptor.OnCommitted(context);
            Assert.Equal(0, _signal.Count);

            // Simulate a save inside an explicit transaction: the save interceptor leaves the notification pending.
            OutboxContextState state = OutboxContextState.For(context);
            state.BeginSave(new[] { TestData.Message() }, ownedTransaction: null, explicitTransaction: true);
            Assert.True(state.TryEndSave(out _, out _, out bool explicitTransaction));
            Assert.True(explicitTransaction);
            Assert.True(state.IsNotifyPending);

            interceptor.OnCommitted(context);
            interceptor.OnCommitted(context);

            Assert.Equal(1, _signal.Count);
            Assert.False(state.IsNotifyPending);
        }

        [Fact]
        public async Task TransactionInterceptor_RollbackDiscardsPendingNotification()
        {
            await using WidgetContext context = CreateContext();
            OutboxTransactionInterceptor interceptor = new OutboxTransactionInterceptor(_signal);
            OutboxContextState state = OutboxContextState.For(context);
            state.BeginSave(new[] { TestData.Message() }, ownedTransaction: null, explicitTransaction: true);

            OutboxTransactionInterceptor.OnRolledBack(context);
            interceptor.OnCommitted(context);

            Assert.Equal(0, _signal.Count);
            Assert.Throws<ArgumentNullException>(() => new OutboxTransactionInterceptor(null!));
            Assert.Throws<ArgumentNullException>(() => new OutboxSaveChangesInterceptor(null!));
        }

        [Fact]
        public async Task UseOutboxFlow_ResolvesStoreAndSignalFromServiceProvider()
        {
            ServiceCollection services = new ServiceCollection();
            services.AddSingleton<IOutboxStore>(_store);
            services.AddSingleton<IOutboxSignal>(_signal);
            string database = Guid.NewGuid().ToString("N");
            services.AddDbContext<WidgetContext>((sp, options) => options
                .UseInMemoryDatabase(database)
                .UseOutboxFlow(sp));
            await using ServiceProvider provider = services.BuildServiceProvider();

            using (IServiceScope scope = provider.CreateScope())
            {
                WidgetContext context = scope.ServiceProvider.GetRequiredService<WidgetContext>();
                context.Widgets.Add(new Widget { Name = "di" });
                context.EnqueueOutbox("widget.created", 1);
                await context.SaveChangesAsync();
            }

            Assert.Equal(1, _store.Count);
            Assert.Equal(1, _signal.Count);
            Assert.Throws<InvalidOperationException>(
                () => new DbContextOptionsBuilder<WidgetContext>().UseOutboxFlow(new ServiceCollection().BuildServiceProvider()));
        }

        private WidgetContext CreateContext(IOutboxStore? store = null, IInterceptor? extra = null)
        {
            DbContextOptionsBuilder<WidgetContext> builder = new DbContextOptionsBuilder<WidgetContext>()
                .UseInMemoryDatabase(Guid.NewGuid().ToString("N"))
                .UseOutboxFlow(store ?? _store, _signal);
            if (extra is not null)
            {
                builder.AddInterceptors(extra);
            }

            return new WidgetContext(builder.Options);
        }

        public sealed class Widget
        {
            public int Id { get; set; }

            public string Name { get; set; } = string.Empty;
        }

        public sealed class WidgetContext : DbContext
        {
            public WidgetContext(DbContextOptions<WidgetContext> options)
                : base(options)
            {
            }

            public DbSet<Widget> Widgets => Set<Widget>();
        }

        private sealed class ThrowingInterceptor : SaveChangesInterceptor
        {
            public override ValueTask<InterceptionResult<int>> SavingChangesAsync(
                DbContextEventData eventData,
                InterceptionResult<int> result,
                CancellationToken cancellationToken = default) =>
                throw new InvalidOperationException("save rejected");
        }

        private sealed class FailingStore : IOutboxStore
        {
            public Task<long> EnqueueAsync(OutboxMessage message, IDbConnection? connection = null, IDbTransaction? transaction = null, CancellationToken cancellationToken = default) =>
                throw new InvalidOperationException("store unavailable");

            public Task<int> EnqueueBatchAsync(IReadOnlyList<OutboxMessage> messages, IDbConnection? connection = null, IDbTransaction? transaction = null, CancellationToken cancellationToken = default) =>
                Task.FromException<int>(new InvalidOperationException("store unavailable"));

            public Task<IReadOnlyList<OutboxMessage>> ClaimBatchAsync(string workerId, int batchSize, TimeSpan leaseDuration, CancellationToken cancellationToken = default) =>
                throw new NotSupportedException();

            public Task<bool> MarkSucceededAsync(long id, string workerId, CancellationToken cancellationToken = default) => throw new NotSupportedException();

            public Task<bool> MarkFailedAsync(long id, string workerId, TimeSpan retryDelay, string? error, CancellationToken cancellationToken = default) =>
                throw new NotSupportedException();

            public Task<bool> MoveToDeadLetterAsync(long id, string workerId, string reason, CancellationToken cancellationToken = default) =>
                throw new NotSupportedException();

            public Task<bool> ExtendLeaseAsync(long id, string workerId, TimeSpan leaseDuration, CancellationToken cancellationToken = default) =>
                throw new NotSupportedException();

            public Task<int> ReclaimExpiredLeasesAsync(CancellationToken cancellationToken = default) => throw new NotSupportedException();

            public Task EnsureSchemaAsync(CancellationToken cancellationToken = default) => throw new NotSupportedException();
        }
    }
}
