using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using OutboxFlow.SqlServer;
using OutboxFlow.UnitTests.Infrastructure;

namespace OutboxFlow.UnitTests
{
    public sealed class SqlServerInboxStoreTests
    {
        private static readonly DateTime Now = new DateTime(2026, 3, 1, 8, 0, 0, DateTimeKind.Utc);

        private readonly List<FakeDbConnection> _created = new List<FakeDbConnection>();
        private Func<FakeCommandCall, object?> _responder = _ => null;

        [Fact]
        public async Task TryAcquire_NewKey_ReturnsTrueWhenOwnerMatches()
        {
            Guid messageId = Guid.NewGuid();
            _responder = _ => messageId;
            SqlServerInboxStore store = CreateStore();

            Assert.True(await store.TryAcquireAsync("consumer-a", "key-1", messageId));

            FakeDbConnection owned = Assert.Single(_created);
            FakeCommandCall call = Assert.Single(owned.Calls);
            Assert.Equal(store.Statements.InboxTryAcquire, call.CommandText);
            Assert.Contains("WITH (UPDLOCK, HOLDLOCK)", call.CommandText, StringComparison.Ordinal);
            Assert.Equal("consumer-a", call.Parameters["ConsumerName"]);
            Assert.Equal("key-1", call.Parameters["IdempotencyKey"]);
            Assert.Equal(messageId, call.Parameters["MessageId"]);
            Assert.Equal(Now, call.Parameters["UtcNow"]);
            Assert.True(owned.IsDisposed);
        }

        [Fact]
        public async Task TryAcquire_KeyOwnedByAnotherMessage_ReturnsFalse()
        {
            _responder = _ => Guid.NewGuid();
            SqlServerInboxStore store = CreateStore();

            Assert.False(await store.TryAcquireAsync("consumer-a", "key-1", Guid.NewGuid()));
        }

        [Theory]
        [InlineData(2627)]
        [InlineData(2601)]
        public async Task TryAcquire_DuplicateKeyError_ResolvesToDuplicate(int errorNumber)
        {
            Guid other = Guid.NewGuid();
            _responder = call => call.CommandText.Contains("INSERT INTO", StringComparison.Ordinal)
                ? SqlExceptionFactory.Create(errorNumber)
                : (object)other;
            SqlServerInboxStore store = CreateStore();

            Assert.False(await store.TryAcquireAsync("consumer-a", "key-1", Guid.NewGuid()));

            IReadOnlyList<FakeCommandCall> calls = Assert.Single(_created).Calls;
            Assert.Equal(2, calls.Count);
            Assert.Equal(store.Statements.InboxSelectOwner, calls[1].CommandText);
        }

        [Fact]
        public async Task TryAcquire_DuplicateKeyErrorForSameMessage_IsReentrant()
        {
            Guid messageId = Guid.NewGuid();
            _responder = call => call.CommandText.Contains("INSERT INTO", StringComparison.Ordinal)
                ? SqlExceptionFactory.Create(2627)
                : (object)messageId;
            SqlServerInboxStore store = CreateStore();

            Assert.True(await store.TryAcquireAsync("consumer-a", "key-1", messageId));
        }

        [Fact]
        public async Task TryAcquire_OtherSqlError_Propagates()
        {
            _responder = _ => SqlExceptionFactory.Create(1205);
            SqlServerInboxStore store = CreateStore();

            SqlException error = await Assert.ThrowsAsync<SqlException>(() => store.TryAcquireAsync("consumer-a", "key-1", Guid.NewGuid()));
            Assert.Equal(1205, error.Number);
        }

        [Fact]
        public async Task TryAcquire_WithCallerConnectionAndTransaction_DoesNotDisposeThem()
        {
            Guid messageId = Guid.NewGuid();
            SqlServerInboxStore store = CreateStore();
            using FakeDbConnection connection = new FakeDbConnection(_ => messageId);
            connection.Open();
            FakeDbTransaction transaction = (FakeDbTransaction)connection.BeginTransaction();

            Assert.True(await store.TryAcquireAsync("consumer-a", "key-1", messageId, connection, transaction));

            Assert.Same(transaction, Assert.Single(connection.Calls).Transaction);
            Assert.False(connection.IsDisposed);
            Assert.Equal(ConnectionState.Open, connection.State);
            Assert.False(transaction.IsDisposed);
            Assert.False(transaction.Committed);
            Assert.Empty(_created);
        }

        [Fact]
        public async Task Prune_BindsCutoffAndReturnsAffectedRows()
        {
            _responder = _ => 12;
            SqlServerInboxStore store = CreateStore();

            Assert.Equal(12, await store.PruneAsync(Now.AddDays(-7)));

            FakeCommandCall call = Assert.Single(Assert.Single(_created).Calls);
            Assert.Equal(store.Statements.InboxPrune, call.CommandText);
            Assert.Equal(Now.AddDays(-7), call.Parameters["OlderThanUtc"]);
        }

        [Fact]
        public async Task EnsureSchema_ExecutesInboxDdl()
        {
            SqlServerInboxStore store = CreateStore();

            await store.EnsureSchemaAsync();

            Assert.Equal(store.Statements.EnsureInboxSchema, Assert.Single(Assert.Single(_created).Calls).CommandText);
        }

        private SqlServerInboxStore CreateStore() => new SqlServerInboxStore(new SqlServerOutboxOptions
        {
            ConnectionFactory = CreateConnection,
            UtcNowProvider = () => Now,
        });

        private DbConnection CreateConnection()
        {
            FakeDbConnection connection = new FakeDbConnection(call => _responder(call));
            _created.Add(connection);
            return connection;
        }
    }
}
