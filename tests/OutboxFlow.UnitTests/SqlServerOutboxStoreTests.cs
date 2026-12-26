using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Linq;
using System.Threading.Tasks;
using OutboxFlow.Abstractions;
using OutboxFlow.SqlServer;
using OutboxFlow.UnitTests.Infrastructure;

namespace OutboxFlow.UnitTests
{
    public sealed class SqlServerOutboxStoreTests
    {
        private static readonly DateTime Now = new DateTime(2026, 3, 1, 8, 0, 0, DateTimeKind.Utc);

        private readonly List<FakeDbConnection> _created = new List<FakeDbConnection>();
        private Func<FakeCommandCall, object?> _responder = _ => null;

        [Fact]
        public async Task Enqueue_WithCallerConnectionAndTransaction_UsesThemWithoutDisposing()
        {
            SqlServerOutboxStore store = CreateStore();
            using FakeDbConnection connection = new FakeDbConnection(call => 42L);
            connection.Open();
            FakeDbTransaction transaction = (FakeDbTransaction)connection.BeginTransaction();
            OutboxMessage message = TestData.Message();
            message.ScheduledUtc = Now.AddMinutes(5);

            long id = await store.EnqueueAsync(message, connection, transaction);

            Assert.Equal(42L, id);
            Assert.Equal(42L, message.Id);
            Assert.NotEqual(Guid.Empty, message.MessageId);
            Assert.Equal(Now.AddMinutes(5), message.NextAttemptUtc);
            Assert.Empty(_created);

            FakeCommandCall call = Assert.Single(connection.Calls);
            Assert.Same(transaction, call.Transaction);
            Assert.Equal(store.Statements.Enqueue, call.CommandText);
            Assert.Equal(0, call.Parameters["Status"]);
            Assert.Equal(10, call.Parameters["MaxAttempts"]);
            Assert.Equal(Now.AddMinutes(5), call.Parameters["NextAttemptUtc"]);
            Assert.Equal(DbType.DateTime2, call.ParameterTypes["NextAttemptUtc"]);
            Assert.Equal(30, call.CommandTimeout);

            Assert.False(connection.IsDisposed);
            Assert.Equal(ConnectionState.Open, connection.State);
            Assert.False(transaction.IsDisposed);
            Assert.False(transaction.Committed);
            Assert.False(transaction.RolledBack);
        }

        [Fact]
        public async Task Enqueue_WithoutConnection_OpensAndDisposesOwnConnection()
        {
            _responder = _ => 7L;
            SqlServerOutboxStore store = CreateStore();

            long id = await store.EnqueueAsync(TestData.Message());

            Assert.Equal(7L, id);
            FakeDbConnection owned = Assert.Single(_created);
            Assert.Equal(1, owned.OpenCount);
            Assert.True(owned.IsDisposed);
            Assert.Null(Assert.Single(owned.Calls).Transaction);
        }

        [Fact]
        public async Task EnqueueBatch_WithCallerTransaction_EnlistsEveryInsertAndDoesNotCommit()
        {
            SqlServerOutboxStore store = CreateStore();
            using FakeDbConnection connection = new FakeDbConnection(call => IdRows(call, 101));
            connection.Open();
            FakeDbTransaction transaction = (FakeDbTransaction)connection.BeginTransaction();
            List<OutboxMessage> batch = Enumerable.Range(0, 3).Select(_ => TestData.Message()).ToList();

            Assert.Equal(3, await store.EnqueueBatchAsync(batch, connection, transaction));

            Assert.Equal(new long[] { 101, 102, 103 }, batch.Select(m => m.Id).ToArray());
            FakeCommandCall call = Assert.Single(connection.Calls);
            Assert.Same(transaction, call.Transaction);
            Assert.Equal(store.Statements.GetEnqueueBatch(3), call.CommandText);
            Assert.Equal(FakeCommandKind.Reader, call.Kind);
            Assert.False(transaction.Committed);
            Assert.False(transaction.IsDisposed);
            Assert.False(connection.IsDisposed);
            Assert.Empty(_created);
        }

        [Fact]
        public async Task EnqueueBatch_WithoutConnection_CommitsOwnTransaction()
        {
            _responder = call => IdRows(call, 1);
            SqlServerOutboxStore store = CreateStore();

            await store.EnqueueBatchAsync(new[] { TestData.Message(), TestData.Message() });

            FakeDbConnection owned = Assert.Single(_created);
            FakeDbTransaction transaction = Assert.Single(owned.Transactions);
            Assert.True(transaction.Committed);
            Assert.True(transaction.IsDisposed);
            Assert.True(owned.IsDisposed);
            Assert.All(owned.Calls, call => Assert.Same(transaction, call.Transaction));
        }

        [Fact]
        public async Task EnqueueBatch_FailureInOwnTransaction_RollsBackAndLeavesMessagesUnassigned()
        {
            int calls = 0;
            _responder = call => ++calls == 2 ? new InvalidOperationException("insert failed") : (object)IdRows(call, 1);
            SqlServerOutboxStore store = CreateStore();
            OutboxMessage[] batch = Enumerable.Range(0, 150).Select(_ => TestData.Message()).ToArray();

            await Assert.ThrowsAsync<InvalidOperationException>(() => store.EnqueueBatchAsync(batch));

            FakeDbConnection owned = Assert.Single(_created);
            Assert.Equal(2, owned.Calls.Count);
            FakeDbTransaction transaction = Assert.Single(owned.Transactions);
            Assert.False(transaction.Committed);
            Assert.True(transaction.RolledBack);
            Assert.All(batch, m => Assert.Equal(0L, m.Id));
        }

        [Fact]
        public async Task ClaimBatch_BindsLeaseParameters_AndMapsRowsInClaimOrder()
        {
            Guid first = Guid.NewGuid();
            Guid second = Guid.NewGuid();
            _responder = _ => OutboxRows(
                Row(9, second, Now.AddSeconds(-1)),
                Row(3, first, Now.AddSeconds(-5)));
            SqlServerOutboxStore store = CreateStore();

            IReadOnlyList<OutboxMessage> batch = await store.ClaimBatchAsync("worker-7", 25, TimeSpan.FromSeconds(45));

            FakeCommandCall call = Assert.Single(Assert.Single(_created).Calls);
            Assert.Equal(store.Statements.ClaimBatch, call.CommandText);
            Assert.Contains("WITH (UPDLOCK, READPAST, ROWLOCK)", call.CommandText, StringComparison.Ordinal);
            Assert.Equal("worker-7", call.Parameters["WorkerId"]);
            Assert.Equal(25, call.Parameters["BatchSize"]);
            Assert.Equal(Now, call.Parameters["UtcNow"]);
            Assert.Equal(Now.AddSeconds(45), call.Parameters["LockedUntilUtc"]);

            Assert.Equal(new long[] { 3, 9 }, batch.Select(m => m.Id).ToArray());
            Assert.Equal(first, batch[0].MessageId);
            Assert.Equal(OutboxMessageStatus.Processing, batch[0].Status);
            Assert.Equal(DateTimeKind.Utc, batch[0].NextAttemptUtc.Kind);
            Assert.Equal(DateTimeKind.Utc, batch[0].LockedUntilUtc!.Value.Kind);
            Assert.Null(batch[0].ScheduledUtc);
        }

        [Theory]
        [InlineData(1, true)]
        [InlineData(0, false)]
        public async Task MarkSucceeded_BindsOwnershipAndReportsRowCount(int affected, bool expected)
        {
            _responder = _ => affected;
            SqlServerOutboxStore store = CreateStore();

            Assert.Equal(expected, await store.MarkSucceededAsync(11, "worker-1"));

            FakeCommandCall call = Assert.Single(Assert.Single(_created).Calls);
            Assert.Equal(11L, call.Parameters["Id"]);
            Assert.Equal("worker-1", call.Parameters["WorkerId"]);
            Assert.Equal(Now, call.Parameters["UtcNow"]);
            Assert.Contains("LockedBy = @WorkerId", call.CommandText, StringComparison.Ordinal);
        }

        [Fact]
        public async Task MarkFailed_SchedulesNextAttempt_AndTruncatesError()
        {
            _responder = _ => 1;
            SqlServerOutboxStore store = CreateStore();

            Assert.True(await store.MarkFailedAsync(5, "worker-1", TimeSpan.FromSeconds(90), new string('x', 5000)));

            FakeCommandCall call = Assert.Single(Assert.Single(_created).Calls);
            Assert.Equal(Now.AddSeconds(90), call.Parameters["NextAttemptUtc"]);
            Assert.Equal(4000, ((string)call.Parameters["Error"]!).Length);
            Assert.Equal("worker-1", call.Parameters["WorkerId"]);
        }

        [Fact]
        public async Task MoveToDeadLetter_RunsInOwnTransaction_AndBindsReason()
        {
            _responder = _ => 1;
            SqlServerOutboxStore store = CreateStore();

            Assert.True(await store.MoveToDeadLetterAsync(5, "worker-1", "poison"));

            FakeDbConnection owned = Assert.Single(_created);
            FakeCommandCall call = Assert.Single(owned.Calls);
            Assert.Equal("poison", call.Parameters["Reason"]);
            Assert.Equal("worker-1", call.Parameters["WorkerId"]);
            Assert.True(Assert.Single(owned.Transactions).Committed);
        }

        [Fact]
        public async Task ExtendLease_And_Reclaim_BindClockDerivedParameters()
        {
            _responder = _ => 1;
            SqlServerOutboxStore store = CreateStore();

            Assert.True(await store.ExtendLeaseAsync(5, "worker-1", TimeSpan.FromMinutes(2)));
            _responder = _ => 4;
            Assert.Equal(4, await store.ReclaimExpiredLeasesAsync());

            FakeCommandCall extend = _created[0].Calls.Single();
            Assert.Equal(Now.AddMinutes(2), extend.Parameters["LockedUntilUtc"]);
            Assert.Equal("worker-1", extend.Parameters["WorkerId"]);
            FakeCommandCall reclaim = _created[1].Calls.Single();
            Assert.Equal(store.Statements.ReclaimExpiredLeases, reclaim.CommandText);
            Assert.Equal(Now, reclaim.Parameters["UtcNow"]);
        }

        [Fact]
        public async Task EnsureSchema_ExecutesIdempotentDdl()
        {
            _responder = _ => -1;
            SqlServerOutboxStore store = CreateStore();

            await store.EnsureSchemaAsync();

            FakeCommandCall call = Assert.Single(Assert.Single(_created).Calls);
            Assert.Equal(store.Statements.EnsureOutboxSchema, call.CommandText);
            Assert.Equal(FakeCommandKind.NonQuery, call.Kind);
        }

        [Fact]
        public async Task DeadLetterList_BindsPagingAndMapsEntries()
        {
            _responder = _ => DeadLetterRows();
            SqlServerOutboxStore store = CreateStore();

            IReadOnlyList<DeadLetterEntry> entries = await store.ListAsync("topic.alpha", 10, 5);

            FakeCommandCall call = Assert.Single(Assert.Single(_created).Calls);
            Assert.Equal("topic.alpha", call.Parameters["Topic"]);
            Assert.Equal(10, call.Parameters["Skip"]);
            Assert.Equal(5, call.Parameters["Take"]);
            DeadLetterEntry entry = Assert.Single(entries);
            Assert.Equal(77L, entry.Id);
            Assert.Equal("poison", entry.Reason);
            Assert.Equal(DateTimeKind.Utc, entry.DeadLetteredUtc.Kind);
            Assert.Null(entry.ReplayedUtc);
        }

        [Fact]
        public async Task DeadLetterReplayAndPurge_RunTransactionallyAndReturnScalarCounts()
        {
            SqlServerOutboxStore store = CreateStore();

            _responder = _ => 1;
            Assert.True(await store.ReplayAsync(77));
            _responder = _ => 0;
            Assert.False(await store.ReplayAsync(78));
            _responder = _ => 3;
            Assert.Equal(3, await store.ReplayAllAsync("topic.alpha"));
            _responder = _ => 5;
            Assert.Equal(5, await store.PurgeAsync(Now));
            Assert.Equal(5, await store.PurgeAsync());

            Assert.Equal(5, _created.Count);
            Assert.All(_created, c =>
            {
                Assert.True(Assert.Single(c.Transactions).Committed);
                Assert.True(c.IsDisposed);
            });
            Assert.Equal(77L, _created[0].Calls.Single().Parameters["DeadLetterId"]);
            Assert.Equal("topic.alpha", _created[2].Calls.Single().Parameters["Topic"]);
            Assert.Equal(Now, _created[3].Calls.Single().Parameters["OlderThanUtc"]);
            Assert.Null(_created[4].Calls.Single().Parameters["OlderThanUtc"]);
        }

        [Fact]
        public async Task ArgumentValidation_RejectsInvalidInputBeforeTouchingTheDatabase()
        {
            SqlServerOutboxStore store = CreateStore();

            await Assert.ThrowsAsync<ArgumentNullException>(() => store.ClaimBatchAsync(null!, 1, TimeSpan.FromSeconds(1)));
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => store.ClaimBatchAsync("w", 0, TimeSpan.FromSeconds(1)));
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => store.ExtendLeaseAsync(1, "w", TimeSpan.Zero));
            await Assert.ThrowsAsync<ArgumentException>(() => store.EnqueueAsync(TestData.Message(topic: "")));
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => store.ListAsync(take: 0));
            Assert.Throws<ArgumentException>(() => new SqlServerOutboxStore(new SqlServerOutboxOptions()));
            Assert.Empty(_created);
        }

        private SqlServerOutboxStore CreateStore() => new SqlServerOutboxStore(new SqlServerOutboxOptions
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

        /// <summary>Answers a batch insert with one (Id, MessageId) row per bound MessageId parameter.</summary>
        internal static DataTable IdRows(FakeCommandCall call, long firstId, bool reverse = false)
        {
            DataTable table = new DataTable();
            table.Columns.Add("Id", typeof(long));
            table.Columns.Add("MessageId", typeof(Guid));
            int rows = call.Parameters.Keys.Count(k => k.StartsWith("MessageId", StringComparison.OrdinalIgnoreCase));
            IEnumerable<int> order = Enumerable.Range(0, rows);
            if (reverse)
            {
                order = order.Reverse();
            }

            foreach (int i in order)
            {
                table.Rows.Add(firstId + i, (Guid)call.Parameters["MessageId" + i]);
            }

            return table;
        }

        private static object?[] Row(long id, Guid messageId, DateTime nextAttemptUtc) =>
            new object?[]
            {
                id, messageId, null, "topic.alpha", "{}", null, null, null, 1, 1, 10,
                DateTime.SpecifyKind(nextAttemptUtc, DateTimeKind.Unspecified), null,
                DateTime.SpecifyKind(nextAttemptUtc, DateTimeKind.Unspecified), "worker-7",
                DateTime.SpecifyKind(Now.AddSeconds(45), DateTimeKind.Unspecified), null, null,
            };

        private static DataTable OutboxRows(params object?[][] rows)
        {
            DataTable table = new DataTable();
            table.Columns.Add("Id", typeof(long));
            table.Columns.Add("MessageId", typeof(Guid));
            table.Columns.Add("TenantId", typeof(string));
            table.Columns.Add("Topic", typeof(string));
            table.Columns.Add("PayloadJson", typeof(string));
            table.Columns.Add("HeadersJson", typeof(string));
            table.Columns.Add("IdempotencyKey", typeof(string));
            table.Columns.Add("CorrelationId", typeof(string));
            table.Columns.Add("Status", typeof(int));
            table.Columns.Add("AttemptCount", typeof(int));
            table.Columns.Add("MaxAttempts", typeof(int));
            table.Columns.Add("CreatedUtc", typeof(DateTime));
            table.Columns.Add("ScheduledUtc", typeof(DateTime));
            table.Columns.Add("NextAttemptUtc", typeof(DateTime));
            table.Columns.Add("LockedBy", typeof(string));
            table.Columns.Add("LockedUntilUtc", typeof(DateTime));
            table.Columns.Add("ProcessedUtc", typeof(DateTime));
            table.Columns.Add("LastError", typeof(string));
            foreach (object?[] row in rows)
            {
                table.Rows.Add(row.Select(v => v ?? DBNull.Value).ToArray());
            }

            return table;
        }

        private static DataTable DeadLetterRows()
        {
            DataTable table = new DataTable();
            table.Columns.Add("Id", typeof(long));
            table.Columns.Add("OutboxMessageId", typeof(long));
            table.Columns.Add("MessageId", typeof(Guid));
            table.Columns.Add("TenantId", typeof(string));
            table.Columns.Add("Topic", typeof(string));
            table.Columns.Add("PayloadJson", typeof(string));
            table.Columns.Add("HeadersJson", typeof(string));
            table.Columns.Add("IdempotencyKey", typeof(string));
            table.Columns.Add("CorrelationId", typeof(string));
            table.Columns.Add("AttemptCount", typeof(int));
            table.Columns.Add("MaxAttempts", typeof(int));
            table.Columns.Add("CreatedUtc", typeof(DateTime));
            table.Columns.Add("LastError", typeof(string));
            table.Columns.Add("Reason", typeof(string));
            table.Columns.Add("DeadLetteredUtc", typeof(DateTime));
            table.Columns.Add("ReplayedUtc", typeof(DateTime));
            table.Rows.Add(
                77L, 12L, Guid.NewGuid(), DBNull.Value, "topic.alpha", "{}", DBNull.Value, DBNull.Value, DBNull.Value,
                3, 3, DateTime.SpecifyKind(Now, DateTimeKind.Unspecified), "boom", "poison",
                DateTime.SpecifyKind(Now, DateTimeKind.Unspecified), DBNull.Value);
            return table;
        }
    }
}
