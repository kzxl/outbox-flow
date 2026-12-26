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
    public sealed class SqlServerV020Tests
    {
        private static readonly DateTime Now = new DateTime(2026, 3, 1, 8, 0, 0, DateTimeKind.Utc);

        private readonly List<FakeDbConnection> _created = new List<FakeDbConnection>();
        private Func<FakeCommandCall, object?> _responder = _ => null;

        [Fact]
        public async Task EnqueueBatch_CorrelatesIdentitiesByMessageId_WhenOutputOrderIsReversed()
        {
            _responder = call => SqlServerOutboxStoreTests.IdRows(call, 500, reverse: true);
            SqlServerOutboxStore store = CreateStore();
            Guid explicitId = Guid.NewGuid();
            OutboxMessage[] batch = { TestData.Message(), TestData.Message(), TestData.Message() };
            batch[1].MessageId = explicitId;

            await store.EnqueueBatchAsync(batch);

            FakeCommandCall call = Assert.Single(Assert.Single(_created).Calls);
            for (int i = 0; i < batch.Length; i++)
            {
                Assert.Equal((Guid)call.Parameters["MessageId" + i], batch[i].MessageId);
                Assert.Equal(500 + i, batch[i].Id);
                Assert.Equal(OutboxMessageStatus.Pending, batch[i].Status);
            }

            Assert.Equal(explicitId, batch[1].MessageId);
            Assert.Equal(Now, call.Parameters["CreatedUtc"]);
        }

        [Fact]
        public async Task EnqueueBatch_ChunksAtOneHundredRows_StayingUnderTheParameterLimit()
        {
            long next = 1;
            _responder = call =>
            {
                DataTable rows = SqlServerOutboxStoreTests.IdRows(call, next);
                next += rows.Rows.Count;
                return rows;
            };
            SqlServerOutboxStore store = CreateStore();
            OutboxMessage[] batch = Enumerable.Range(0, 250).Select(_ => TestData.Message()).ToArray();

            Assert.Equal(250, await store.EnqueueBatchAsync(batch));

            FakeDbConnection owned = Assert.Single(_created);
            Assert.Equal(3, owned.Calls.Count);
            Assert.Equal(store.Statements.GetEnqueueBatch(100), owned.Calls[0].CommandText);
            Assert.Equal(store.Statements.GetEnqueueBatch(100), owned.Calls[1].CommandText);
            Assert.Equal(store.Statements.GetEnqueueBatch(50), owned.Calls[2].CommandText);
            Assert.All(owned.Calls, c => Assert.True(c.Parameters.Count < 2100));
            Assert.Equal(Enumerable.Range(1, 250).Select(i => (long)i), batch.Select(m => m.Id));
            Assert.Equal(250, batch.Select(m => m.MessageId).Distinct().Count());
            Assert.True(Assert.Single(owned.Transactions).Committed);
        }

        [Fact]
        public async Task EnqueueBatch_DuplicateExplicitMessageId_IsRejectedBeforeTouchingTheDatabase()
        {
            SqlServerOutboxStore store = CreateStore();
            Guid duplicate = Guid.NewGuid();
            OutboxMessage[] batch = { TestData.Message(), TestData.Message(), TestData.Message() };
            batch[0].MessageId = duplicate;
            batch[2].MessageId = duplicate;

            ArgumentException error = await Assert.ThrowsAsync<ArgumentException>(() => store.EnqueueBatchAsync(batch));

            Assert.Contains(duplicate.ToString(), error.Message, StringComparison.Ordinal);
            Assert.Empty(_created);
        }

        [Fact]
        public async Task EnqueueBatch_MissingIdentity_ThrowsAndRollsBack()
        {
            _responder = call =>
            {
                DataTable rows = SqlServerOutboxStoreTests.IdRows(call, 1);
                rows.Rows.RemoveAt(0);
                return rows;
            };
            SqlServerOutboxStore store = CreateStore();
            OutboxMessage[] batch = { TestData.Message(), TestData.Message() };

            await Assert.ThrowsAsync<InvalidOperationException>(() => store.EnqueueBatchAsync(batch));

            Assert.True(Assert.Single(Assert.Single(_created).Transactions).RolledBack);
            Assert.All(batch, m => Assert.Equal(0L, m.Id));
        }

        [Fact]
        public async Task EnqueueBatch_WithCallerTransaction_ChunksInsideTheBorrowedTransaction()
        {
            SqlServerOutboxStore store = CreateStore();
            long next = 1;
            using FakeDbConnection connection = new FakeDbConnection(call =>
            {
                DataTable rows = SqlServerOutboxStoreTests.IdRows(call, next);
                next += rows.Rows.Count;
                return rows;
            });
            connection.Open();
            FakeDbTransaction transaction = (FakeDbTransaction)connection.BeginTransaction();

            await store.EnqueueBatchAsync(Enumerable.Range(0, 120).Select(_ => TestData.Message()).ToArray(), connection, transaction);

            Assert.Equal(2, connection.Calls.Count);
            Assert.All(connection.Calls, c => Assert.Same(transaction, c.Transaction));
            Assert.False(transaction.Committed);
            Assert.False(transaction.IsDisposed);
            Assert.Empty(_created);
        }

        [Fact]
        public async Task PruneSucceeded_LoopsChunkedDeletesWithoutAnEnclosingTransaction()
        {
            Queue<int> results = new Queue<int>(new[] { 100, 100, 37 });
            _responder = _ => results.Dequeue();
            SqlServerOutboxStore store = CreateStore();

            int deleted = await store.PruneSucceededAsync(Now.AddDays(-7), 100);

            Assert.Equal(237, deleted);
            FakeDbConnection owned = Assert.Single(_created);
            Assert.Empty(owned.Transactions);
            Assert.Equal(3, owned.Calls.Count);
            Assert.All(owned.Calls, c =>
            {
                Assert.Equal(store.Statements.PruneSucceeded, c.CommandText);
                Assert.Null(c.Transaction);
                Assert.Equal(100, c.Parameters["BatchSize"]);
                Assert.Equal(Now.AddDays(-7), c.Parameters["OlderThanUtc"]);
            });
            Assert.True(owned.IsDisposed);
        }

        [Fact]
        public async Task PruneSucceeded_StopsAfterAnEmptyChunk_AndValidatesBatchSize()
        {
            _responder = _ => 0;
            SqlServerOutboxStore store = CreateStore();

            Assert.Equal(0, await store.PruneSucceededAsync(Now, 10));
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => store.PruneSucceededAsync(Now, 0));
            Assert.Single(Assert.Single(_created).Calls);
        }

        [Fact]
        public async Task ExtendLeaseBatch_ReportsOwnedIdentifiersAndDeduplicates()
        {
            _responder = _ => IdTable(1, 3);
            SqlServerOutboxStore store = CreateStore();

            IReadOnlyDictionary<long, bool> result = await store.ExtendLeaseBatchAsync(new long[] { 1, 2, 3, 3 }, "worker-1", TimeSpan.FromSeconds(30));

            Assert.Equal(3, result.Count);
            Assert.True(result[1]);
            Assert.False(result[2]);
            Assert.True(result[3]);
            FakeCommandCall call = Assert.Single(Assert.Single(_created).Calls);
            Assert.Equal(store.Statements.GetExtendLeaseBatch(3), call.CommandText);
            Assert.Equal("worker-1", call.Parameters["WorkerId"]);
            Assert.Equal(Now, call.Parameters["UtcNow"]);
            Assert.Equal(Now.AddSeconds(30), call.Parameters["LockedUntilUtc"]);
            Assert.Equal(1L, call.Parameters["Id0"]);
            Assert.Equal(3L, call.Parameters["Id2"]);
        }

        [Fact]
        public async Task ExtendLeaseBatch_ChunksLargeRequests_AndSkipsEmptyInput()
        {
            _responder = _ => IdTable();
            SqlServerOutboxStore store = CreateStore();

            Assert.Empty(await store.ExtendLeaseBatchAsync(Array.Empty<long>(), "worker-1", TimeSpan.FromSeconds(30)));
            Assert.Empty(_created);

            IReadOnlyDictionary<long, bool> result = await store.ExtendLeaseBatchAsync(
                Enumerable.Range(1, 1200).Select(i => (long)i).ToArray(), "worker-1", TimeSpan.FromSeconds(30));

            Assert.Equal(1200, result.Count);
            Assert.All(result.Values, extended => Assert.False(extended));
            Assert.Equal(3, Assert.Single(_created).Calls.Count);
            await Assert.ThrowsAsync<ArgumentNullException>(() => store.ExtendLeaseBatchAsync(null!, "w", TimeSpan.FromSeconds(1)));
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => store.ExtendLeaseBatchAsync(new long[] { 1 }, "w", TimeSpan.Zero));
        }

        [Fact]
        public async Task GetQueueMetrics_MapsCountsAndNormalizesOldestPendingToUtc()
        {
            _responder = _ =>
            {
                DataTable table = new DataTable();
                table.Columns.Add("PendingCount", typeof(long));
                table.Columns.Add("RetryScheduledCount", typeof(long));
                table.Columns.Add("DeadLetterCount", typeof(long));
                table.Columns.Add("OldestPendingUtc", typeof(DateTime));
                table.Rows.Add(12L, 3L, 4L, DateTime.SpecifyKind(Now.AddMinutes(-5), DateTimeKind.Unspecified));
                return table;
            };
            SqlServerOutboxStore store = CreateStore();

            OutboxQueueMetrics metrics = await store.GetQueueMetricsAsync();

            Assert.Equal(12, metrics.PendingCount);
            Assert.Equal(3, metrics.RetryScheduledCount);
            Assert.Equal(4, metrics.DeadLetterCount);
            Assert.Equal(Now.AddMinutes(-5), metrics.OldestPendingUtc);
            Assert.Equal(DateTimeKind.Utc, metrics.OldestPendingUtc!.Value.Kind);
            Assert.Equal(store.Statements.QueueMetrics, Assert.Single(Assert.Single(_created).Calls).CommandText);
        }

        [Fact]
        public void Statements_V020_AreSql2012SafeAndIndexFriendly()
        {
            SqlServerOutboxStatements statements = CreateStore().Statements;

            Assert.Contains(
                "CREATE NONCLUSTERED INDEX [IX_OutboxMessages_Succeeded_ProcessedUtc] ON [dbo].[OutboxMessages] (ProcessedUtc, Id) WHERE Status = 3",
                statements.EnsureOutboxSchema,
                StringComparison.Ordinal);
            Assert.Contains("IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'IX_OutboxMessages_Succeeded_ProcessedUtc'", statements.EnsureOutboxSchema, StringComparison.Ordinal);
            Assert.Equal(
                "DELETE TOP (@BatchSize) FROM [dbo].[OutboxMessages]\nWHERE Status = 3 AND ProcessedUtc < @OlderThanUtc;",
                statements.PruneSucceeded);

            string insert = statements.GetEnqueueBatch(2);
            Assert.Contains("DECLARE @ids TABLE (Id BIGINT NOT NULL, MessageId UNIQUEIDENTIFIER NOT NULL);", insert, StringComparison.Ordinal);
            Assert.Contains("OUTPUT INSERTED.Id, INSERTED.MessageId INTO @ids (Id, MessageId)", insert, StringComparison.Ordinal);
            Assert.Contains("@MessageId1", insert, StringComparison.Ordinal);
            Assert.DoesNotContain("@MessageId2", insert, StringComparison.Ordinal);
            Assert.EndsWith("SELECT Id, MessageId FROM @ids;", insert, StringComparison.Ordinal);
            Assert.Same(insert, statements.GetEnqueueBatch(2));

            string extend = statements.GetExtendLeaseBatch(3);
            Assert.Contains("OUTPUT INSERTED.Id", extend, StringComparison.Ordinal);
            Assert.Contains("WHERE Id IN (@Id0, @Id1, @Id2) AND Status = 1 AND LockedBy = @WorkerId AND LockedUntilUtc > @UtcNow;", extend, StringComparison.Ordinal);

            Assert.Contains("COUNT_BIG(*)", statements.QueueMetrics, StringComparison.Ordinal);
            Assert.Contains("MIN(NextAttemptUtc) FROM [dbo].[OutboxMessages] WHERE Status IN (0, 2)", statements.QueueMetrics, StringComparison.Ordinal);

            Assert.Throws<ArgumentOutOfRangeException>(() => statements.GetEnqueueBatch(0));
            Assert.Throws<ArgumentOutOfRangeException>(() => statements.GetEnqueueBatch(SqlServerOutboxStatements.MaxEnqueueBatchRows + 1));
            Assert.Throws<ArgumentOutOfRangeException>(() => statements.GetExtendLeaseBatch(SqlServerOutboxStatements.MaxExtendLeaseBatchIds + 1));
        }

        private static DataTable IdTable(params long[] ids)
        {
            DataTable table = new DataTable();
            table.Columns.Add("Id", typeof(long));
            foreach (long id in ids)
            {
                table.Rows.Add(id);
            }

            return table;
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
    }
}
