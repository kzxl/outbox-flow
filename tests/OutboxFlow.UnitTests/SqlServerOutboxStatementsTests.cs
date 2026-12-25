using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.RegularExpressions;
using OutboxFlow.SqlServer;

namespace OutboxFlow.UnitTests
{
    public sealed class SqlServerOutboxStatementsTests
    {
        private static readonly SqlServerOutboxStatements Statements = new SqlServerOutboxStatements(new SqlServerOutboxOptions
        {
            ConnectionString = "Server=unused",
        });

        public static IEnumerable<object[]> AllStatements() =>
            Statements.EnumerateAll().Select(pair => new object[] { pair.Key });

        [Theory]
        [MemberData(nameof(AllStatements))]
        public void Statement_ContainsNoSqlServer2016OrLaterSyntax(string name)
        {
            string sql = Statements.EnumerateAll().Single(pair => pair.Key == name).Value;

            Assert.DoesNotMatch(new Regex(@"CREATE\s+OR\s+ALTER", RegexOptions.IgnoreCase), sql);
            Assert.DoesNotMatch(new Regex(@"DROP\s+\w+\s+IF\s+EXISTS", RegexOptions.IgnoreCase), sql);
            Assert.DoesNotMatch(new Regex(@"(?<![A-Za-z_])TRIM\s*\(", RegexOptions.IgnoreCase), sql);
            Assert.DoesNotMatch(new Regex(@"STRING_AGG", RegexOptions.IgnoreCase), sql);
            Assert.DoesNotMatch(new Regex(@"OPENJSON|JSON_VALUE|JSON_QUERY|STRING_SPLIT|CONCAT_WS", RegexOptions.IgnoreCase), sql);
        }

        [Fact]
        public void ClaimBatch_UsesLockingCteWithClaimPredicatesAndOrdering()
        {
            string sql = Statements.ClaimBatch;

            Assert.Contains("WITH (UPDLOCK, READPAST, ROWLOCK)", sql, StringComparison.Ordinal);
            Assert.Contains("TOP (@BatchSize)", sql, StringComparison.Ordinal);
            Assert.Contains("Status IN (0, 2)", sql, StringComparison.Ordinal);
            Assert.Contains("NextAttemptUtc <= @UtcNow", sql, StringComparison.Ordinal);
            Assert.Contains("(ScheduledUtc IS NULL OR ScheduledUtc <= @UtcNow)", sql, StringComparison.Ordinal);
            Assert.Contains("(LockedUntilUtc IS NULL OR LockedUntilUtc < @UtcNow)", sql, StringComparison.Ordinal);
            Assert.Contains("ORDER BY NextAttemptUtc ASC, Id ASC", sql, StringComparison.Ordinal);
            Assert.Contains("UPDATE due", sql, StringComparison.Ordinal);
            Assert.Contains("LockedBy = @WorkerId", sql, StringComparison.Ordinal);
            Assert.Contains("AttemptCount = AttemptCount + 1", sql, StringComparison.Ordinal);
            Assert.Contains("OUTPUT INSERTED.Id", sql, StringComparison.Ordinal);
        }

        [Theory]
        [InlineData(nameof(SqlServerOutboxStatements.MarkSucceeded))]
        [InlineData(nameof(SqlServerOutboxStatements.MarkFailed))]
        [InlineData(nameof(SqlServerOutboxStatements.MoveToDeadLetter))]
        [InlineData(nameof(SqlServerOutboxStatements.ExtendLease))]
        public void LeaseSensitiveStatements_CheckOwnership(string name)
        {
            string sql = Statements.EnumerateAll().Single(pair => pair.Key == name).Value;

            Assert.Contains("WHERE Id = @Id AND Status = 1 AND LockedBy = @WorkerId AND LockedUntilUtc > @UtcNow", sql, StringComparison.Ordinal);
        }

        [Fact]
        public void Schema_IsIdempotentAndCreatesCompositeIndexes()
        {
            string outbox = Statements.EnsureOutboxSchema;
            string inbox = Statements.EnsureInboxSchema;

            Assert.Contains("IF OBJECT_ID(N'[dbo].[OutboxMessages]', N'U') IS NULL", outbox, StringComparison.Ordinal);
            Assert.Contains("IF OBJECT_ID(N'[dbo].[OutboxDeadLetters]', N'U') IS NULL", outbox, StringComparison.Ordinal);
            Assert.Contains("ON [dbo].[OutboxMessages] (NextAttemptUtc ASC, Id ASC) INCLUDE (ScheduledUtc, LockedUntilUtc) WHERE Status IN (0, 2)", outbox, StringComparison.Ordinal);
            Assert.Contains("ON [dbo].[OutboxMessages] (Status, LockedUntilUtc)", outbox, StringComparison.Ordinal);
            Assert.Contains("IF NOT EXISTS (SELECT 1 FROM sys.indexes", outbox, StringComparison.Ordinal);
            Assert.Contains("IF OBJECT_ID(N'[dbo].[InboxProcessed]', N'U') IS NULL", inbox, StringComparison.Ordinal);
            Assert.Contains("PRIMARY KEY CLUSTERED (ConsumerName, IdempotencyKey)", inbox, StringComparison.Ordinal);
            Assert.Contains("ProcessedUtc DATETIME2(7) NOT NULL", inbox, StringComparison.Ordinal);
            Assert.DoesNotContain("CREATE SCHEMA", outbox.Replace("EXEC(N'CREATE SCHEMA", string.Empty, StringComparison.Ordinal), StringComparison.Ordinal);
        }

        [Fact]
        public void Statements_HonorSchemaPrefixAndTableNames()
        {
            SqlServerOutboxStatements statements = new SqlServerOutboxStatements(new SqlServerOutboxOptions
            {
                ConnectionString = "Server=unused",
                SchemaName = "relay",
                TablePrefix = "app_",
                OutboxTableName = "Messages",
                DeadLetterTableName = "Dead",
                InboxTableName = "Seen",
            });

            Assert.Equal("[relay].[app_Messages]", statements.OutboxTable);
            Assert.Equal("[relay].[app_Dead]", statements.DeadLetterTable);
            Assert.Equal("[relay].[app_Seen]", statements.InboxTable);
            Assert.Contains("FROM [relay].[app_Messages] WITH (UPDLOCK, READPAST, ROWLOCK)", statements.ClaimBatch, StringComparison.Ordinal);
            Assert.Contains("IF SCHEMA_ID(N'relay') IS NULL", statements.EnsureOutboxSchema, StringComparison.Ordinal);
        }

        [Theory]
        [InlineData("dbo]; DROP TABLE x; --", "", "OutboxMessages")]
        [InlineData("dbo", "pre fix", "OutboxMessages")]
        [InlineData("dbo", "", "Outbox'Messages")]
        [InlineData("", "", "OutboxMessages")]
        public void InvalidIdentifiers_AreRejected(string schema, string prefix, string table)
        {
            Assert.Throws<ArgumentException>(() => new SqlServerOutboxStatements(new SqlServerOutboxOptions
            {
                ConnectionString = "Server=unused",
                SchemaName = schema,
                TablePrefix = prefix,
                OutboxTableName = table,
            }));
        }

        [Fact]
        public void DeadLetterStatements_UseSql2012PagingAndTransactionalReplay()
        {
            Assert.Contains("OFFSET @Skip ROWS FETCH NEXT @Take ROWS ONLY", Statements.ListDeadLetters, StringComparison.Ordinal);
            Assert.Contains("ORDER BY DeadLetteredUtc DESC, Id DESC", Statements.ListDeadLetters, StringComparison.Ordinal);
            Assert.Contains("LTRIM(RTRIM(@Topic))", Statements.ReplayAllDeadLetters, StringComparison.Ordinal);
            Assert.Contains("d.Id = @DeadLetterId", Statements.ReplayDeadLetter, StringComparison.Ordinal);
            Assert.Contains("d.ReplayedUtc IS NULL", Statements.ReplayDeadLetter, StringComparison.Ordinal);
            Assert.Contains("OUTPUT DELETED.OutboxMessageId", Statements.PurgeDeadLetters, StringComparison.Ordinal);
            Assert.Contains("INTO [dbo].[OutboxDeadLetters]", Statements.MoveToDeadLetter, StringComparison.Ordinal);
            Assert.Contains("WHERE Status = 1 AND (LockedUntilUtc IS NULL OR LockedUntilUtc <= @UtcNow)", Statements.ReclaimExpiredLeases, StringComparison.Ordinal);
            Assert.Contains("SET Status = 2", Statements.ReclaimExpiredLeases, StringComparison.Ordinal);
        }
    }
}
