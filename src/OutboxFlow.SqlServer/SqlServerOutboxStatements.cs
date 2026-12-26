using System;
using System.Collections.Generic;
using System.Globalization;
using System.Text;

namespace OutboxFlow.SqlServer
{
    /// <summary>
    /// Builds the DDL and DML statements used by <see cref="SqlServerOutboxStore"/> and <see cref="SqlServerInboxStore"/>.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Every statement targets SQL Server 2012 or later: schema objects are created behind <c>IF OBJECT_ID(...) IS NULL</c>
    /// guards, claiming uses a <c>WITH (UPDLOCK, READPAST, ROWLOCK)</c> common table expression combined with
    /// <c>UPDATE ... OUTPUT INSERTED</c>, and paging uses <c>OFFSET ... FETCH</c>. Syntax introduced in SQL Server 2016
    /// or later (<c>CREATE OR ALTER</c>, <c>DROP ... IF EXISTS</c>, <c>TRIM</c>, <c>STRING_AGG</c>, <c>OPENJSON</c>) is
    /// never emitted.
    /// </para>
    /// <para>The statements are exposed so that their text can be inspected, reviewed, or executed by migration tooling.</para>
    /// </remarks>
    public sealed class SqlServerOutboxStatements
    {
        /// <summary>Maximum stored length of error and dead-letter reason texts.</summary>
        public const int MaxErrorLength = 4000;

        /// <summary>
        /// Maximum number of rows inserted by one multi-row batch enqueue statement. With ten parameters per row this keeps
        /// every command far below the SQL Server limit of 2,100 parameters and 1,000 row value expressions.
        /// </summary>
        public const int MaxEnqueueBatchRows = 100;

        /// <summary>Maximum number of identifiers renewed by one batch lease extension statement.</summary>
        public const int MaxExtendLeaseBatchIds = 500;

        /// <summary>Number of parameters bound per row by <see cref="GetEnqueueBatch(int)"/>.</summary>
        internal const int EnqueueBatchParametersPerRow = 10;

        private readonly string?[] _enqueueBatchCache = new string?[MaxEnqueueBatchRows + 1];
        private readonly string?[] _extendLeaseBatchCache = new string?[MaxExtendLeaseBatchIds + 1];

        private const string OutboxInsertColumns =
            "MessageId, TenantId, Topic, PayloadJson, HeadersJson, IdempotencyKey, CorrelationId, Status, AttemptCount, "
            + "MaxAttempts, CreatedUtc, ScheduledUtc, NextAttemptUtc, LockedBy, LockedUntilUtc, ProcessedUtc, LastError";

        private const string OutboxSelectColumns = "Id, " + OutboxInsertColumns;

        private const string DeadLetterColumns =
            "Id, OutboxMessageId, MessageId, TenantId, Topic, PayloadJson, HeadersJson, IdempotencyKey, CorrelationId, "
            + "AttemptCount, MaxAttempts, CreatedUtc, LastError, Reason, DeadLetteredUtc, ReplayedUtc";

        /// <summary>Initializes a new instance.</summary>
        /// <param name="options">Store options; validated on construction.</param>
        public SqlServerOutboxStatements(SqlServerOutboxOptions options)
        {
            if (options is null)
            {
                throw new ArgumentNullException(nameof(options));
            }

            SqlIdentifier.Validate(options.SchemaName, nameof(options.SchemaName), allowEmpty: false);
            SqlIdentifier.Validate(options.TablePrefix, nameof(options.TablePrefix), allowEmpty: true);
            SqlIdentifier.Validate(options.OutboxTableName, nameof(options.OutboxTableName), allowEmpty: false);
            SqlIdentifier.Validate(options.DeadLetterTableName, nameof(options.DeadLetterTableName), allowEmpty: false);
            SqlIdentifier.Validate(options.InboxTableName, nameof(options.InboxTableName), allowEmpty: false);

            string outboxName = options.TablePrefix + options.OutboxTableName;
            string deadLetterName = options.TablePrefix + options.DeadLetterTableName;
            string inboxName = options.TablePrefix + options.InboxTableName;
            SqlIdentifier.Validate(outboxName, nameof(options.OutboxTableName), allowEmpty: false);
            SqlIdentifier.Validate(deadLetterName, nameof(options.DeadLetterTableName), allowEmpty: false);
            SqlIdentifier.Validate(inboxName, nameof(options.InboxTableName), allowEmpty: false);

            SchemaName = options.SchemaName;
            OutboxTable = Qualify(options.SchemaName, outboxName);
            DeadLetterTable = Qualify(options.SchemaName, deadLetterName);
            InboxTable = Qualify(options.SchemaName, inboxName);

            string ensureSchema = BuildEnsureSchemaObject(options.SchemaName);
            EnsureOutboxSchema = ensureSchema + BuildOutboxDdl(outboxName) + BuildDeadLetterDdl(deadLetterName);
            EnsureInboxSchema = ensureSchema + BuildInboxDdl(inboxName);

            Enqueue = BuildEnqueue();
            ClaimBatch = BuildClaimBatch();
            MarkSucceeded = BuildMarkSucceeded();
            MarkFailed = BuildMarkFailed();
            MoveToDeadLetter = BuildMoveToDeadLetter();
            ExtendLease = BuildExtendLease();
            ReclaimExpiredLeases = BuildReclaimExpiredLeases();
            ListDeadLetters = BuildListDeadLetters();
            ReplayDeadLetter = BuildReplay("d.Id = @DeadLetterId");
            ReplayAllDeadLetters = BuildReplay("(@Topic IS NULL OR UPPER(d.Topic) = UPPER(LTRIM(RTRIM(@Topic))))");
            PurgeDeadLetters = BuildPurge();
            InboxTryAcquire = BuildInboxTryAcquire();
            InboxSelectOwner = BuildInboxSelectOwner();
            InboxPrune = "DELETE FROM " + InboxTable + " WHERE ProcessedUtc < @OlderThanUtc;";
            PruneSucceeded = BuildPruneSucceeded();
            QueueMetrics = BuildQueueMetrics();
        }

        /// <summary>
        /// Gets the statement deleting one chunk of at most <c>@BatchSize</c> succeeded messages processed before
        /// <c>@OlderThanUtc</c>. It is executed repeatedly, each execution committing on its own.
        /// </summary>
        public string PruneSucceeded { get; }

        /// <summary>Gets the statement reading pending, retry-scheduled, and dead-lettered counts and the oldest eligibility time.</summary>
        public string QueueMetrics { get; }

        /// <summary>
        /// Gets the multi-row insert of <paramref name="rowCount"/> messages. Generated identities are captured with
        /// <c>OUTPUT INSERTED.Id, INSERTED.MessageId INTO @ids</c> and returned as <c>(Id, MessageId)</c> rows in no particular
        /// order, so callers must correlate them by <c>MessageId</c>. Row <c>i</c> binds the parameters <c>@MessageId{i}</c>,
        /// <c>@TenantId{i}</c>, <c>@Topic{i}</c>, <c>@PayloadJson{i}</c>, <c>@HeadersJson{i}</c>, <c>@IdempotencyKey{i}</c>,
        /// <c>@CorrelationId{i}</c>, <c>@MaxAttempts{i}</c>, <c>@ScheduledUtc{i}</c>, and <c>@NextAttemptUtc{i}</c>; all rows share
        /// <c>@CreatedUtc</c>.
        /// </summary>
        /// <param name="rowCount">Number of rows, from 1 to <see cref="MaxEnqueueBatchRows"/>.</param>
        /// <returns>The SQL text.</returns>
        public string GetEnqueueBatch(int rowCount)
        {
            if (rowCount <= 0 || rowCount > MaxEnqueueBatchRows)
            {
                throw new ArgumentOutOfRangeException(nameof(rowCount), rowCount, "Row count must be between 1 and " + MaxEnqueueBatchRows + ".");
            }

            return _enqueueBatchCache[rowCount] ??= BuildEnqueueBatch(rowCount);
        }

        /// <summary>
        /// Gets the statement extending the leases of <paramref name="idCount"/> owned messages
        /// (<c>@Id0</c> … <c>@Id{n-1}</c>) and returning the identifiers that were extended.
        /// </summary>
        /// <param name="idCount">Number of identifiers, from 1 to <see cref="MaxExtendLeaseBatchIds"/>.</param>
        /// <returns>The SQL text.</returns>
        public string GetExtendLeaseBatch(int idCount)
        {
            if (idCount <= 0 || idCount > MaxExtendLeaseBatchIds)
            {
                throw new ArgumentOutOfRangeException(nameof(idCount), idCount, "Identifier count must be between 1 and " + MaxExtendLeaseBatchIds + ".");
            }

            return _extendLeaseBatchCache[idCount] ??= BuildExtendLeaseBatch(idCount);
        }

        /// <summary>Gets the unquoted schema name.</summary>
        public string SchemaName { get; }

        /// <summary>Gets the bracket-quoted, schema-qualified outbox table name.</summary>
        public string OutboxTable { get; }

        /// <summary>Gets the bracket-quoted, schema-qualified dead-letter table name.</summary>
        public string DeadLetterTable { get; }

        /// <summary>Gets the bracket-quoted, schema-qualified inbox table name.</summary>
        public string InboxTable { get; }

        /// <summary>Gets the idempotent DDL creating the schema, outbox table, dead-letter table, and their indexes.</summary>
        public string EnsureOutboxSchema { get; }

        /// <summary>Gets the idempotent DDL creating the schema, inbox table, and its indexes.</summary>
        public string EnsureInboxSchema { get; }

        /// <summary>Gets the statement inserting one message and returning its identity.</summary>
        public string Enqueue { get; }

        /// <summary>Gets the statement atomically claiming a batch of due messages.</summary>
        public string ClaimBatch { get; }

        /// <summary>Gets the statement acknowledging an owned message.</summary>
        public string MarkSucceeded { get; }

        /// <summary>Gets the statement scheduling a retry of an owned message.</summary>
        public string MarkFailed { get; }

        /// <summary>Gets the statement moving an owned message to the dead-letter table.</summary>
        public string MoveToDeadLetter { get; }

        /// <summary>Gets the statement extending an owned lease.</summary>
        public string ExtendLease { get; }

        /// <summary>Gets the statement resetting messages with expired leases.</summary>
        public string ReclaimExpiredLeases { get; }

        /// <summary>Gets the statement listing dead-letter entries, most recent first.</summary>
        public string ListDeadLetters { get; }

        /// <summary>Gets the statement replaying a single dead-letter entry.</summary>
        public string ReplayDeadLetter { get; }

        /// <summary>Gets the statement replaying every dead-letter entry not yet replayed, optionally filtered by topic.</summary>
        public string ReplayAllDeadLetters { get; }

        /// <summary>Gets the statement purging dead-letter entries and their dead-lettered originating messages.</summary>
        public string PurgeDeadLetters { get; }

        /// <summary>Gets the statement inserting an inbox record when absent and returning the owning message identifier.</summary>
        public string InboxTryAcquire { get; }

        /// <summary>Gets the statement returning the owning message identifier of an inbox record.</summary>
        public string InboxSelectOwner { get; }

        /// <summary>Gets the statement deleting inbox records older than a cutoff.</summary>
        public string InboxPrune { get; }

        /// <summary>Enumerates every statement together with a descriptive name.</summary>
        /// <returns>Pairs of statement name and SQL text.</returns>
        public IEnumerable<KeyValuePair<string, string>> EnumerateAll()
        {
            yield return Pair(nameof(EnsureOutboxSchema), EnsureOutboxSchema);
            yield return Pair(nameof(EnsureInboxSchema), EnsureInboxSchema);
            yield return Pair(nameof(Enqueue), Enqueue);
            yield return Pair(nameof(ClaimBatch), ClaimBatch);
            yield return Pair(nameof(MarkSucceeded), MarkSucceeded);
            yield return Pair(nameof(MarkFailed), MarkFailed);
            yield return Pair(nameof(MoveToDeadLetter), MoveToDeadLetter);
            yield return Pair(nameof(ExtendLease), ExtendLease);
            yield return Pair(nameof(ReclaimExpiredLeases), ReclaimExpiredLeases);
            yield return Pair(nameof(ListDeadLetters), ListDeadLetters);
            yield return Pair(nameof(ReplayDeadLetter), ReplayDeadLetter);
            yield return Pair(nameof(ReplayAllDeadLetters), ReplayAllDeadLetters);
            yield return Pair(nameof(PurgeDeadLetters), PurgeDeadLetters);
            yield return Pair(nameof(InboxTryAcquire), InboxTryAcquire);
            yield return Pair(nameof(InboxSelectOwner), InboxSelectOwner);
            yield return Pair(nameof(InboxPrune), InboxPrune);
            yield return Pair(nameof(PruneSucceeded), PruneSucceeded);
            yield return Pair(nameof(QueueMetrics), QueueMetrics);
            yield return Pair("EnqueueBatch", GetEnqueueBatch(2));
            yield return Pair("ExtendLeaseBatch", GetExtendLeaseBatch(2));
        }

        private static KeyValuePair<string, string> Pair(string name, string sql) => new KeyValuePair<string, string>(name, sql);

        private static string Qualify(string schema, string table) => SqlIdentifier.Quote(schema) + "." + SqlIdentifier.Quote(table);

        private static string ObjectLiteral(string qualifiedName) => SqlIdentifier.Literal(qualifiedName);

        private static string BuildEnsureSchemaObject(string schema) =>
            "IF SCHEMA_ID(" + SqlIdentifier.Literal(schema) + ") IS NULL\n"
            + "    EXEC(" + SqlIdentifier.Literal("CREATE SCHEMA " + SqlIdentifier.Quote(schema)) + ");\n";

        private static string BuildIndex(string qualifiedTable, string indexName, string definition)
        {
            SqlIdentifier.Validate(indexName, nameof(indexName), allowEmpty: false);
            return "IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = " + SqlIdentifier.Literal(indexName)
                + " AND object_id = OBJECT_ID(" + ObjectLiteral(qualifiedTable) + "))\n"
                + "    CREATE " + definition.Replace("{index}", SqlIdentifier.Quote(indexName)).Replace("{table}", qualifiedTable) + ";\n";
        }

        private string BuildOutboxDdl(string tableName)
        {
            string table = OutboxTable;
            return
                "IF OBJECT_ID(" + ObjectLiteral(table) + ", N'U') IS NULL\n"
                + "BEGIN\n"
                + "    CREATE TABLE " + table + " (\n"
                + "        Id BIGINT IDENTITY(1,1) NOT NULL,\n"
                + "        MessageId UNIQUEIDENTIFIER NOT NULL,\n"
                + "        TenantId NVARCHAR(128) NULL,\n"
                + "        Topic NVARCHAR(256) NOT NULL,\n"
                + "        PayloadJson NVARCHAR(MAX) NOT NULL,\n"
                + "        HeadersJson NVARCHAR(MAX) NULL,\n"
                + "        IdempotencyKey NVARCHAR(250) NULL,\n"
                + "        CorrelationId NVARCHAR(128) NULL,\n"
                + "        Status INT NOT NULL,\n"
                + "        AttemptCount INT NOT NULL,\n"
                + "        MaxAttempts INT NOT NULL,\n"
                + "        CreatedUtc DATETIME2(7) NOT NULL,\n"
                + "        ScheduledUtc DATETIME2(7) NULL,\n"
                + "        NextAttemptUtc DATETIME2(7) NOT NULL,\n"
                + "        LockedBy NVARCHAR(200) NULL,\n"
                + "        LockedUntilUtc DATETIME2(7) NULL,\n"
                + "        ProcessedUtc DATETIME2(7) NULL,\n"
                + "        LastError NVARCHAR(4000) NULL,\n"
                + "        CONSTRAINT " + SqlIdentifier.Quote("PK_" + tableName) + " PRIMARY KEY CLUSTERED (Id)\n"
                + "    );\n"
                + "END;\n"
                + BuildIndex(table, "IX_" + tableName + "_Claim",
                    "NONCLUSTERED INDEX {index} ON {table} (NextAttemptUtc ASC, Id ASC) INCLUDE (ScheduledUtc, LockedUntilUtc) WHERE Status IN (0, 2)")
                + BuildIndex(table, "IX_" + tableName + "_Lease",
                    "NONCLUSTERED INDEX {index} ON {table} (Status, LockedUntilUtc) INCLUDE (LockedBy)")
                + BuildIndex(table, "UX_" + tableName + "_MessageId",
                    "UNIQUE NONCLUSTERED INDEX {index} ON {table} (MessageId)")
                + BuildIndex(table, "IX_" + tableName + "_Succeeded_ProcessedUtc",
                    "NONCLUSTERED INDEX {index} ON {table} (ProcessedUtc, Id) WHERE Status = 3");
        }

        private string BuildDeadLetterDdl(string tableName)
        {
            string table = DeadLetterTable;
            return
                "IF OBJECT_ID(" + ObjectLiteral(table) + ", N'U') IS NULL\n"
                + "BEGIN\n"
                + "    CREATE TABLE " + table + " (\n"
                + "        Id BIGINT IDENTITY(1,1) NOT NULL,\n"
                + "        OutboxMessageId BIGINT NOT NULL,\n"
                + "        MessageId UNIQUEIDENTIFIER NOT NULL,\n"
                + "        TenantId NVARCHAR(128) NULL,\n"
                + "        Topic NVARCHAR(256) NOT NULL,\n"
                + "        PayloadJson NVARCHAR(MAX) NOT NULL,\n"
                + "        HeadersJson NVARCHAR(MAX) NULL,\n"
                + "        IdempotencyKey NVARCHAR(250) NULL,\n"
                + "        CorrelationId NVARCHAR(128) NULL,\n"
                + "        AttemptCount INT NOT NULL,\n"
                + "        MaxAttempts INT NOT NULL,\n"
                + "        CreatedUtc DATETIME2(7) NOT NULL,\n"
                + "        LastError NVARCHAR(4000) NULL,\n"
                + "        Reason NVARCHAR(4000) NOT NULL,\n"
                + "        DeadLetteredUtc DATETIME2(7) NOT NULL,\n"
                + "        ReplayedUtc DATETIME2(7) NULL,\n"
                + "        CONSTRAINT " + SqlIdentifier.Quote("PK_" + tableName) + " PRIMARY KEY CLUSTERED (Id)\n"
                + "    );\n"
                + "END;\n"
                + BuildIndex(table, "IX_" + tableName + "_DeadLetteredUtc",
                    "NONCLUSTERED INDEX {index} ON {table} (DeadLetteredUtc DESC, Id DESC) INCLUDE (Topic, ReplayedUtc)")
                + BuildIndex(table, "IX_" + tableName + "_Topic_ReplayedUtc",
                    "NONCLUSTERED INDEX {index} ON {table} (Topic, ReplayedUtc) INCLUDE (OutboxMessageId)")
                + BuildIndex(table, "IX_" + tableName + "_OutboxMessageId",
                    "NONCLUSTERED INDEX {index} ON {table} (OutboxMessageId)");
        }

        private string BuildInboxDdl(string tableName)
        {
            string table = InboxTable;

            // Key widths keep the clustered key under the 900-byte limit of SQL Server 2012.
            return
                "IF OBJECT_ID(" + ObjectLiteral(table) + ", N'U') IS NULL\n"
                + "BEGIN\n"
                + "    CREATE TABLE " + table + " (\n"
                + "        ConsumerName NVARCHAR(150) NOT NULL,\n"
                + "        IdempotencyKey NVARCHAR(250) NOT NULL,\n"
                + "        MessageId UNIQUEIDENTIFIER NOT NULL,\n"
                + "        ProcessedUtc DATETIME2(7) NOT NULL,\n"
                + "        CONSTRAINT " + SqlIdentifier.Quote("PK_" + tableName) + " PRIMARY KEY CLUSTERED (ConsumerName, IdempotencyKey)\n"
                + "    );\n"
                + "END;\n"
                + BuildIndex(table, "IX_" + tableName + "_ProcessedUtc",
                    "NONCLUSTERED INDEX {index} ON {table} (ProcessedUtc)");
        }

        private string BuildEnqueue() =>
            "INSERT INTO " + OutboxTable + " (" + OutboxInsertColumns + ")\n"
            + "VALUES (@MessageId, @TenantId, @Topic, @PayloadJson, @HeadersJson, @IdempotencyKey, @CorrelationId, @Status, 0, "
            + "@MaxAttempts, @CreatedUtc, @ScheduledUtc, @NextAttemptUtc, NULL, NULL, NULL, NULL);\n"
            + "SELECT CAST(SCOPE_IDENTITY() AS BIGINT);";

        private string BuildEnqueueBatch(int rowCount)
        {
            StringBuilder sql = new StringBuilder(512 + (rowCount * 220));
            sql.Append("SET NOCOUNT ON;\n")
                .Append("DECLARE @ids TABLE (Id BIGINT NOT NULL, MessageId UNIQUEIDENTIFIER NOT NULL);\n")
                .Append("INSERT INTO ").Append(OutboxTable).Append(" (").Append(OutboxInsertColumns).Append(")\n")
                .Append("OUTPUT INSERTED.Id, INSERTED.MessageId INTO @ids (Id, MessageId)\n")
                .Append("VALUES\n");
            for (int i = 0; i < rowCount; i++)
            {
                string n = i.ToString(CultureInfo.InvariantCulture);
                sql.Append(i == 0 ? "    (" : ",\n    (")
                    .Append("@MessageId").Append(n)
                    .Append(", @TenantId").Append(n)
                    .Append(", @Topic").Append(n)
                    .Append(", @PayloadJson").Append(n)
                    .Append(", @HeadersJson").Append(n)
                    .Append(", @IdempotencyKey").Append(n)
                    .Append(", @CorrelationId").Append(n)
                    .Append(", 0, 0, @MaxAttempts").Append(n)
                    .Append(", @CreatedUtc, @ScheduledUtc").Append(n)
                    .Append(", @NextAttemptUtc").Append(n)
                    .Append(", NULL, NULL, NULL, NULL)");
            }

            sql.Append(";\nSELECT Id, MessageId FROM @ids;");
            return sql.ToString();
        }

        private string BuildExtendLeaseBatch(int idCount)
        {
            StringBuilder sql = new StringBuilder(256 + (idCount * 8));
            sql.Append("UPDATE ").Append(OutboxTable).Append('\n')
                .Append("SET LockedUntilUtc = @LockedUntilUtc\n")
                .Append("OUTPUT INSERTED.Id\n")
                .Append("WHERE Id IN (");
            for (int i = 0; i < idCount; i++)
            {
                if (i > 0)
                {
                    sql.Append(", ");
                }

                sql.Append("@Id").Append(i.ToString(CultureInfo.InvariantCulture));
            }

            sql.Append(") AND Status = 1 AND LockedBy = @WorkerId AND LockedUntilUtc > @UtcNow;");
            return sql.ToString();
        }

        private string BuildPruneSucceeded() =>
            "DELETE TOP (@BatchSize) FROM " + OutboxTable + "\n"
            + "WHERE Status = 3 AND ProcessedUtc < @OlderThanUtc;";

        private string BuildQueueMetrics() =>
            "SELECT\n"
            + "    (SELECT COUNT_BIG(*) FROM " + OutboxTable + " WHERE Status = 0) AS PendingCount,\n"
            + "    (SELECT COUNT_BIG(*) FROM " + OutboxTable + " WHERE Status = 2) AS RetryScheduledCount,\n"
            + "    (SELECT COUNT_BIG(*) FROM " + OutboxTable + " WHERE Status = 4) AS DeadLetterCount,\n"
            + "    (SELECT MIN(NextAttemptUtc) FROM " + OutboxTable + " WHERE Status IN (0, 2)) AS OldestPendingUtc;";

        private string BuildClaimBatch() =>
            ";WITH due AS (\n"
            + "    SELECT TOP (@BatchSize) " + OutboxSelectColumns + "\n"
            + "    FROM " + OutboxTable + " WITH (UPDLOCK, READPAST, ROWLOCK)\n"
            + "    WHERE Status IN (0, 2)\n"
            + "      AND NextAttemptUtc <= @UtcNow\n"
            + "      AND (ScheduledUtc IS NULL OR ScheduledUtc <= @UtcNow)\n"
            + "      AND (LockedUntilUtc IS NULL OR LockedUntilUtc < @UtcNow)\n"
            + "    ORDER BY NextAttemptUtc ASC, Id ASC\n"
            + ")\n"
            + "UPDATE due\n"
            + "SET Status = 1, LockedBy = @WorkerId, LockedUntilUtc = @LockedUntilUtc, AttemptCount = AttemptCount + 1\n"
            + "OUTPUT " + Prefix("INSERTED.", OutboxSelectColumns) + ";";

        private static string OwnedPredicate() =>
            "WHERE Id = @Id AND Status = 1 AND LockedBy = @WorkerId AND LockedUntilUtc > @UtcNow;";

        private string BuildMarkSucceeded() =>
            "UPDATE " + OutboxTable + "\n"
            + "SET Status = 3, ProcessedUtc = @UtcNow, LockedBy = NULL, LockedUntilUtc = NULL\n"
            + OwnedPredicate();

        private string BuildMarkFailed() =>
            "UPDATE " + OutboxTable + "\n"
            + "SET Status = 2, NextAttemptUtc = @NextAttemptUtc, LastError = @Error, LockedBy = NULL, LockedUntilUtc = NULL\n"
            + OwnedPredicate();

        private string BuildMoveToDeadLetter() =>
            "UPDATE " + OutboxTable + "\n"
            + "SET Status = 4, ProcessedUtc = @UtcNow, LastError = @Reason, LockedBy = NULL, LockedUntilUtc = NULL\n"
            + "OUTPUT INSERTED.Id, INSERTED.MessageId, INSERTED.TenantId, INSERTED.Topic, INSERTED.PayloadJson, INSERTED.HeadersJson, "
            + "INSERTED.IdempotencyKey, INSERTED.CorrelationId, INSERTED.AttemptCount, INSERTED.MaxAttempts, INSERTED.CreatedUtc, "
            + "DELETED.LastError, @Reason, @UtcNow\n"
            + "INTO " + DeadLetterTable + " (OutboxMessageId, MessageId, TenantId, Topic, PayloadJson, HeadersJson, IdempotencyKey, "
            + "CorrelationId, AttemptCount, MaxAttempts, CreatedUtc, LastError, Reason, DeadLetteredUtc)\n"
            + OwnedPredicate();

        private string BuildExtendLease() =>
            "UPDATE " + OutboxTable + "\n"
            + "SET LockedUntilUtc = @LockedUntilUtc\n"
            + OwnedPredicate();

        private string BuildReclaimExpiredLeases() =>
            "UPDATE " + OutboxTable + "\n"
            + "SET Status = 2, NextAttemptUtc = @UtcNow,\n"
            + "    LastError = LEFT(N'Lease held by ''' + ISNULL(LockedBy, N'') + N''' expired before completion.', 4000),\n"
            + "    LockedBy = NULL, LockedUntilUtc = NULL\n"
            + "WHERE Status = 1 AND (LockedUntilUtc IS NULL OR LockedUntilUtc <= @UtcNow);";

        private string BuildListDeadLetters() =>
            "SELECT " + DeadLetterColumns + "\n"
            + "FROM " + DeadLetterTable + "\n"
            + "WHERE (@Topic IS NULL OR UPPER(Topic) = UPPER(LTRIM(RTRIM(@Topic))))\n"
            + "ORDER BY DeadLetteredUtc DESC, Id DESC\n"
            + "OFFSET @Skip ROWS FETCH NEXT @Take ROWS ONLY;";

        private string BuildReplay(string filter) =>
            "SET NOCOUNT ON;\n"
            + "DECLARE @Replayed TABLE (DeadLetterId BIGINT NOT NULL PRIMARY KEY, OutboxMessageId BIGINT NOT NULL);\n"
            + "UPDATE d\n"
            + "SET d.ReplayedUtc = @UtcNow\n"
            + "OUTPUT INSERTED.Id, INSERTED.OutboxMessageId INTO @Replayed (DeadLetterId, OutboxMessageId)\n"
            + "FROM " + DeadLetterTable + " AS d WITH (UPDLOCK, ROWLOCK)\n"
            + "WHERE d.ReplayedUtc IS NULL\n"
            + "  AND " + filter + "\n"
            + "  AND NOT EXISTS (SELECT 1 FROM " + OutboxTable + " AS m WHERE m.Id = d.OutboxMessageId AND m.Status <> 4);\n"
            + "UPDATE m\n"
            + "SET m.Status = 0, m.AttemptCount = 0, m.NextAttemptUtc = @UtcNow, m.ScheduledUtc = NULL, m.ProcessedUtc = NULL,\n"
            + "    m.LastError = NULL, m.LockedBy = NULL, m.LockedUntilUtc = NULL\n"
            + "FROM " + OutboxTable + " AS m\n"
            + "INNER JOIN @Replayed AS r ON r.OutboxMessageId = m.Id;\n"
            + "INSERT INTO " + OutboxTable + " (" + OutboxInsertColumns + ")\n"
            + "SELECT d.MessageId, d.TenantId, d.Topic, d.PayloadJson, d.HeadersJson, d.IdempotencyKey, d.CorrelationId, 0, 0, "
            + "d.MaxAttempts, d.CreatedUtc, NULL, @UtcNow, NULL, NULL, NULL, NULL\n"
            + "FROM " + DeadLetterTable + " AS d\n"
            + "INNER JOIN @Replayed AS r ON r.DeadLetterId = d.Id\n"
            + "WHERE NOT EXISTS (SELECT 1 FROM " + OutboxTable + " AS m WHERE m.Id = d.OutboxMessageId);\n"
            + "SELECT COUNT(*) FROM @Replayed;";

        private string BuildPurge() =>
            "SET NOCOUNT ON;\n"
            + "DECLARE @Purged TABLE (OutboxMessageId BIGINT NOT NULL);\n"
            + "DELETE d\n"
            + "OUTPUT DELETED.OutboxMessageId INTO @Purged (OutboxMessageId)\n"
            + "FROM " + DeadLetterTable + " AS d\n"
            + "WHERE (@OlderThanUtc IS NULL OR d.DeadLetteredUtc < @OlderThanUtc);\n"
            + "DELETE m\n"
            + "FROM " + OutboxTable + " AS m\n"
            + "WHERE m.Status = 4 AND EXISTS (SELECT 1 FROM @Purged AS p WHERE p.OutboxMessageId = m.Id);\n"
            + "SELECT COUNT(*) FROM @Purged;";

        private string BuildInboxTryAcquire() =>
            "SET NOCOUNT ON;\n"
            + "INSERT INTO " + InboxTable + " (ConsumerName, IdempotencyKey, MessageId, ProcessedUtc)\n"
            + "SELECT @ConsumerName, @IdempotencyKey, @MessageId, @UtcNow\n"
            + "WHERE NOT EXISTS (SELECT 1 FROM " + InboxTable + " WITH (UPDLOCK, HOLDLOCK)\n"
            + "                  WHERE ConsumerName = @ConsumerName AND IdempotencyKey = @IdempotencyKey);\n"
            + BuildInboxSelectOwner();

        private string BuildInboxSelectOwner() =>
            "SELECT MessageId FROM " + InboxTable + " WHERE ConsumerName = @ConsumerName AND IdempotencyKey = @IdempotencyKey;";

        private static string Prefix(string prefix, string columns)
        {
            string[] parts = columns.Split(',');
            for (int i = 0; i < parts.Length; i++)
            {
                parts[i] = prefix + parts[i].Trim();
            }

            return string.Join(", ", parts);
        }
    }
}
