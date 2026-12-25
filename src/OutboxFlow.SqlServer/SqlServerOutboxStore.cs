using System;
using System.Collections.Generic;
using System.Data;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Dapper;
using OutboxFlow.Abstractions;

namespace OutboxFlow.SqlServer
{
    /// <summary>
    /// SQL Server 2012+ implementation of <see cref="IOutboxStore"/> and <see cref="IDeadLetterOperator"/> using Dapper.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Batches are claimed with a single <c>UPDATE</c> over a <c>WITH (UPDLOCK, READPAST, ROWLOCK)</c> common table
    /// expression, so concurrent relays skip each other's rows instead of blocking and never claim the same message.
    /// Lease-sensitive transitions are guarded by <c>Status = Processing</c>, <c>LockedBy = @WorkerId</c>, and an
    /// unexpired lease.
    /// </para>
    /// <para>
    /// When a caller supplies an <see cref="IDbConnection"/> or <see cref="IDbTransaction"/>, the store executes on it
    /// and never commits, rolls back, closes, or disposes it. Otherwise the store opens and disposes its own connection.
    /// </para>
    /// </remarks>
    public sealed class SqlServerOutboxStore : IOutboxStore, IDeadLetterOperator
    {
        private const int TopicSize = 256;
        private const int WorkerIdSize = 200;

        private readonly SqlServerOutboxOptions _options;
        private readonly Func<DateTime> _clock;

        /// <summary>Initializes a new instance.</summary>
        /// <param name="options">Store options; validated on construction.</param>
        public SqlServerOutboxStore(SqlServerOutboxOptions options)
        {
            _options = options ?? throw new ArgumentNullException(nameof(options));
            _options.Validate();
            Statements = new SqlServerOutboxStatements(_options);
            _clock = SqlStoreSupport.CreateClock(_options);
        }

        /// <summary>Gets the SQL statements executed by this store.</summary>
        public SqlServerOutboxStatements Statements { get; }

        /// <inheritdoc />
        public async Task<long> EnqueueAsync(
            OutboxMessage message,
            IDbConnection? connection = null,
            IDbTransaction? transaction = null,
            CancellationToken cancellationToken = default)
        {
            if (message is null)
            {
                throw new ArgumentNullException(nameof(message));
            }

            ValidateMessage(message, nameof(message));
            cancellationToken.ThrowIfCancellationRequested();

            DateTime now = _clock();
            PreparedMessage prepared = Prepare(message, now);
            using (SqlConnectionScope scope = await SqlConnectionScope
                .OpenAsync(_options, connection, transaction, requireTransaction: false, cancellationToken)
                .ConfigureAwait(false))
            {
                long id = await InsertAsync(scope, prepared, cancellationToken).ConfigureAwait(false);
                scope.Complete();
                prepared.ApplyTo(message, id);
                return id;
            }
        }

        /// <inheritdoc />
        public async Task<int> EnqueueBatchAsync(
            IReadOnlyList<OutboxMessage> messages,
            IDbConnection? connection = null,
            IDbTransaction? transaction = null,
            CancellationToken cancellationToken = default)
        {
            if (messages is null)
            {
                throw new ArgumentNullException(nameof(messages));
            }

            for (int i = 0; i < messages.Count; i++)
            {
                OutboxMessage? message = messages[i];
                if (message is null)
                {
                    throw new ArgumentException("Batch must not contain null messages.", nameof(messages));
                }

                ValidateMessage(message, nameof(messages));
            }

            cancellationToken.ThrowIfCancellationRequested();
            if (messages.Count == 0)
            {
                return 0;
            }

            DateTime now = _clock();
            PreparedMessage[] prepared = new PreparedMessage[messages.Count];
            for (int i = 0; i < prepared.Length; i++)
            {
                prepared[i] = Prepare(messages[i], now);
            }

            long[] ids = new long[prepared.Length];
            using (SqlConnectionScope scope = await SqlConnectionScope
                .OpenAsync(_options, connection, transaction, requireTransaction: true, cancellationToken)
                .ConfigureAwait(false))
            {
                for (int i = 0; i < prepared.Length; i++)
                {
                    ids[i] = await InsertAsync(scope, prepared[i], cancellationToken).ConfigureAwait(false);
                }

                scope.Complete();
            }

            for (int i = 0; i < prepared.Length; i++)
            {
                prepared[i].ApplyTo(messages[i], ids[i]);
            }

            return prepared.Length;
        }

        /// <inheritdoc />
        public async Task<IReadOnlyList<OutboxMessage>> ClaimBatchAsync(
            string workerId,
            int batchSize,
            TimeSpan leaseDuration,
            CancellationToken cancellationToken = default)
        {
            ValidateWorkerId(workerId);
            if (batchSize <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(batchSize), batchSize, "Batch size must be greater than zero.");
            }

            if (leaseDuration <= TimeSpan.Zero)
            {
                throw new ArgumentOutOfRangeException(nameof(leaseDuration), leaseDuration, "Lease duration must be greater than zero.");
            }

            cancellationToken.ThrowIfCancellationRequested();
            DateTime now = _clock();

            DynamicParameters parameters = new DynamicParameters();
            SqlStoreSupport.AddString(parameters, "WorkerId", workerId, WorkerIdSize);
            parameters.Add("BatchSize", batchSize, DbType.Int32);
            SqlStoreSupport.AddUtc(parameters, "UtcNow", now);
            SqlStoreSupport.AddUtc(parameters, "LockedUntilUtc", now + leaseDuration);

            using (SqlConnectionScope scope = await OpenAsync(false, cancellationToken).ConfigureAwait(false))
            {
                IEnumerable<OutboxMessage> rows = await scope.Connection
                    .QueryAsync<OutboxMessage>(SqlStoreSupport.Command(Statements.ClaimBatch, parameters, scope, _options, cancellationToken))
                    .ConfigureAwait(false);

                // OUTPUT row order is not guaranteed; restore claim order.
                List<OutboxMessage> claimed = rows
                    .Select(NormalizeMessage)
                    .OrderBy(m => m.NextAttemptUtc)
                    .ThenBy(m => m.Id)
                    .ToList();
                return claimed;
            }
        }

        /// <inheritdoc />
        public Task<bool> MarkSucceededAsync(long id, string workerId, CancellationToken cancellationToken = default)
        {
            ValidateWorkerId(workerId);
            DynamicParameters parameters = OwnedParameters(id, workerId, _clock());
            return ExecuteOwnedAsync(Statements.MarkSucceeded, parameters, false, cancellationToken);
        }

        /// <inheritdoc />
        public Task<bool> MarkFailedAsync(
            long id,
            string workerId,
            TimeSpan retryDelay,
            string? error,
            CancellationToken cancellationToken = default)
        {
            ValidateWorkerId(workerId);
            if (retryDelay < TimeSpan.Zero)
            {
                throw new ArgumentOutOfRangeException(nameof(retryDelay), "Retry delay must not be negative.");
            }

            DateTime now = _clock();
            DynamicParameters parameters = OwnedParameters(id, workerId, now);
            SqlStoreSupport.AddUtc(parameters, "NextAttemptUtc", now + retryDelay);
            SqlStoreSupport.AddString(
                parameters,
                "Error",
                SqlStoreSupport.Truncate(error, SqlServerOutboxStatements.MaxErrorLength),
                SqlServerOutboxStatements.MaxErrorLength);
            return ExecuteOwnedAsync(Statements.MarkFailed, parameters, false, cancellationToken);
        }

        /// <inheritdoc />
        public Task<bool> MoveToDeadLetterAsync(
            long id,
            string workerId,
            string reason,
            CancellationToken cancellationToken = default)
        {
            ValidateWorkerId(workerId);
            if (reason is null)
            {
                throw new ArgumentNullException(nameof(reason));
            }

            DynamicParameters parameters = OwnedParameters(id, workerId, _clock());
            SqlStoreSupport.AddString(
                parameters,
                "Reason",
                SqlStoreSupport.Truncate(reason, SqlServerOutboxStatements.MaxErrorLength),
                SqlServerOutboxStatements.MaxErrorLength);
            return ExecuteOwnedAsync(Statements.MoveToDeadLetter, parameters, true, cancellationToken);
        }

        /// <inheritdoc />
        public Task<bool> ExtendLeaseAsync(
            long id,
            string workerId,
            TimeSpan leaseDuration,
            CancellationToken cancellationToken = default)
        {
            ValidateWorkerId(workerId);
            if (leaseDuration <= TimeSpan.Zero)
            {
                throw new ArgumentOutOfRangeException(nameof(leaseDuration), leaseDuration, "Lease duration must be greater than zero.");
            }

            DateTime now = _clock();
            DynamicParameters parameters = OwnedParameters(id, workerId, now);
            SqlStoreSupport.AddUtc(parameters, "LockedUntilUtc", now + leaseDuration);
            return ExecuteOwnedAsync(Statements.ExtendLease, parameters, false, cancellationToken);
        }

        /// <inheritdoc />
        public async Task<int> ReclaimExpiredLeasesAsync(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            DynamicParameters parameters = new DynamicParameters();
            SqlStoreSupport.AddUtc(parameters, "UtcNow", _clock());

            using (SqlConnectionScope scope = await OpenAsync(false, cancellationToken).ConfigureAwait(false))
            {
                return await scope.Connection
                    .ExecuteAsync(SqlStoreSupport.Command(Statements.ReclaimExpiredLeases, parameters, scope, _options, cancellationToken))
                    .ConfigureAwait(false);
            }
        }

        /// <inheritdoc />
        public async Task EnsureSchemaAsync(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            using (SqlConnectionScope scope = await OpenAsync(false, cancellationToken).ConfigureAwait(false))
            {
                await scope.Connection
                    .ExecuteAsync(SqlStoreSupport.Command(Statements.EnsureOutboxSchema, new DynamicParameters(), scope, _options, cancellationToken))
                    .ConfigureAwait(false);
            }
        }

        /// <inheritdoc />
        public async Task<IReadOnlyList<DeadLetterEntry>> ListAsync(
            string? topic = null,
            int skip = 0,
            int take = 100,
            CancellationToken cancellationToken = default)
        {
            if (skip < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(skip), "Skip must not be negative.");
            }

            if (take <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(take), "Take must be greater than zero.");
            }

            cancellationToken.ThrowIfCancellationRequested();
            DynamicParameters parameters = new DynamicParameters();
            SqlStoreSupport.AddString(parameters, "Topic", topic, TopicSize);
            parameters.Add("Skip", skip, DbType.Int32);
            parameters.Add("Take", take, DbType.Int32);

            using (SqlConnectionScope scope = await OpenAsync(false, cancellationToken).ConfigureAwait(false))
            {
                IEnumerable<DeadLetterEntry> rows = await scope.Connection
                    .QueryAsync<DeadLetterEntry>(SqlStoreSupport.Command(Statements.ListDeadLetters, parameters, scope, _options, cancellationToken))
                    .ConfigureAwait(false);
                return rows.Select(NormalizeEntry).ToList();
            }
        }

        /// <inheritdoc />
        public async Task<bool> ReplayAsync(long deadLetterId, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            DynamicParameters parameters = new DynamicParameters();
            parameters.Add("DeadLetterId", deadLetterId, DbType.Int64);
            SqlStoreSupport.AddUtc(parameters, "UtcNow", _clock());

            int replayed = await ExecuteScalarInTransactionAsync(Statements.ReplayDeadLetter, parameters, cancellationToken).ConfigureAwait(false);
            return replayed > 0;
        }

        /// <inheritdoc />
        public Task<int> ReplayAllAsync(string? topic = null, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            DynamicParameters parameters = new DynamicParameters();
            SqlStoreSupport.AddString(parameters, "Topic", topic, TopicSize);
            SqlStoreSupport.AddUtc(parameters, "UtcNow", _clock());
            return ExecuteScalarInTransactionAsync(Statements.ReplayAllDeadLetters, parameters, cancellationToken);
        }

        /// <inheritdoc />
        public Task<int> PurgeAsync(DateTime? olderThanUtc = null, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            DynamicParameters parameters = new DynamicParameters();
            SqlStoreSupport.AddUtc(parameters, "OlderThanUtc", olderThanUtc);
            return ExecuteScalarInTransactionAsync(Statements.PurgeDeadLetters, parameters, cancellationToken);
        }

        private static void ValidateMessage(OutboxMessage message, string parameterName)
        {
            if (string.IsNullOrWhiteSpace(message.Topic))
            {
                throw new ArgumentException("Message topic must be provided.", parameterName);
            }

            if (message.Topic.Length > TopicSize)
            {
                throw new ArgumentException("Message topic must not exceed " + TopicSize + " characters.", parameterName);
            }

            if (message.TenantId is not null && message.TenantId.Length > 128)
            {
                throw new ArgumentException("TenantId must not exceed 128 characters.", parameterName);
            }

            if (message.IdempotencyKey is not null && message.IdempotencyKey.Length > 250)
            {
                throw new ArgumentException("IdempotencyKey must not exceed 250 characters.", parameterName);
            }

            if (message.CorrelationId is not null && message.CorrelationId.Length > 128)
            {
                throw new ArgumentException("CorrelationId must not exceed 128 characters.", parameterName);
            }

            if (message.PayloadJson is null)
            {
                throw new ArgumentException("Message payload must not be null.", parameterName);
            }
        }

        private static void ValidateWorkerId(string workerId)
        {
            if (workerId is null)
            {
                throw new ArgumentNullException(nameof(workerId));
            }

            if (string.IsNullOrWhiteSpace(workerId))
            {
                throw new ArgumentException("Worker identifier must not be empty or whitespace.", nameof(workerId));
            }

            if (workerId.Length > WorkerIdSize)
            {
                throw new ArgumentException("Worker identifier must not exceed " + WorkerIdSize + " characters.", nameof(workerId));
            }
        }

        private static DynamicParameters OwnedParameters(long id, string workerId, DateTime now)
        {
            DynamicParameters parameters = new DynamicParameters();
            parameters.Add("Id", id, DbType.Int64);
            SqlStoreSupport.AddString(parameters, "WorkerId", workerId, WorkerIdSize);
            SqlStoreSupport.AddUtc(parameters, "UtcNow", now);
            return parameters;
        }

        private static OutboxMessage NormalizeMessage(OutboxMessage message)
        {
            message.CreatedUtc = SqlStoreSupport.ToUtc(message.CreatedUtc);
            message.NextAttemptUtc = SqlStoreSupport.ToUtc(message.NextAttemptUtc);
            message.ScheduledUtc = SqlStoreSupport.ToUtc(message.ScheduledUtc);
            message.LockedUntilUtc = SqlStoreSupport.ToUtc(message.LockedUntilUtc);
            message.ProcessedUtc = SqlStoreSupport.ToUtc(message.ProcessedUtc);
            return message;
        }

        private static DeadLetterEntry NormalizeEntry(DeadLetterEntry entry)
        {
            entry.CreatedUtc = SqlStoreSupport.ToUtc(entry.CreatedUtc);
            entry.DeadLetteredUtc = SqlStoreSupport.ToUtc(entry.DeadLetteredUtc);
            entry.ReplayedUtc = SqlStoreSupport.ToUtc(entry.ReplayedUtc);
            return entry;
        }

        private PreparedMessage Prepare(OutboxMessage message, DateTime now)
        {
            DateTime? scheduled = SqlStoreSupport.ToUtc(message.ScheduledUtc);
            return new PreparedMessage(
                message,
                message.MessageId == Guid.Empty ? Guid.NewGuid() : message.MessageId,
                message.MaxAttempts > 0 ? message.MaxAttempts : _options.DefaultMaxAttempts,
                now,
                scheduled,
                scheduled.HasValue && scheduled.Value > now ? scheduled.Value : now);
        }

        private async Task<long> InsertAsync(SqlConnectionScope scope, PreparedMessage prepared, CancellationToken cancellationToken)
        {
            OutboxMessage source = prepared.Source;
            DynamicParameters parameters = new DynamicParameters();
            parameters.Add("MessageId", prepared.MessageId, DbType.Guid);
            SqlStoreSupport.AddString(parameters, "TenantId", source.TenantId, 128);
            SqlStoreSupport.AddString(parameters, "Topic", source.Topic, TopicSize);
            SqlStoreSupport.AddString(parameters, "PayloadJson", source.PayloadJson, -1);
            SqlStoreSupport.AddString(parameters, "HeadersJson", source.HeadersJson, -1);
            SqlStoreSupport.AddString(parameters, "IdempotencyKey", source.IdempotencyKey, 250);
            SqlStoreSupport.AddString(parameters, "CorrelationId", source.CorrelationId, 128);
            parameters.Add("Status", (int)OutboxMessageStatus.Pending, DbType.Int32);
            parameters.Add("MaxAttempts", prepared.MaxAttempts, DbType.Int32);
            SqlStoreSupport.AddUtc(parameters, "CreatedUtc", prepared.CreatedUtc);
            SqlStoreSupport.AddUtc(parameters, "ScheduledUtc", prepared.ScheduledUtc);
            SqlStoreSupport.AddUtc(parameters, "NextAttemptUtc", prepared.NextAttemptUtc);

            return await scope.Connection
                .ExecuteScalarAsync<long>(SqlStoreSupport.Command(Statements.Enqueue, parameters, scope, _options, cancellationToken))
                .ConfigureAwait(false);
        }

        private Task<SqlConnectionScope> OpenAsync(bool requireTransaction, CancellationToken cancellationToken) =>
            SqlConnectionScope.OpenAsync(_options, null, null, requireTransaction, cancellationToken);

        private async Task<bool> ExecuteOwnedAsync(
            string sql,
            DynamicParameters parameters,
            bool requireTransaction,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            using (SqlConnectionScope scope = await OpenAsync(requireTransaction, cancellationToken).ConfigureAwait(false))
            {
                int affected = await scope.Connection
                    .ExecuteAsync(SqlStoreSupport.Command(sql, parameters, scope, _options, cancellationToken))
                    .ConfigureAwait(false);
                scope.Complete();
                return affected == 1;
            }
        }

        private async Task<int> ExecuteScalarInTransactionAsync(
            string sql,
            DynamicParameters parameters,
            CancellationToken cancellationToken)
        {
            using (SqlConnectionScope scope = await OpenAsync(true, cancellationToken).ConfigureAwait(false))
            {
                int result = await scope.Connection
                    .ExecuteScalarAsync<int>(SqlStoreSupport.Command(sql, parameters, scope, _options, cancellationToken))
                    .ConfigureAwait(false);
                scope.Complete();
                return result;
            }
        }

        private sealed class PreparedMessage
        {
            public PreparedMessage(
                OutboxMessage source,
                Guid messageId,
                int maxAttempts,
                DateTime createdUtc,
                DateTime? scheduledUtc,
                DateTime nextAttemptUtc)
            {
                Source = source;
                MessageId = messageId;
                MaxAttempts = maxAttempts;
                CreatedUtc = createdUtc;
                ScheduledUtc = scheduledUtc;
                NextAttemptUtc = nextAttemptUtc;
            }

            public OutboxMessage Source { get; }

            public Guid MessageId { get; }

            public int MaxAttempts { get; }

            public DateTime CreatedUtc { get; }

            public DateTime? ScheduledUtc { get; }

            public DateTime NextAttemptUtc { get; }

            public void ApplyTo(OutboxMessage message, long id)
            {
                message.Id = id;
                message.MessageId = MessageId;
                message.Status = OutboxMessageStatus.Pending;
                message.AttemptCount = 0;
                message.MaxAttempts = MaxAttempts;
                message.CreatedUtc = CreatedUtc;
                message.ScheduledUtc = ScheduledUtc;
                message.NextAttemptUtc = NextAttemptUtc;
                message.LockedBy = null;
                message.LockedUntilUtc = null;
                message.ProcessedUtc = null;
                message.LastError = null;
            }
        }
    }
}
