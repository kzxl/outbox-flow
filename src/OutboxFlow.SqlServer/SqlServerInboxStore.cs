using System;
using System.Data;
using System.Threading;
using System.Threading.Tasks;
using Dapper;
using OutboxFlow.Abstractions;

namespace OutboxFlow.SqlServer
{
    /// <summary>
    /// SQL Server 2012+ implementation of <see cref="IInboxStore"/> enforcing uniqueness of
    /// (consumer name, idempotency key) with a clustered primary key.
    /// </summary>
    /// <remarks>
    /// Acquisition inserts the record under <c>UPDLOCK, HOLDLOCK</c> when it is absent and then reads the owning message
    /// identifier, so concurrent acquirers of the same key serialize and exactly one wins. A duplicate key error
    /// (2627 or 2601) raised by a race is treated as "already acquired". Caller-supplied connections and transactions
    /// are never committed, rolled back, closed, or disposed.
    /// </remarks>
    public sealed class SqlServerInboxStore : IInboxStore
    {
        private const int ConsumerNameSize = 150;
        private const int IdempotencyKeySize = 250;

        private readonly SqlServerOutboxOptions _options;
        private readonly Func<DateTime> _clock;

        /// <summary>Initializes a new instance.</summary>
        /// <param name="options">Store options; validated on construction.</param>
        public SqlServerInboxStore(SqlServerOutboxOptions options)
        {
            _options = options ?? throw new ArgumentNullException(nameof(options));
            _options.Validate();
            Statements = new SqlServerOutboxStatements(_options);
            _clock = SqlStoreSupport.CreateClock(_options);
        }

        /// <summary>Gets the SQL statements executed by this store.</summary>
        public SqlServerOutboxStatements Statements { get; }

        /// <inheritdoc />
        public Task<bool> TryAcquireAsync(
            string consumerName,
            string idempotencyKey,
            Guid messageId,
            CancellationToken cancellationToken = default) =>
            TryAcquireAsync(consumerName, idempotencyKey, messageId, null, null, cancellationToken);

        /// <summary>
        /// Atomically records ownership of (<paramref name="consumerName"/>, <paramref name="idempotencyKey"/>), optionally
        /// within the caller's connection and transaction so that the record commits together with business data.
        /// </summary>
        /// <param name="consumerName">Logical consumer scope of the key.</param>
        /// <param name="idempotencyKey">Idempotency key.</param>
        /// <param name="messageId">Identifier of the message acquiring the key.</param>
        /// <param name="connection">Optional open connection owned by the caller.</param>
        /// <param name="transaction">Optional ambient transaction owned by the caller.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>
        /// <see langword="true"/> when the key was newly recorded or is already owned by <paramref name="messageId"/>;
        /// <see langword="false"/> when another message already owns the key.
        /// </returns>
        public async Task<bool> TryAcquireAsync(
            string consumerName,
            string idempotencyKey,
            Guid messageId,
            IDbConnection? connection,
            IDbTransaction? transaction,
            CancellationToken cancellationToken = default)
        {
            if (consumerName is null)
            {
                throw new ArgumentNullException(nameof(consumerName));
            }

            if (consumerName.Length > ConsumerNameSize)
            {
                throw new ArgumentException("Consumer name must not exceed " + ConsumerNameSize + " characters.", nameof(consumerName));
            }

            if (idempotencyKey is null)
            {
                throw new ArgumentNullException(nameof(idempotencyKey));
            }

            if (string.IsNullOrWhiteSpace(idempotencyKey))
            {
                throw new ArgumentException("Idempotency key must not be empty or whitespace.", nameof(idempotencyKey));
            }

            if (idempotencyKey.Length > IdempotencyKeySize)
            {
                throw new ArgumentException("Idempotency key must not exceed " + IdempotencyKeySize + " characters.", nameof(idempotencyKey));
            }

            cancellationToken.ThrowIfCancellationRequested();

            DynamicParameters parameters = new DynamicParameters();
            SqlStoreSupport.AddString(parameters, "ConsumerName", consumerName, ConsumerNameSize);
            SqlStoreSupport.AddString(parameters, "IdempotencyKey", idempotencyKey, IdempotencyKeySize);
            parameters.Add("MessageId", messageId, DbType.Guid);
            SqlStoreSupport.AddUtc(parameters, "UtcNow", _clock());

            using (SqlConnectionScope scope = await SqlConnectionScope
                .OpenAsync(_options, connection, transaction, requireTransaction: false, cancellationToken)
                .ConfigureAwait(false))
            {
                Guid? owner;
                try
                {
                    owner = await scope.Connection
                        .ExecuteScalarAsync<Guid?>(SqlStoreSupport.Command(Statements.InboxTryAcquire, parameters, scope, _options, cancellationToken))
                        .ConfigureAwait(false);
                }
                catch (Exception ex) when (SqlStoreSupport.IsDuplicateKey(ex))
                {
                    // A concurrent acquirer inserted the key first; resolve ownership from the stored record.
                    DynamicParameters ownerParameters = new DynamicParameters();
                    SqlStoreSupport.AddString(ownerParameters, "ConsumerName", consumerName, ConsumerNameSize);
                    SqlStoreSupport.AddString(ownerParameters, "IdempotencyKey", idempotencyKey, IdempotencyKeySize);
                    owner = await scope.Connection
                        .ExecuteScalarAsync<Guid?>(SqlStoreSupport.Command(Statements.InboxSelectOwner, ownerParameters, scope, _options, cancellationToken))
                        .ConfigureAwait(false);
                }

                return owner.HasValue && owner.Value == messageId;
            }
        }

        /// <inheritdoc />
        public async Task<int> PruneAsync(DateTime olderThanUtc, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            DynamicParameters parameters = new DynamicParameters();
            SqlStoreSupport.AddUtc(parameters, "OlderThanUtc", olderThanUtc);

            using (SqlConnectionScope scope = await SqlConnectionScope
                .OpenAsync(_options, null, null, requireTransaction: false, cancellationToken)
                .ConfigureAwait(false))
            {
                return await scope.Connection
                    .ExecuteAsync(SqlStoreSupport.Command(Statements.InboxPrune, parameters, scope, _options, cancellationToken))
                    .ConfigureAwait(false);
            }
        }

        /// <inheritdoc />
        public async Task EnsureSchemaAsync(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            using (SqlConnectionScope scope = await SqlConnectionScope
                .OpenAsync(_options, null, null, requireTransaction: false, cancellationToken)
                .ConfigureAwait(false))
            {
                await scope.Connection
                    .ExecuteAsync(SqlStoreSupport.Command(Statements.EnsureInboxSchema, new DynamicParameters(), scope, _options, cancellationToken))
                    .ConfigureAwait(false);
            }
        }
    }
}
