using System;
using System.Data;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;

namespace OutboxFlow.SqlServer
{
    /// <summary>
    /// Connection and transaction pair used by a single store operation.
    /// </summary>
    /// <remarks>
    /// A scope either borrows the caller's connection and transaction, which it never commits, rolls back, closes, or
    /// disposes, or owns a connection (and optionally a transaction) created by the store, which it disposes.
    /// </remarks>
    internal sealed class SqlConnectionScope : IDisposable
    {
        private readonly bool _ownsConnection;
        private readonly bool _ownsTransaction;
        private bool _completed;
        private bool _disposed;

        private SqlConnectionScope(DbConnection connection, DbTransaction? transaction, bool ownsConnection, bool ownsTransaction)
        {
            Connection = connection;
            Transaction = transaction;
            _ownsConnection = ownsConnection;
            _ownsTransaction = ownsTransaction;
        }

        /// <summary>Gets the connection to execute commands on.</summary>
        public DbConnection Connection { get; }

        /// <summary>Gets the transaction to enlist commands in, if any.</summary>
        public DbTransaction? Transaction { get; }

        /// <summary>Gets a value indicating whether the connection belongs to the caller.</summary>
        public bool IsCallerOwned => !_ownsConnection;

        /// <summary>
        /// Opens a scope for an operation.
        /// </summary>
        /// <param name="options">Store options.</param>
        /// <param name="connection">Optional caller-owned connection.</param>
        /// <param name="transaction">Optional caller-owned transaction.</param>
        /// <param name="requireTransaction">
        /// When <see langword="true"/> and the store owns the connection, a store-owned transaction is started.
        /// Caller-supplied connections are used exactly as provided.
        /// </param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The scope.</returns>
        public static async Task<SqlConnectionScope> OpenAsync(
            SqlServerOutboxOptions options,
            IDbConnection? connection,
            IDbTransaction? transaction,
            bool requireTransaction,
            CancellationToken cancellationToken)
        {
            if (connection is not null || transaction is not null)
            {
                return Borrow(connection, transaction);
            }

            cancellationToken.ThrowIfCancellationRequested();
            DbConnection owned = options.ConnectionFactory is not null
                ? options.ConnectionFactory() ?? throw new InvalidOperationException("ConnectionFactory returned null.")
                : new SqlConnection(options.ConnectionString ?? string.Empty);

            DbTransaction? ownedTransaction = null;
            try
            {
                if (owned.State != ConnectionState.Open)
                {
                    await owned.OpenAsync(cancellationToken).ConfigureAwait(false);
                }

                if (requireTransaction)
                {
                    ownedTransaction = owned.BeginTransaction(IsolationLevel.ReadCommitted);
                }

                return new SqlConnectionScope(owned, ownedTransaction, ownsConnection: true, ownsTransaction: requireTransaction);
            }
            catch
            {
                ownedTransaction?.Dispose();
                owned.Dispose();
                throw;
            }
        }

        /// <summary>Commits the store-owned transaction, if any. A no-op for caller-owned transactions.</summary>
        public void Complete()
        {
            if (_ownsTransaction && Transaction is not null && !_completed)
            {
                Transaction.Commit();
            }

            _completed = true;
        }

        /// <inheritdoc />
        public void Dispose()
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            if (_ownsTransaction)
            {
                // Disposing an uncommitted transaction rolls it back.
                Transaction?.Dispose();
            }

            if (_ownsConnection)
            {
                Connection.Dispose();
            }
        }

        private static SqlConnectionScope Borrow(IDbConnection? connection, IDbTransaction? transaction)
        {
            DbTransaction? dbTransaction = null;
            if (transaction is not null)
            {
                dbTransaction = transaction as DbTransaction
                    ?? throw new ArgumentException("The transaction must derive from System.Data.Common.DbTransaction.", nameof(transaction));
            }

            IDbConnection? effective = connection ?? transaction?.Connection;
            if (effective is null)
            {
                throw new ArgumentException("A transaction without an associated connection was supplied.", nameof(transaction));
            }

            if (connection is not null && transaction?.Connection is not null && !ReferenceEquals(connection, transaction.Connection))
            {
                throw new ArgumentException("The transaction does not belong to the supplied connection.", nameof(transaction));
            }

            DbConnection dbConnection = effective as DbConnection
                ?? throw new ArgumentException("The connection must derive from System.Data.Common.DbConnection.", nameof(connection));

            return new SqlConnectionScope(dbConnection, dbTransaction, ownsConnection: false, ownsTransaction: false);
        }
    }
}
