using System;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using OutboxFlow.Abstractions;

namespace OutboxFlow.EntityFrameworkCore
{
    /// <summary>
    /// Notifies the relay exactly once after a transaction that enqueued outbox messages (through
    /// <see cref="OutboxSaveChangesInterceptor"/>) has committed, and discards the pending notification on rollback.
    /// </summary>
    /// <remarks>Commits of transactions that did not enqueue outbox messages never notify.</remarks>
    public sealed class OutboxTransactionInterceptor : DbTransactionInterceptor
    {
        private readonly IOutboxSignal _signal;

        /// <summary>Initializes a new instance.</summary>
        /// <param name="signal">Relay wake-up signal.</param>
        public OutboxTransactionInterceptor(IOutboxSignal signal)
        {
            _signal = signal ?? throw new ArgumentNullException(nameof(signal));
        }

        /// <inheritdoc />
        public override void TransactionCommitted(DbTransaction transaction, TransactionEndEventData eventData) =>
            OnCommitted(eventData.Context);

        /// <inheritdoc />
        public override Task TransactionCommittedAsync(
            DbTransaction transaction,
            TransactionEndEventData eventData,
            CancellationToken cancellationToken = default)
        {
            OnCommitted(eventData.Context);
            return Task.CompletedTask;
        }

        /// <inheritdoc />
        public override void TransactionRolledBack(DbTransaction transaction, TransactionEndEventData eventData) =>
            OnRolledBack(eventData.Context);

        /// <inheritdoc />
        public override Task TransactionRolledBackAsync(
            DbTransaction transaction,
            TransactionEndEventData eventData,
            CancellationToken cancellationToken = default)
        {
            OnRolledBack(eventData.Context);
            return Task.CompletedTask;
        }

        /// <inheritdoc />
        public override void TransactionFailed(DbTransaction transaction, TransactionErrorEventData eventData) =>
            OnRolledBack(eventData.Context);

        /// <inheritdoc />
        public override Task TransactionFailedAsync(
            DbTransaction transaction,
            TransactionErrorEventData eventData,
            CancellationToken cancellationToken = default)
        {
            OnRolledBack(eventData.Context);
            return Task.CompletedTask;
        }

        /// <inheritdoc />
        public override DbTransaction TransactionStarted(DbConnection connection, TransactionEndEventData eventData, DbTransaction result)
        {
            OnRolledBack(eventData.Context);
            return result;
        }

        /// <inheritdoc />
        public override ValueTask<DbTransaction> TransactionStartedAsync(
            DbConnection connection,
            TransactionEndEventData eventData,
            DbTransaction result,
            CancellationToken cancellationToken = default)
        {
            OnRolledBack(eventData.Context);
            return new ValueTask<DbTransaction>(result);
        }

        /// <summary>Handles a committed transaction of <paramref name="context"/>.</summary>
        /// <param name="context">The owning context.</param>
        internal void OnCommitted(DbContext? context)
        {
            if (OutboxContextState.TryGet(context, out OutboxContextState? state) && state.TryConsumePendingNotify())
            {
                _signal.Notify();
            }
        }

        /// <summary>Handles a rolled-back transaction of <paramref name="context"/>.</summary>
        /// <param name="context">The owning context.</param>
        internal static void OnRolledBack(DbContext? context)
        {
            if (OutboxContextState.TryGet(context, out OutboxContextState? state))
            {
                state.ClearPendingNotify();
            }
        }
    }
}
