using System;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Storage;
using OutboxFlow.Abstractions;

namespace OutboxFlow.EntityFrameworkCore
{
    /// <summary>
    /// Enqueues the outbox messages staged on a <see cref="DbContext"/> (see
    /// <see cref="OutboxDbContextExtensions.EnqueueOutbox(DbContext, OutboxMessage)"/>) inside <c>SaveChanges</c>, so that
    /// they commit or roll back together with the entity changes.
    /// </summary>
    /// <remarks>
    /// <list type="bullet">
    /// <item><description>Relational provider, explicit transaction active: messages are enqueued on EF's connection and
    /// transaction. The relay is <b>not</b> notified after <c>SaveChanges</c>; <see cref="OutboxTransactionInterceptor"/>
    /// notifies once the transaction commits.</description></item>
    /// <item><description>Relational provider, no explicit transaction: the interceptor begins a transaction before the save,
    /// enqueues the messages, lets EF save in that transaction, commits it after the save, and then notifies.</description></item>
    /// <item><description>Non-relational provider: messages are enqueued without a connection or transaction (the store uses
    /// its own) and the relay is notified after the save.</description></item>
    /// </list>
    /// When the save fails or is cancelled, a transaction begun by the interceptor is rolled back and the messages stay
    /// staged on the context. With a retrying execution strategy, run the save inside
    /// <c>Database.CreateExecutionStrategy().ExecuteAsync(...)</c> with an explicit transaction.
    /// </remarks>
    public sealed class OutboxSaveChangesInterceptor : SaveChangesInterceptor
    {
        private readonly IOutboxStore _store;
        private readonly IOutboxSignal? _signal;

        /// <summary>Initializes a new instance.</summary>
        /// <param name="store">Store receiving the staged messages; relational stores must accept EF's connection and transaction.</param>
        /// <param name="signal">Optional relay wake-up signal.</param>
        public OutboxSaveChangesInterceptor(IOutboxStore store, IOutboxSignal? signal = null)
        {
            _store = store ?? throw new ArgumentNullException(nameof(store));
            _signal = signal;
        }

        /// <inheritdoc />
        public override InterceptionResult<int> SavingChanges(DbContextEventData eventData, InterceptionResult<int> result)
        {
            BeforeSaveAsync(eventData.Context, isAsync: false, CancellationToken.None).GetAwaiter().GetResult();
            return result;
        }

        /// <inheritdoc />
        public override async ValueTask<InterceptionResult<int>> SavingChangesAsync(
            DbContextEventData eventData,
            InterceptionResult<int> result,
            CancellationToken cancellationToken = default)
        {
            await BeforeSaveAsync(eventData.Context, isAsync: true, cancellationToken).ConfigureAwait(false);
            return result;
        }

        /// <inheritdoc />
        public override int SavedChanges(SaveChangesCompletedEventData eventData, int result)
        {
            AfterSaveAsync(eventData.Context, isAsync: false, CancellationToken.None).GetAwaiter().GetResult();
            return result;
        }

        /// <inheritdoc />
        public override async ValueTask<int> SavedChangesAsync(
            SaveChangesCompletedEventData eventData,
            int result,
            CancellationToken cancellationToken = default)
        {
            await AfterSaveAsync(eventData.Context, isAsync: true, cancellationToken).ConfigureAwait(false);
            return result;
        }

        /// <inheritdoc />
        public override void SaveChangesFailed(DbContextErrorEventData eventData) =>
            AbortSaveAsync(eventData.Context, isAsync: false).GetAwaiter().GetResult();

        /// <inheritdoc />
        public override Task SaveChangesFailedAsync(DbContextErrorEventData eventData, CancellationToken cancellationToken = default) =>
            AbortSaveAsync(eventData.Context, isAsync: true);

        /// <inheritdoc />
        public override void SaveChangesCanceled(DbContextEventData eventData) =>
            AbortSaveAsync(eventData.Context, isAsync: false).GetAwaiter().GetResult();

        /// <inheritdoc />
        public override Task SaveChangesCanceledAsync(DbContextEventData eventData, CancellationToken cancellationToken = default) =>
            AbortSaveAsync(eventData.Context, isAsync: true);

        private static async Task DisposeTransactionAsync(IDbContextTransaction transaction, bool isAsync)
        {
            if (isAsync)
            {
                await transaction.DisposeAsync().ConfigureAwait(false);
            }
            else
            {
                transaction.Dispose();
            }
        }

        private async Task BeforeSaveAsync(DbContext? context, bool isAsync, CancellationToken cancellationToken)
        {
            if (!OutboxContextState.TryGet(context, out OutboxContextState? state))
            {
                return;
            }

            OutboxMessage[] staged = state.SnapshotStaged();
            if (staged.Length == 0)
            {
                return;
            }

            DatabaseFacade database = context!.Database;
            IDbContextTransaction? current = database.CurrentTransaction;
            IDbContextTransaction? owned = null;
            DbConnection? connection = null;
            DbTransaction? transaction = null;
            try
            {
                if (database.IsRelational())
                {
                    if (current is null)
                    {
                        owned = isAsync
                            ? await database.BeginTransactionAsync(cancellationToken).ConfigureAwait(false)
                            : database.BeginTransaction();
                        current = owned;
                    }

                    connection = database.GetDbConnection();
                    transaction = current.GetDbTransaction();
                }

                Task<int> enqueue = _store.EnqueueBatchAsync(staged, connection, transaction, cancellationToken);
                if (isAsync)
                {
                    await enqueue.ConfigureAwait(false);
                }
                else
                {
                    enqueue.GetAwaiter().GetResult();
                }
            }
            catch
            {
                if (owned is not null)
                {
                    await DisposeTransactionAsync(owned, isAsync).ConfigureAwait(false);
                }

                throw;
            }

            state.BeginSave(staged, owned, explicitTransaction: current is not null && owned is null);
        }

        private async Task AfterSaveAsync(DbContext? context, bool isAsync, CancellationToken cancellationToken)
        {
            if (!OutboxContextState.TryGet(context, out OutboxContextState? state)
                || !state.TryEndSave(out OutboxMessage[] saved, out IDbContextTransaction? owned, out bool explicitTransaction))
            {
                return;
            }

            if (owned is not null)
            {
                try
                {
                    if (isAsync)
                    {
                        await owned.CommitAsync(cancellationToken).ConfigureAwait(false);
                    }
                    else
                    {
                        owned.Commit();
                    }
                }
                catch
                {
                    // The messages rolled back with the transaction; keep them staged.
                    state.ClearPendingNotify();
                    throw;
                }
                finally
                {
                    await DisposeTransactionAsync(owned, isAsync).ConfigureAwait(false);
                }
            }

            state.RemoveStaged(saved);

            // Inside an explicit transaction the messages are not visible yet: OutboxTransactionInterceptor notifies on commit.
            if (!explicitTransaction && state.TryConsumePendingNotify())
            {
                _signal?.Notify();
            }
        }

        private static async Task AbortSaveAsync(DbContext? context, bool isAsync)
        {
            if (!OutboxContextState.TryGet(context, out OutboxContextState? state)
                || !state.TryEndSave(out _, out IDbContextTransaction? owned, out _))
            {
                return;
            }

            state.ClearPendingNotify();
            if (owned is not null)
            {
                // Disposing an uncommitted transaction rolls it back.
                await DisposeTransactionAsync(owned, isAsync).ConfigureAwait(false);
            }
        }
    }
}
