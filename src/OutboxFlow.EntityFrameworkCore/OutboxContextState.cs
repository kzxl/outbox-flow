using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Threading;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using OutboxFlow.Abstractions;

namespace OutboxFlow.EntityFrameworkCore
{
    /// <summary>
    /// Per-<see cref="DbContext"/> outbox state shared by the interceptors, which are typically singletons used by many
    /// context instances.
    /// </summary>
    internal sealed class OutboxContextState
    {
        private static readonly ConditionalWeakTable<DbContext, OutboxContextState> States =
            new ConditionalWeakTable<DbContext, OutboxContextState>();

        private readonly object _gate = new object();
        private readonly List<OutboxMessage> _staged = new List<OutboxMessage>();
        private OutboxMessage[]? _inFlight;
        private IDbContextTransaction? _ownedTransaction;
        private bool _explicitTransaction;
        private int _pendingNotify;

        /// <summary>Gets a value indicating whether an enqueued batch is waiting for a post-commit notification.</summary>
        public bool IsNotifyPending => Volatile.Read(ref _pendingNotify) != 0;

        public static OutboxContextState For(DbContext context) => States.GetValue(context, _ => new OutboxContextState());

        public static bool TryGet(DbContext? context, [NotNullWhen(true)] out OutboxContextState? state)
        {
            if (context is null)
            {
                state = null;
                return false;
            }

            return States.TryGetValue(context, out state);
        }

        public void Stage(OutboxMessage message)
        {
            lock (_gate)
            {
                _staged.Add(message);
            }
        }

        public OutboxMessage[] SnapshotStaged()
        {
            lock (_gate)
            {
                return _staged.ToArray();
            }
        }

        public void BeginSave(OutboxMessage[] messages, IDbContextTransaction? ownedTransaction, bool explicitTransaction)
        {
            lock (_gate)
            {
                _inFlight = messages;
                _ownedTransaction = ownedTransaction;
                _explicitTransaction = explicitTransaction;
            }

            Volatile.Write(ref _pendingNotify, 1);
        }

        public bool TryEndSave(out OutboxMessage[] messages, out IDbContextTransaction? ownedTransaction, out bool explicitTransaction)
        {
            lock (_gate)
            {
                messages = _inFlight ?? System.Array.Empty<OutboxMessage>();
                ownedTransaction = _ownedTransaction;
                explicitTransaction = _explicitTransaction;
                bool active = _inFlight is not null;
                _inFlight = null;
                _ownedTransaction = null;
                _explicitTransaction = false;
                return active;
            }
        }

        public void RemoveStaged(IReadOnlyCollection<OutboxMessage> messages)
        {
            lock (_gate)
            {
                foreach (OutboxMessage message in messages)
                {
                    _staged.Remove(message);
                }
            }
        }

        public bool TryConsumePendingNotify() => Interlocked.Exchange(ref _pendingNotify, 0) != 0;

        public void ClearPendingNotify() => Volatile.Write(ref _pendingNotify, 0);
    }
}
