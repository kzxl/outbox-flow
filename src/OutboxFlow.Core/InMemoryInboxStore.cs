using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using OutboxFlow.Abstractions;

namespace OutboxFlow.Core
{
    /// <summary>
    /// Thread-safe in-memory <see cref="IInboxStore"/> enforcing uniqueness of (consumer name, idempotency key).
    /// Intended for tests and single-process scenarios.
    /// </summary>
    public sealed class InMemoryInboxStore : IInboxStore
    {
        private readonly object _gate = new object();
        private readonly Dictionary<InboxKey, InboxRecord> _records = new Dictionary<InboxKey, InboxRecord>();
        private readonly ITimeProvider _timeProvider;

        /// <summary>Initializes a new instance.</summary>
        /// <param name="timeProvider">Clock used to stamp acquisitions; defaults to the system clock.</param>
        public InMemoryInboxStore(ITimeProvider? timeProvider = null)
        {
            _timeProvider = timeProvider ?? SystemTimeProvider.Instance;
        }

        /// <summary>Gets the number of stored records.</summary>
        public int Count
        {
            get
            {
                lock (_gate)
                {
                    return _records.Count;
                }
            }
        }

        /// <inheritdoc />
        public Task<bool> TryAcquireAsync(
            string consumerName,
            string idempotencyKey,
            Guid messageId,
            CancellationToken cancellationToken = default)
        {
            Guard.NotNull(consumerName, nameof(consumerName));
            Guard.NotNullOrWhiteSpace(idempotencyKey, nameof(idempotencyKey));
            cancellationToken.ThrowIfCancellationRequested();

            InboxKey key = new InboxKey(consumerName, idempotencyKey);
            lock (_gate)
            {
                if (_records.TryGetValue(key, out InboxRecord existing))
                {
                    return Task.FromResult(existing.MessageId == messageId);
                }

                _records.Add(key, new InboxRecord(messageId, _timeProvider.UtcNow));
                return Task.FromResult(true);
            }
        }

        /// <inheritdoc />
        public Task<int> PruneAsync(DateTime olderThanUtc, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();

            lock (_gate)
            {
                List<InboxKey> expired = new List<InboxKey>();
                foreach (KeyValuePair<InboxKey, InboxRecord> pair in _records)
                {
                    if (pair.Value.AcquiredUtc < olderThanUtc)
                    {
                        expired.Add(pair.Key);
                    }
                }

                foreach (InboxKey key in expired)
                {
                    _records.Remove(key);
                }

                return Task.FromResult(expired.Count);
            }
        }

        /// <inheritdoc />
        public Task EnsureSchemaAsync(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.CompletedTask;
        }

        private readonly struct InboxKey : IEquatable<InboxKey>
        {
            public InboxKey(string consumerName, string idempotencyKey)
            {
                ConsumerName = consumerName;
                IdempotencyKey = idempotencyKey;
            }

            public string ConsumerName { get; }

            public string IdempotencyKey { get; }

            public bool Equals(InboxKey other) =>
                string.Equals(ConsumerName, other.ConsumerName, StringComparison.Ordinal)
                && string.Equals(IdempotencyKey, other.IdempotencyKey, StringComparison.Ordinal);

            public override bool Equals(object? obj) => obj is InboxKey other && Equals(other);

            public override int GetHashCode()
            {
                unchecked
                {
                    return (StringComparer.Ordinal.GetHashCode(ConsumerName) * 397)
                        ^ StringComparer.Ordinal.GetHashCode(IdempotencyKey);
                }
            }
        }

        private readonly struct InboxRecord
        {
            public InboxRecord(Guid messageId, DateTime acquiredUtc)
            {
                MessageId = messageId;
                AcquiredUtc = acquiredUtc;
            }

            public Guid MessageId { get; }

            public DateTime AcquiredUtc { get; }
        }
    }
}
