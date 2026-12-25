using System.Threading;
using System.Threading.Tasks;
using OutboxFlow.Abstractions;

namespace OutboxFlow.Core
{
    /// <summary>
    /// Middleware that skips messages whose idempotency key has already been acquired by another message.
    /// </summary>
    /// <remarks>
    /// Messages without an <see cref="OutboxMessage.IdempotencyKey"/> pass through unchanged. Duplicates are
    /// acknowledged without invoking the handler. Retries of the message that owns the key are not treated as
    /// duplicates because <see cref="IInboxStore.TryAcquireAsync"/> is re-entrant per message identifier.
    /// </remarks>
    public sealed class InboxDeduplicator : IOutboxMiddleware
    {
        private readonly IInboxStore _store;
        private readonly string? _consumerName;
        private long _duplicatesSkipped;

        /// <summary>Initializes a new instance.</summary>
        /// <param name="store">Inbox store.</param>
        /// <param name="consumerName">
        /// Consumer scope for idempotency keys. When <see langword="null"/>, the message topic is used.
        /// </param>
        public InboxDeduplicator(IInboxStore store, string? consumerName = null)
        {
            _store = Guard.NotNull(store, nameof(store));
            _consumerName = consumerName;
        }

        /// <summary>Gets the number of duplicate messages skipped by this instance.</summary>
        public long DuplicatesSkipped => Interlocked.Read(ref _duplicatesSkipped);

        /// <inheritdoc />
        public async Task<OutboxHandleResult> InvokeAsync(
            OutboxMessage message,
            OutboxHandlerDelegate next,
            CancellationToken cancellationToken)
        {
            Guard.NotNull(message, nameof(message));
            Guard.NotNull(next, nameof(next));

            string? key = message.IdempotencyKey;
            if (key is null || string.IsNullOrWhiteSpace(key))
            {
                return await next(message, cancellationToken).ConfigureAwait(false);
            }

            string consumer = _consumerName ?? message.Topic;
            bool acquired = await _store
                .TryAcquireAsync(consumer, key, message.MessageId, cancellationToken)
                .ConfigureAwait(false);

            if (!acquired)
            {
                Interlocked.Increment(ref _duplicatesSkipped);
                return OutboxHandleResult.Ack();
            }

            return await next(message, cancellationToken).ConfigureAwait(false);
        }
    }
}
