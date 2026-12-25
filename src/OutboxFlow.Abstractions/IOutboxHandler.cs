using System.Threading;
using System.Threading.Tasks;

namespace OutboxFlow.Abstractions
{
    /// <summary>
    /// Processes raw outbox messages for a topic.
    /// </summary>
    public interface IOutboxHandler
    {
        /// <summary>Processes a single message attempt.</summary>
        /// <param name="message">The leased message.</param>
        /// <param name="cancellationToken">Cancelled on forced shutdown or when the lease is lost.</param>
        /// <returns>The attempt result.</returns>
        Task<OutboxHandleResult> HandleAsync(OutboxMessage message, CancellationToken cancellationToken);
    }

    /// <summary>
    /// Processes deserialized outbox payloads for a topic.
    /// </summary>
    /// <typeparam name="TPayload">Payload type.</typeparam>
    public interface IOutboxHandler<in TPayload>
    {
        /// <summary>Processes a single message attempt.</summary>
        /// <param name="payload">The deserialized payload.</param>
        /// <param name="message">The leased message envelope.</param>
        /// <param name="cancellationToken">Cancelled on forced shutdown or when the lease is lost.</param>
        /// <returns>The attempt result.</returns>
        Task<OutboxHandleResult> HandleAsync(TPayload payload, OutboxMessage message, CancellationToken cancellationToken);
    }
}
