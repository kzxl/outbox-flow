using System.Threading;
using System.Threading.Tasks;

namespace OutboxFlow.Abstractions
{
    /// <summary>
    /// Represents the next step of the message processing pipeline.
    /// </summary>
    /// <param name="message">The leased message.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The attempt result.</returns>
    public delegate Task<OutboxHandleResult> OutboxHandlerDelegate(OutboxMessage message, CancellationToken cancellationToken);

    /// <summary>
    /// Pipeline component wrapping handler invocation (logging, tracing, deduplication, and similar concerns).
    /// </summary>
    public interface IOutboxMiddleware
    {
        /// <summary>Invokes the middleware.</summary>
        /// <param name="message">The leased message.</param>
        /// <param name="next">The next pipeline step. Not calling it short-circuits processing.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The attempt result.</returns>
        Task<OutboxHandleResult> InvokeAsync(OutboxMessage message, OutboxHandlerDelegate next, CancellationToken cancellationToken);
    }
}
