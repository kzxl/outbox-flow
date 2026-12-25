using System;
using System.Threading;
using System.Threading.Tasks;

namespace OutboxFlow.Abstractions
{
    /// <summary>
    /// Wake-up signal that lets producers notify the relay that new messages are available, avoiding poll latency.
    /// </summary>
    public interface IOutboxSignal
    {
        /// <summary>Signals that new messages may be available. Multiple notifications coalesce into one wake-up.</summary>
        void Notify();

        /// <summary>Waits until a notification arrives or <paramref name="timeout"/> elapses.</summary>
        /// <param name="timeout">Maximum wait time.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns><see langword="true"/> when woken by a notification; <see langword="false"/> on timeout.</returns>
        Task<bool> WaitAsync(TimeSpan timeout, CancellationToken cancellationToken = default);
    }
}
