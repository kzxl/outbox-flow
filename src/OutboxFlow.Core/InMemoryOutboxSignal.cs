using System;
using System.Threading;
using System.Threading.Tasks;
using OutboxFlow.Abstractions;

namespace OutboxFlow.Core
{
    /// <summary>
    /// In-process <see cref="IOutboxSignal"/> backed by a binary <see cref="SemaphoreSlim"/>.
    /// </summary>
    /// <remarks>
    /// Notifications coalesce: any number of <see cref="Notify"/> calls between two waits produce exactly one wake-up.
    /// A notification raised while nobody is waiting is retained, so wake-ups are never lost.
    /// </remarks>
    public sealed class InMemoryOutboxSignal : IOutboxSignal, IDisposable
    {
        private readonly SemaphoreSlim _semaphore = new SemaphoreSlim(0, 1);

        /// <inheritdoc />
        public void Notify()
        {
            if (_semaphore.CurrentCount != 0)
            {
                return;
            }

            try
            {
                _semaphore.Release();
            }
            catch (SemaphoreFullException)
            {
                // A concurrent notification already set the signal; coalesce.
            }
            catch (ObjectDisposedException)
            {
                // Notifications after disposal are ignored.
            }
        }

        /// <inheritdoc />
        public Task<bool> WaitAsync(TimeSpan timeout, CancellationToken cancellationToken = default) =>
            _semaphore.WaitAsync(timeout, cancellationToken);

        /// <inheritdoc />
        public void Dispose() => _semaphore.Dispose();
    }
}
