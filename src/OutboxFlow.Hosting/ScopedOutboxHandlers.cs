using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.DependencyInjection;
using OutboxFlow.Abstractions;

namespace OutboxFlow.Hosting
{
    /// <summary>
    /// Resolves a raw handler from a new dependency injection scope for every message attempt.
    /// </summary>
    /// <typeparam name="THandler">Handler type registered in the container.</typeparam>
    internal sealed class ScopedOutboxHandler<THandler> : IOutboxHandler
        where THandler : class, IOutboxHandler
    {
        private readonly IServiceScopeFactory _scopeFactory;

        public ScopedOutboxHandler(IServiceScopeFactory scopeFactory)
        {
            _scopeFactory = scopeFactory ?? throw new ArgumentNullException(nameof(scopeFactory));
        }

        public async Task<OutboxHandleResult> HandleAsync(OutboxMessage message, CancellationToken cancellationToken)
        {
            AsyncServiceScope scope = _scopeFactory.CreateAsyncScope();
            try
            {
                THandler handler = scope.ServiceProvider.GetRequiredService<THandler>();
                return await handler.HandleAsync(message, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                await scope.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// Resolves a typed handler from a new dependency injection scope for every message attempt.
    /// </summary>
    /// <typeparam name="TPayload">Payload type.</typeparam>
    /// <typeparam name="THandler">Handler type registered in the container.</typeparam>
    internal sealed class ScopedOutboxHandler<TPayload, THandler> : IOutboxHandler<TPayload>
        where THandler : class, IOutboxHandler<TPayload>
    {
        private readonly IServiceScopeFactory _scopeFactory;

        public ScopedOutboxHandler(IServiceScopeFactory scopeFactory)
        {
            _scopeFactory = scopeFactory ?? throw new ArgumentNullException(nameof(scopeFactory));
        }

        public async Task<OutboxHandleResult> HandleAsync(TPayload payload, OutboxMessage message, CancellationToken cancellationToken)
        {
            AsyncServiceScope scope = _scopeFactory.CreateAsyncScope();
            try
            {
                THandler handler = scope.ServiceProvider.GetRequiredService<THandler>();
                return await handler.HandleAsync(payload, message, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                await scope.DisposeAsync().ConfigureAwait(false);
            }
        }
    }
}
