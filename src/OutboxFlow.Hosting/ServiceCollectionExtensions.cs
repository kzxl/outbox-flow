using System;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using OutboxFlow.Abstractions;
using OutboxFlow.Core;
namespace OutboxFlow.Hosting
{
    /// <summary>
    /// Registration entry point for OutboxFlow.
    /// </summary>
    public static class ServiceCollectionExtensions
    {
        /// <summary>
        /// Registers the OutboxFlow relay (<see cref="OutboxRelayEngine"/>), its handler registry, default signal and clock,
        /// <see cref="OutboxBackgroundService"/>, <see cref="OutboxHealthCheck"/>, and <see cref="IOutboxPublisher"/>
        /// (<see cref="OutboxPublisher"/>). Calling the method again returns the
        /// same builder and applies the additional configuration.
        /// </summary>
        /// <param name="services">Service collection.</param>
        /// <param name="configureOptions">Optional relay options configuration.</param>
        /// <param name="configure">Optional fluent configuration of handlers, middleware, and stores.</param>
        /// <returns>The builder.</returns>
        /// <remarks>
        /// An <see cref="IOutboxStore"/> must be registered (for example through
        /// <see cref="OutboxFlowBuilder.UseOutboxStore(Func{IServiceProvider, IOutboxStore})"/> or
        /// <see cref="OutboxFlowBuilder.UseInMemoryStores"/>); otherwise resolving the relay fails.
        /// </remarks>
        public static OutboxFlowBuilder AddOutboxFlow(
            this IServiceCollection services,
            Action<OutboxOptions>? configureOptions = null,
            Action<OutboxFlowBuilder>? configure = null)
        {
            if (services is null)
            {
                throw new ArgumentNullException(nameof(services));
            }

            OutboxFlowBuilder builder = GetOrCreateBuilder(services);
            if (configureOptions is not null)
            {
                services.Configure(configureOptions);
            }

            configure?.Invoke(builder);
            return builder;
        }

        private static OutboxFlowBuilder GetOrCreateBuilder(IServiceCollection services)
        {
            foreach (ServiceDescriptor descriptor in services)
            {
                if (descriptor.ServiceType == typeof(OutboxFlowBuilder)
                    && !descriptor.IsKeyedService
                    && descriptor.ImplementationInstance is OutboxFlowBuilder existing)
                {
                    return existing;
                }
            }

            OutboxFlowBuilder builder = new OutboxFlowBuilder(services);
            services.AddSingleton(builder);
            services.AddOptions();
            services.AddSingleton(builder.HostingOptions);
            services.AddSingleton(builder.HealthCheckOptions);
            services.TryAddSingleton<ITimeProvider>(SystemTimeProvider.Instance);
            services.TryAddSingleton<IOutboxSignal, InMemoryOutboxSignal>();
            services.TryAddSingleton<OutboxHandlerRegistry>(sp => sp.GetRequiredService<OutboxFlowBuilder>().BuildRegistry(sp));
            services.TryAddSingleton<OutboxRelayEngine>(CreateEngine);
            services.TryAddSingleton<OutboxHealthCheck>();
            services.TryAddSingleton<IOutboxPublisher>(CreatePublisher);
            services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, OutboxBackgroundService>());
            return builder;
        }

        private static IOutboxPublisher CreatePublisher(IServiceProvider provider)
        {
            IOutboxStore store = provider.GetService<IOutboxStore>()
                ?? throw new InvalidOperationException(
                    "No IOutboxStore is registered. Call UseOutboxStore(...) or UseInMemoryStores() on the OutboxFlowBuilder.");

            return new OutboxPublisher(store, provider.GetRequiredService<IOutboxSignal>());
        }

        private static OutboxRelayEngine CreateEngine(IServiceProvider provider)
        {
            IOutboxStore store = provider.GetService<IOutboxStore>()
                ?? throw new InvalidOperationException(
                    "No IOutboxStore is registered. Call UseOutboxStore(...) or UseInMemoryStores() on the OutboxFlowBuilder.");

            return new OutboxRelayEngine(
                store,
                provider.GetRequiredService<OutboxHandlerRegistry>(),
                provider.GetRequiredService<IOptions<OutboxOptions>>().Value,
                provider.GetRequiredService<IOutboxSignal>(),
                provider.GetServices<IOutboxMiddleware>(),
                provider.GetService<IInboxStore>(),
                provider.GetRequiredService<ITimeProvider>());
        }
    }
}
