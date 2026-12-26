using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using OutboxFlow.Abstractions;
using OutboxFlow.Core;

namespace OutboxFlow.Hosting
{
    /// <summary>
    /// Fluent registration of OutboxFlow handlers, middleware, stores, signal, and clock.
    /// </summary>
    /// <remarks>
    /// Handlers registered by type are resolved from a new dependency injection scope for every message attempt, so they
    /// may depend on scoped services. Middleware is resolved once, as singletons, and runs in registration order.
    /// </remarks>
    public sealed class OutboxFlowBuilder
    {
        private readonly List<HandlerRegistration> _handlers = new List<HandlerRegistration>();
        private readonly HashSet<string> _topics = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        internal OutboxFlowBuilder(IServiceCollection services)
        {
            Services = services;
        }

        /// <summary>Gets the service collection being configured.</summary>
        public IServiceCollection Services { get; }

        /// <summary>Gets the host-level options.</summary>
        public OutboxFlowHostingOptions HostingOptions { get; } = new OutboxFlowHostingOptions();

        /// <summary>Gets the health check thresholds.</summary>
        public OutboxHealthCheckOptions HealthCheckOptions { get; } = new OutboxHealthCheckOptions();

        /// <summary>Gets the topics registered so far.</summary>
        public IReadOnlyCollection<string> Topics => _handlers.Select(h => h.Topic).ToArray();

        /// <summary>Gets a value indicating whether the background service registration was removed.</summary>
        public bool IsBackgroundServiceDisabled { get; private set; }

        /// <summary>Registers a raw handler type for a topic. The handler is resolved per message from a new scope.</summary>
        /// <typeparam name="THandler">Handler type.</typeparam>
        /// <param name="topic">Topic name (case-insensitive).</param>
        /// <returns>This builder.</returns>
        public OutboxFlowBuilder AddHandler<THandler>(string topic)
            where THandler : class, IOutboxHandler
        {
            ReserveTopic(topic);
            Services.TryAddScoped<THandler>();
            _handlers.Add(new HandlerRegistration(
                topic,
                (registry, provider) => registry.Register(
                    topic,
                    new ScopedOutboxHandler<THandler>(provider.GetRequiredService<IServiceScopeFactory>()))));
            return this;
        }

        /// <summary>
        /// Registers a typed handler for a topic. Payloads are deserialized with System.Text.Json; the handler is resolved
        /// per message from a new scope.
        /// </summary>
        /// <typeparam name="TPayload">Payload type.</typeparam>
        /// <typeparam name="THandler">Handler type.</typeparam>
        /// <param name="topic">Topic name (case-insensitive).</param>
        /// <param name="serializerOptions">Optional serializer options.</param>
        /// <returns>This builder.</returns>
        public OutboxFlowBuilder AddHandler<TPayload, THandler>(string topic, JsonSerializerOptions? serializerOptions = null)
            where THandler : class, IOutboxHandler<TPayload>
        {
            ReserveTopic(topic);
            Services.TryAddScoped<THandler>();
            _handlers.Add(new HandlerRegistration(
                topic,
                (registry, provider) => registry.Register<TPayload>(
                    topic,
                    new ScopedOutboxHandler<TPayload, THandler>(provider.GetRequiredService<IServiceScopeFactory>()),
                    serializerOptions)));
            return this;
        }

        /// <summary>Registers a handler instance for a topic.</summary>
        /// <param name="topic">Topic name (case-insensitive).</param>
        /// <param name="handler">Handler instance.</param>
        /// <returns>This builder.</returns>
        public OutboxFlowBuilder AddHandler(string topic, IOutboxHandler handler)
        {
            if (handler is null)
            {
                throw new ArgumentNullException(nameof(handler));
            }

            return AddHandler(topic, _ => handler);
        }

        /// <summary>Registers a handler factory for a topic. The factory is invoked once, when the relay is created.</summary>
        /// <param name="topic">Topic name (case-insensitive).</param>
        /// <param name="factory">Factory creating the handler from the root service provider.</param>
        /// <returns>This builder.</returns>
        public OutboxFlowBuilder AddHandler(string topic, Func<IServiceProvider, IOutboxHandler> factory)
        {
            if (factory is null)
            {
                throw new ArgumentNullException(nameof(factory));
            }

            ReserveTopic(topic);
            _handlers.Add(new HandlerRegistration(topic, (registry, provider) => registry.Register(topic, factory(provider))));
            return this;
        }

        /// <summary>Appends a middleware type to the pipeline. Middleware runs in registration order.</summary>
        /// <typeparam name="TMiddleware">Middleware type, resolved as a singleton.</typeparam>
        /// <returns>This builder.</returns>
        public OutboxFlowBuilder AddMiddleware<TMiddleware>()
            where TMiddleware : class, IOutboxMiddleware
        {
            Services.AddSingleton<IOutboxMiddleware, TMiddleware>();
            return this;
        }

        /// <summary>Appends a middleware instance to the pipeline.</summary>
        /// <param name="middleware">Middleware instance.</param>
        /// <returns>This builder.</returns>
        public OutboxFlowBuilder AddMiddleware(IOutboxMiddleware middleware)
        {
            if (middleware is null)
            {
                throw new ArgumentNullException(nameof(middleware));
            }

            Services.AddSingleton(middleware);
            return this;
        }

        /// <summary>Replaces the wake-up signal implementation.</summary>
        /// <typeparam name="TSignal">Signal type, resolved as a singleton.</typeparam>
        /// <returns>This builder.</returns>
        public OutboxFlowBuilder UseSignal<TSignal>()
            where TSignal : class, IOutboxSignal
        {
            Services.RemoveAll<IOutboxSignal>();
            Services.AddSingleton<IOutboxSignal, TSignal>();
            return this;
        }

        /// <summary>Replaces the wake-up signal with an instance.</summary>
        /// <param name="signal">Signal instance.</param>
        /// <returns>This builder.</returns>
        public OutboxFlowBuilder UseSignal(IOutboxSignal signal)
        {
            if (signal is null)
            {
                throw new ArgumentNullException(nameof(signal));
            }

            Services.RemoveAll<IOutboxSignal>();
            Services.AddSingleton(signal);
            return this;
        }

        /// <summary>Replaces the clock used by the relay and the in-memory stores.</summary>
        /// <param name="timeProvider">Clock instance.</param>
        /// <returns>This builder.</returns>
        public OutboxFlowBuilder UseTimeProvider(ITimeProvider timeProvider)
        {
            if (timeProvider is null)
            {
                throw new ArgumentNullException(nameof(timeProvider));
            }

            Services.RemoveAll<ITimeProvider>();
            Services.AddSingleton(timeProvider);
            return this;
        }

        /// <summary>
        /// Registers the outbox store type as a singleton. When the type also implements <see cref="IDeadLetterOperator"/>,
        /// it is registered for that contract as well.
        /// </summary>
        /// <typeparam name="TStore">Store type.</typeparam>
        /// <returns>This builder.</returns>
        public OutboxFlowBuilder UseOutboxStore<TStore>()
            where TStore : class, IOutboxStore
        {
            Services.RemoveAll<IOutboxStore>();
            Services.RemoveAll<IDeadLetterOperator>();
            Services.TryAddSingleton<TStore>();
            Services.AddSingleton<IOutboxStore>(sp => sp.GetRequiredService<TStore>());
            if (typeof(IDeadLetterOperator).IsAssignableFrom(typeof(TStore)))
            {
                Services.AddSingleton<IDeadLetterOperator>(sp => (IDeadLetterOperator)sp.GetRequiredService<TStore>());
            }

            return this;
        }

        /// <summary>Registers an outbox store instance (and its <see cref="IDeadLetterOperator"/> contract, when implemented).</summary>
        /// <param name="store">Store instance.</param>
        /// <returns>This builder.</returns>
        public OutboxFlowBuilder UseOutboxStore(IOutboxStore store)
        {
            if (store is null)
            {
                throw new ArgumentNullException(nameof(store));
            }

            Services.RemoveAll<IOutboxStore>();
            Services.RemoveAll<IDeadLetterOperator>();
            Services.AddSingleton(store);
            if (store is IDeadLetterOperator deadLetterOperator)
            {
                Services.AddSingleton(deadLetterOperator);
            }

            return this;
        }

        /// <summary>Registers an outbox store factory, invoked once.</summary>
        /// <param name="factory">Factory creating the store.</param>
        /// <returns>This builder.</returns>
        public OutboxFlowBuilder UseOutboxStore(Func<IServiceProvider, IOutboxStore> factory)
        {
            if (factory is null)
            {
                throw new ArgumentNullException(nameof(factory));
            }

            Services.RemoveAll<IOutboxStore>();
            Services.RemoveAll<IDeadLetterOperator>();
            Services.AddSingleton<IOutboxStore>(factory);
            return this;
        }

        /// <summary>Registers the inbox store type as a singleton.</summary>
        /// <typeparam name="TStore">Store type.</typeparam>
        /// <returns>This builder.</returns>
        public OutboxFlowBuilder UseInboxStore<TStore>()
            where TStore : class, IInboxStore
        {
            Services.RemoveAll<IInboxStore>();
            Services.AddSingleton<IInboxStore, TStore>();
            return this;
        }

        /// <summary>Registers an inbox store instance.</summary>
        /// <param name="store">Store instance.</param>
        /// <returns>This builder.</returns>
        public OutboxFlowBuilder UseInboxStore(IInboxStore store)
        {
            if (store is null)
            {
                throw new ArgumentNullException(nameof(store));
            }

            Services.RemoveAll<IInboxStore>();
            Services.AddSingleton(store);
            return this;
        }

        /// <summary>Registers an inbox store factory, invoked once.</summary>
        /// <param name="factory">Factory creating the store.</param>
        /// <returns>This builder.</returns>
        public OutboxFlowBuilder UseInboxStore(Func<IServiceProvider, IInboxStore> factory)
        {
            if (factory is null)
            {
                throw new ArgumentNullException(nameof(factory));
            }

            Services.RemoveAll<IInboxStore>();
            Services.AddSingleton<IInboxStore>(factory);
            return this;
        }

        /// <summary>
        /// Registers <see cref="InMemoryOutboxStore"/> and <see cref="InMemoryInboxStore"/>, sharing the configured clock and
        /// signal. Intended for tests and single-process scenarios; messages are lost when the process exits.
        /// </summary>
        /// <returns>This builder.</returns>
        public OutboxFlowBuilder UseInMemoryStores()
        {
            Services.RemoveAll<InMemoryOutboxStore>();
            Services.RemoveAll<InMemoryInboxStore>();
            Services.AddSingleton(sp => new InMemoryOutboxStore(
                sp.GetRequiredService<ITimeProvider>(),
                sp.GetRequiredService<IOutboxSignal>(),
                sp.GetRequiredService<IOptions<OutboxOptions>>().Value.DefaultMaxAttempts));
            Services.AddSingleton(sp => new InMemoryInboxStore(sp.GetRequiredService<ITimeProvider>()));
            UseOutboxStore<InMemoryOutboxStore>();
            Services.RemoveAll<IInboxStore>();
            Services.AddSingleton<IInboxStore>(sp => sp.GetRequiredService<InMemoryInboxStore>());
            return this;
        }

        /// <summary>Calls <c>EnsureSchemaAsync</c> on the registered stores before the relay starts.</summary>
        /// <param name="enabled">Whether schema creation runs on startup.</param>
        /// <returns>This builder.</returns>
        public OutboxFlowBuilder EnsureSchemaOnStartup(bool enabled = true)
        {
            HostingOptions.EnsureSchemaOnStartup = enabled;
            return this;
        }

        /// <summary>
        /// Enables periodic pruning of succeeded messages (and, when <see cref="OutboxFlowHostingOptions.InboxRetention"/>
        /// is set, of inbox records) by <see cref="OutboxBackgroundService"/>.
        /// </summary>
        /// <param name="configure">Optional configuration of interval, retention, and chunk size.</param>
        /// <returns>This builder.</returns>
        public OutboxFlowBuilder EnableAutoPrune(Action<OutboxFlowHostingOptions>? configure = null)
        {
            HostingOptions.AutoPruneEnabled = true;
            configure?.Invoke(HostingOptions);
            HostingOptions.Validate();
            return this;
        }

        /// <summary>Configures the health check thresholds.</summary>
        /// <param name="configure">Configuration callback.</param>
        /// <returns>This builder.</returns>
        public OutboxFlowBuilder ConfigureHealthCheck(Action<OutboxHealthCheckOptions> configure)
        {
            if (configure is null)
            {
                throw new ArgumentNullException(nameof(configure));
            }

            configure(HealthCheckOptions);
            return this;
        }

        /// <summary>
        /// Removes the <see cref="OutboxBackgroundService"/> registration so the relay can be started manually through
        /// <see cref="OutboxRelayEngine"/>.
        /// </summary>
        /// <returns>This builder.</returns>
        public OutboxFlowBuilder DisableBackgroundService()
        {
            IsBackgroundServiceDisabled = true;
            for (int i = Services.Count - 1; i >= 0; i--)
            {
                ServiceDescriptor descriptor = Services[i];
                if (descriptor.ServiceType == typeof(IHostedService)
                    && !descriptor.IsKeyedService
                    && descriptor.ImplementationType == typeof(OutboxBackgroundService))
                {
                    Services.RemoveAt(i);
                }
            }

            return this;
        }

        internal OutboxHandlerRegistry BuildRegistry(IServiceProvider provider)
        {
            OutboxHandlerRegistry registry = new OutboxHandlerRegistry();
            foreach (HandlerRegistration registration in _handlers)
            {
                registration.Apply(registry, provider);
            }

            return registry;
        }

        private void ReserveTopic(string topic)
        {
            if (topic is null)
            {
                throw new ArgumentNullException(nameof(topic));
            }

            if (string.IsNullOrWhiteSpace(topic))
            {
                throw new ArgumentException("Topic must not be empty or whitespace.", nameof(topic));
            }

            if (!_topics.Add(topic))
            {
                throw new InvalidOperationException("A handler is already registered for topic '" + topic + "'.");
            }
        }

        private sealed class HandlerRegistration
        {
            public HandlerRegistration(string topic, Action<OutboxHandlerRegistry, IServiceProvider> apply)
            {
                Topic = topic;
                Apply = apply;
            }

            public string Topic { get; }

            public Action<OutboxHandlerRegistry, IServiceProvider> Apply { get; }
        }
    }
}
