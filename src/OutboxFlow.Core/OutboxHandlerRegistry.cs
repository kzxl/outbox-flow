using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using OutboxFlow.Abstractions;

namespace OutboxFlow.Core
{
    /// <summary>
    /// Thread-safe map from topic to handler. Topic lookup is case-insensitive (ordinal).
    /// </summary>
    public sealed class OutboxHandlerRegistry
    {
        private readonly ConcurrentDictionary<string, IOutboxHandler> _handlers =
            new ConcurrentDictionary<string, IOutboxHandler>(StringComparer.OrdinalIgnoreCase);

        /// <summary>Gets the number of registered topics.</summary>
        public int Count => _handlers.Count;

        /// <summary>Gets a snapshot of the registered topics.</summary>
        public IReadOnlyCollection<string> Topics => _handlers.Keys.ToArray();

        /// <summary>Registers a raw handler for a topic.</summary>
        /// <param name="topic">Topic name.</param>
        /// <param name="handler">Handler instance.</param>
        /// <returns>This registry, for chaining.</returns>
        /// <exception cref="InvalidOperationException">A handler is already registered for the topic.</exception>
        public OutboxHandlerRegistry Register(string topic, IOutboxHandler handler)
        {
            Guard.NotNullOrWhiteSpace(topic, nameof(topic));
            Guard.NotNull(handler, nameof(handler));

            if (!_handlers.TryAdd(topic, handler))
            {
                throw new InvalidOperationException("A handler is already registered for topic '" + topic + "'.");
            }

            return this;
        }

        /// <summary>Registers a typed handler for a topic, wrapped in a <see cref="JsonOutboxHandlerAdapter{TPayload}"/>.</summary>
        /// <typeparam name="TPayload">Payload type.</typeparam>
        /// <param name="topic">Topic name.</param>
        /// <param name="handler">Typed handler instance.</param>
        /// <param name="serializerOptions">Optional serializer options.</param>
        /// <returns>This registry, for chaining.</returns>
        public OutboxHandlerRegistry Register<TPayload>(
            string topic,
            IOutboxHandler<TPayload> handler,
            JsonSerializerOptions? serializerOptions = null)
        {
            Guard.NotNull(handler, nameof(handler));
            return Register(topic, new JsonOutboxHandlerAdapter<TPayload>(handler, serializerOptions));
        }

        /// <summary>Removes the handler registered for a topic.</summary>
        /// <param name="topic">Topic name.</param>
        /// <returns><see langword="true"/> when a handler was removed.</returns>
        public bool Unregister(string topic)
        {
            Guard.NotNull(topic, nameof(topic));
            return _handlers.TryRemove(topic, out _);
        }

        /// <summary>Resolves the handler for a topic.</summary>
        /// <param name="topic">Topic name.</param>
        /// <returns>The handler, or <see langword="null"/> when none is registered.</returns>
        public IOutboxHandler? Resolve(string topic)
        {
            if (topic is null)
            {
                return null;
            }

            return _handlers.TryGetValue(topic, out IOutboxHandler? handler) ? handler : null;
        }

        /// <summary>Determines whether a handler is registered for a topic.</summary>
        /// <param name="topic">Topic name.</param>
        /// <returns><see langword="true"/> when a handler is registered.</returns>
        public bool Contains(string topic) => topic is not null && _handlers.ContainsKey(topic);
    }
}
