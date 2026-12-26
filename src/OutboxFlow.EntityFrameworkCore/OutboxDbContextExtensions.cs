using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Microsoft.EntityFrameworkCore;
using OutboxFlow.Abstractions;
using OutboxFlow.Core;

namespace OutboxFlow.EntityFrameworkCore
{
    /// <summary>
    /// Stages outbox messages on a <see cref="DbContext"/>. Staged messages are enqueued by
    /// <see cref="OutboxSaveChangesInterceptor"/> during the next <c>SaveChanges</c>.
    /// </summary>
    /// <remarks>
    /// Staging assigns a <see cref="OutboxMessage.MessageId"/> immediately (when empty) and captures the W3C trace context
    /// of the current activity. Messages stay staged until a save succeeds, so a failed save can be retried. Staged state
    /// belongs to the context instance; discard the context (or save it) before returning it to a pool.
    /// </remarks>
    public static class OutboxDbContextExtensions
    {
        private static readonly JsonSerializerOptions DefaultSerializerOptions = new JsonSerializerOptions(JsonSerializerDefaults.Web);

        /// <summary>Stages a prepared message.</summary>
        /// <param name="context">The context whose next save enqueues the message.</param>
        /// <param name="message">Message to stage.</param>
        /// <returns>The staged message.</returns>
        public static OutboxMessage EnqueueOutbox(this DbContext context, OutboxMessage message)
        {
            if (context is null)
            {
                throw new ArgumentNullException(nameof(context));
            }

            if (message is null)
            {
                throw new ArgumentNullException(nameof(message));
            }

            if (string.IsNullOrWhiteSpace(message.Topic))
            {
                throw new ArgumentException("Message topic must be provided.", nameof(message));
            }

            if (message.PayloadJson is null)
            {
                throw new ArgumentException("Message payload must not be null.", nameof(message));
            }

            return Stage(context, message, injectTraceContext: true);
        }

        /// <summary>Serializes a payload with System.Text.Json and stages it.</summary>
        /// <typeparam name="T">Payload type.</typeparam>
        /// <param name="context">The context whose next save enqueues the message.</param>
        /// <param name="topic">Routing key.</param>
        /// <param name="payload">Payload to serialize.</param>
        /// <param name="options">Optional envelope options (<see cref="OutboxPublishOptions.NotifyMode"/> does not apply).</param>
        /// <param name="serializerOptions">Serializer options; defaults to <see cref="JsonSerializerDefaults.Web"/>.</param>
        /// <returns>The staged message.</returns>
        public static OutboxMessage EnqueueOutbox<T>(
            this DbContext context,
            string topic,
            T payload,
            OutboxPublishOptions? options = null,
            JsonSerializerOptions? serializerOptions = null)
        {
            string payloadJson = JsonSerializer.Serialize(payload, serializerOptions ?? DefaultSerializerOptions);

            // CreateMessage already applies the trace context according to PropagateTraceContext.
            return Stage(context, OutboxPublisher.CreateMessage(topic, payloadJson, options), injectTraceContext: false);
        }

        /// <summary>Serializes a payload with source-generated metadata (trimming and Native AOT safe) and stages it.</summary>
        /// <typeparam name="T">Payload type.</typeparam>
        /// <param name="context">The context whose next save enqueues the message.</param>
        /// <param name="topic">Routing key.</param>
        /// <param name="payload">Payload to serialize.</param>
        /// <param name="typeInfo">Source-generated serialization metadata of <typeparamref name="T"/>.</param>
        /// <param name="options">Optional envelope options (<see cref="OutboxPublishOptions.NotifyMode"/> does not apply).</param>
        /// <returns>The staged message.</returns>
        public static OutboxMessage EnqueueOutbox<T>(
            this DbContext context,
            string topic,
            T payload,
            JsonTypeInfo<T> typeInfo,
            OutboxPublishOptions? options = null)
        {
            if (typeInfo is null)
            {
                throw new ArgumentNullException(nameof(typeInfo));
            }

            string payloadJson = JsonSerializer.Serialize(payload, typeInfo);
            return Stage(context, OutboxPublisher.CreateMessage(topic, payloadJson, options), injectTraceContext: false);
        }

        /// <summary>Returns the messages staged on the context and not yet saved.</summary>
        /// <param name="context">The context.</param>
        /// <returns>A snapshot of the staged messages.</returns>
        public static IReadOnlyList<OutboxMessage> GetPendingOutboxMessages(this DbContext context)
        {
            if (context is null)
            {
                throw new ArgumentNullException(nameof(context));
            }

            return OutboxContextState.TryGet(context, out OutboxContextState? state)
                ? state.SnapshotStaged()
                : Array.Empty<OutboxMessage>();
        }

        private static OutboxMessage Stage(DbContext context, OutboxMessage message, bool injectTraceContext)
        {
            if (context is null)
            {
                throw new ArgumentNullException(nameof(context));
            }

            if (message.MessageId == Guid.Empty)
            {
                message.MessageId = Guid.NewGuid();
            }

            if (injectTraceContext)
            {
                message.HeadersJson = OutboxTraceContext.InjectCurrent(message.HeadersJson);
            }

            OutboxContextState.For(context).Stage(message);
            return message;
        }
    }
}
