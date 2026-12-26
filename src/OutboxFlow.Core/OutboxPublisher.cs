using System;
using System.Collections.Generic;
using System.Data;
using System.Text.Json;
#if NET8_0_OR_GREATER
using System.Text.Json.Serialization.Metadata;
#endif
using System.Threading;
using System.Threading.Tasks;
using OutboxFlow.Abstractions;

namespace OutboxFlow.Core
{
    /// <summary>
    /// Default <see cref="IOutboxPublisher"/>: serializes payloads with System.Text.Json, injects the W3C trace context into
    /// <see cref="OutboxMessage.HeadersJson"/>, enqueues through an <see cref="IOutboxStore"/>, and notifies the relay.
    /// </summary>
    /// <remarks>
    /// <para>
    /// With <see cref="OutboxNotifyMode.Auto"/> (the default) the signal is notified only when no explicit transaction is
    /// supplied, because an uncommitted message is invisible to the relay. With an explicit transaction, call
    /// <see cref="IOutboxSignal.Notify"/> after the commit, or opt into <see cref="OutboxNotifyMode.Immediate"/>.
    /// </para>
    /// <para>The caller's connection and transaction are passed to the store unchanged and are never committed or disposed.</para>
    /// </remarks>
    public sealed class OutboxPublisher : IOutboxPublisher
    {
        private static readonly JsonSerializerOptions DefaultSerializerOptions = new JsonSerializerOptions(JsonSerializerDefaults.Web);

        private readonly IOutboxStore _store;
        private readonly IOutboxSignal? _signal;
        private readonly JsonSerializerOptions _serializerOptions;

        /// <summary>Initializes a new instance.</summary>
        /// <param name="store">Store receiving the messages.</param>
        /// <param name="signal">Optional relay wake-up signal.</param>
        /// <param name="serializerOptions">Serializer options; defaults to <see cref="JsonSerializerDefaults.Web"/>.</param>
        public OutboxPublisher(IOutboxStore store, IOutboxSignal? signal = null, JsonSerializerOptions? serializerOptions = null)
        {
            _store = Guard.NotNull(store, nameof(store));
            _signal = signal;
            _serializerOptions = serializerOptions ?? DefaultSerializerOptions;
        }

        /// <inheritdoc />
        public async Task<long> PublishAsync(
            OutboxMessage message,
            IDbConnection? connection = null,
            IDbTransaction? transaction = null,
            OutboxPublishOptions? options = null,
            CancellationToken cancellationToken = default)
        {
            Guard.NotNull(message, nameof(message));
            if (options is null || options.PropagateTraceContext)
            {
                message.HeadersJson = OutboxTraceContext.InjectCurrent(message.HeadersJson);
            }

            long id = await _store.EnqueueAsync(message, connection, transaction, cancellationToken).ConfigureAwait(false);
            NotifyIfAllowed(options, transaction);
            return id;
        }

        /// <inheritdoc />
        public Task<long> PublishAsync<T>(
            string topic,
            T payload,
            IDbConnection? connection = null,
            IDbTransaction? transaction = null,
            OutboxPublishOptions? options = null,
            CancellationToken cancellationToken = default)
        {
            Guard.NotNullOrWhiteSpace(topic, nameof(topic));
            string payloadJson = JsonSerializer.Serialize(payload, _serializerOptions);
            return PublishCoreAsync(topic, payloadJson, connection, transaction, options, cancellationToken);
        }

#if NET8_0_OR_GREATER
        /// <summary>
        /// Serializes <paramref name="payload"/> with source-generated metadata (trimming and Native AOT safe) and publishes it.
        /// </summary>
        /// <typeparam name="T">Payload type.</typeparam>
        /// <param name="topic">Routing key.</param>
        /// <param name="payload">Payload to serialize.</param>
        /// <param name="typeInfo">Source-generated serialization metadata of <typeparamref name="T"/>.</param>
        /// <param name="connection">Optional open connection owned by the caller.</param>
        /// <param name="transaction">Optional ambient transaction owned by the caller.</param>
        /// <param name="options">Optional envelope and notification options.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The store-assigned identifier.</returns>
        public Task<long> PublishAsync<T>(
            string topic,
            T payload,
            JsonTypeInfo<T> typeInfo,
            IDbConnection? connection = null,
            IDbTransaction? transaction = null,
            OutboxPublishOptions? options = null,
            CancellationToken cancellationToken = default)
        {
            Guard.NotNullOrWhiteSpace(topic, nameof(topic));
            Guard.NotNull(typeInfo, nameof(typeInfo));
            string payloadJson = JsonSerializer.Serialize(payload, typeInfo);
            return PublishCoreAsync(topic, payloadJson, connection, transaction, options, cancellationToken);
        }
#endif

        /// <summary>
        /// Builds the message envelope for a serialized payload, applying the envelope options and (unless disabled) the
        /// W3C trace context of the current activity.
        /// </summary>
        /// <param name="topic">Routing key.</param>
        /// <param name="payloadJson">Serialized payload.</param>
        /// <param name="options">Optional envelope options.</param>
        /// <returns>The new, not yet enqueued message.</returns>
        public static OutboxMessage CreateMessage(string topic, string payloadJson, OutboxPublishOptions? options = null)
        {
            Guard.NotNullOrWhiteSpace(topic, nameof(topic));
            Guard.NotNull(payloadJson, nameof(payloadJson));
            OutboxMessage message = new OutboxMessage
            {
                Topic = topic,
                PayloadJson = payloadJson,
            };

            if (options is not null)
            {
                message.MessageId = options.MessageId ?? Guid.Empty;
                message.TenantId = options.TenantId;
                message.IdempotencyKey = options.IdempotencyKey;
                message.CorrelationId = options.CorrelationId;
                message.MaxAttempts = options.MaxAttempts;
                message.ScheduledUtc = options.ScheduledUtc;
                if (options.Headers is not null && options.Headers.Count > 0)
                {
                    message.HeadersJson = OutboxTraceContext.MergeHeaders(null, options.Headers);
                }
            }

            if (options is null || options.PropagateTraceContext)
            {
                message.HeadersJson = OutboxTraceContext.InjectCurrent(message.HeadersJson);
            }

            return message;
        }

        private async Task<long> PublishCoreAsync(
            string topic,
            string payloadJson,
            IDbConnection? connection,
            IDbTransaction? transaction,
            OutboxPublishOptions? options,
            CancellationToken cancellationToken)
        {
            OutboxMessage message = CreateMessage(topic, payloadJson, options);
            long id = await _store.EnqueueAsync(message, connection, transaction, cancellationToken).ConfigureAwait(false);
            NotifyIfAllowed(options, transaction);
            return id;
        }

        private void NotifyIfAllowed(OutboxPublishOptions? options, IDbTransaction? transaction)
        {
            if (_signal is null)
            {
                return;
            }

            OutboxNotifyMode mode = options?.NotifyMode ?? OutboxNotifyMode.Auto;
            if (mode == OutboxNotifyMode.Immediate || (mode == OutboxNotifyMode.Auto && transaction is null))
            {
                _signal.Notify();
            }
        }
    }
}
