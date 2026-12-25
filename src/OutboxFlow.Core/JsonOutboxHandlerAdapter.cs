using System;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using OutboxFlow.Abstractions;

namespace OutboxFlow.Core
{
    /// <summary>
    /// Adapts a typed <see cref="IOutboxHandler{TPayload}"/> to <see cref="IOutboxHandler"/> by deserializing
    /// <see cref="OutboxMessage.PayloadJson"/> with System.Text.Json.
    /// </summary>
    /// <typeparam name="TPayload">Payload type.</typeparam>
    /// <remarks>
    /// Payloads that cannot be deserialized, or that deserialize to <see langword="null"/>, are dead-lettered because
    /// retrying cannot fix them.
    /// </remarks>
    public sealed class JsonOutboxHandlerAdapter<TPayload> : IOutboxHandler
    {
        private static readonly JsonSerializerOptions DefaultSerializerOptions = new JsonSerializerOptions(JsonSerializerDefaults.Web);

        private readonly IOutboxHandler<TPayload> _inner;
        private readonly JsonSerializerOptions _serializerOptions;

        /// <summary>Initializes a new instance.</summary>
        /// <param name="inner">Typed handler.</param>
        /// <param name="serializerOptions">Serializer options; defaults to <see cref="JsonSerializerDefaults.Web"/>.</param>
        public JsonOutboxHandlerAdapter(IOutboxHandler<TPayload> inner, JsonSerializerOptions? serializerOptions = null)
        {
            _inner = Guard.NotNull(inner, nameof(inner));
            _serializerOptions = serializerOptions ?? DefaultSerializerOptions;
        }

        /// <summary>Gets the wrapped typed handler.</summary>
        public IOutboxHandler<TPayload> Inner => _inner;

        /// <inheritdoc />
        public async Task<OutboxHandleResult> HandleAsync(OutboxMessage message, CancellationToken cancellationToken)
        {
            Guard.NotNull(message, nameof(message));
            cancellationToken.ThrowIfCancellationRequested();

            TPayload? payload;
            try
            {
                payload = JsonSerializer.Deserialize<TPayload>(message.PayloadJson ?? string.Empty, _serializerOptions);
            }
            catch (JsonException ex)
            {
                return OutboxHandleResult.DeadLetter(DescribeFailure(ex));
            }
            catch (NotSupportedException ex)
            {
                return OutboxHandleResult.DeadLetter(DescribeFailure(ex));
            }

            if (payload is null)
            {
                return OutboxHandleResult.DeadLetter(
                    "Payload deserialized to null for type '" + typeof(TPayload).FullName + "'.");
            }

            return await _inner.HandleAsync(payload, message, cancellationToken).ConfigureAwait(false);
        }

        private static string DescribeFailure(Exception ex) =>
            "Payload deserialization to '" + typeof(TPayload).FullName + "' failed: " + ex.Message;
    }
}
