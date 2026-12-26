using System;
using System.Collections.Generic;
#if NET8_0_OR_GREATER
using System.Diagnostics;
#endif
using System.IO;
using System.Text;
using System.Text.Json;

namespace OutboxFlow.Core
{
    /// <summary>
    /// W3C Trace Context propagation through <see cref="Abstractions.OutboxMessage.HeadersJson"/>.
    /// </summary>
    /// <remarks>
    /// The trace context travels as the string headers <c>traceparent</c> and <c>tracestate</c> inside the existing JSON
    /// headers object, so no schema change is required. On targets without <c>ActivitySource</c> support
    /// (<c>netstandard2.0</c>) injection is a no-op.
    /// </remarks>
    public static class OutboxTraceContext
    {
        /// <summary>Header name carrying the W3C <c>traceparent</c> value.</summary>
        public const string TraceParentHeader = "traceparent";

        /// <summary>Header name carrying the W3C <c>tracestate</c> value.</summary>
        public const string TraceStateHeader = "tracestate";

        /// <summary>
        /// Adds the W3C trace context of the current activity to a JSON headers object. Existing headers, including an
        /// existing <c>traceparent</c>, are preserved. Values that are not a JSON object are returned unchanged.
        /// </summary>
        /// <param name="headersJson">Existing serialized JSON object of headers, or <see langword="null"/>.</param>
        /// <returns>The resulting headers JSON (unchanged when there is no current W3C activity).</returns>
        public static string? InjectCurrent(string? headersJson)
        {
#if NET8_0_OR_GREATER
            Activity? activity = Activity.Current;
            if (activity is null || activity.IdFormat != ActivityIdFormat.W3C || string.IsNullOrEmpty(activity.Id))
            {
                return headersJson;
            }

            // Never attach ambient tracestate to an already-present traceparent header.
            if (TryExtractParent(headersJson, out _))
            {
                return headersJson;
            }

            List<KeyValuePair<string, string>> additions = new List<KeyValuePair<string, string>>(2)
            {
                new KeyValuePair<string, string>(TraceParentHeader, activity.Id!),
            };

            if (!string.IsNullOrEmpty(activity.TraceStateString))
            {
                additions.Add(new KeyValuePair<string, string>(TraceStateHeader, activity.TraceStateString!));
            }

            return MergeHeaders(headersJson, additions);
#else
            return headersJson;
#endif
        }

        /// <summary>
        /// Merges string headers into a JSON headers object without overwriting existing names (case-insensitive).
        /// </summary>
        /// <param name="headersJson">Existing serialized JSON object of headers, or <see langword="null"/>.</param>
        /// <param name="additions">Headers to add.</param>
        /// <returns>
        /// The merged JSON object; <paramref name="headersJson"/> unchanged when there is nothing to add or when it is not a
        /// valid JSON object.
        /// </returns>
        internal static string? MergeHeaders(string? headersJson, IEnumerable<KeyValuePair<string, string>> additions)
        {
            List<KeyValuePair<string, string>> pending = new List<KeyValuePair<string, string>>();
            foreach (KeyValuePair<string, string> addition in additions)
            {
                if (!string.IsNullOrEmpty(addition.Key) && addition.Value is not null)
                {
                    pending.Add(addition);
                }
            }

            if (pending.Count == 0)
            {
                return headersJson;
            }

            JsonDocument? document = null;
            if (!string.IsNullOrWhiteSpace(headersJson))
            {
                try
                {
                    document = JsonDocument.Parse(headersJson!);
                }
                catch (JsonException)
                {
                    return headersJson;
                }

                if (document.RootElement.ValueKind != JsonValueKind.Object)
                {
                    document.Dispose();
                    return headersJson;
                }
            }

            try
            {
                HashSet<string> names = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                using (MemoryStream buffer = new MemoryStream())
                {
                    using (Utf8JsonWriter writer = new Utf8JsonWriter(buffer))
                    {
                        writer.WriteStartObject();
                        if (document is not null)
                        {
                            foreach (JsonProperty property in document.RootElement.EnumerateObject())
                            {
                                names.Add(property.Name);
                                property.WriteTo(writer);
                            }
                        }

                        foreach (KeyValuePair<string, string> addition in pending)
                        {
                            if (names.Add(addition.Key))
                            {
                                writer.WriteString(addition.Key, addition.Value);
                            }
                        }

                        writer.WriteEndObject();
                    }

                    return Encoding.UTF8.GetString(buffer.ToArray());
                }
            }
            finally
            {
                document?.Dispose();
            }
        }

#if NET8_0_OR_GREATER
        /// <summary>
        /// Reads a valid W3C <c>traceparent</c> (and optional <c>tracestate</c>) from a JSON headers object.
        /// Missing, malformed, or non-string values are ignored.
        /// </summary>
        /// <param name="headersJson">Serialized JSON object of headers.</param>
        /// <param name="context">The parsed remote parent context.</param>
        /// <returns><see langword="true"/> when a valid parent context was found.</returns>
        internal static bool TryExtractParent(string? headersJson, out ActivityContext context)
        {
            context = default;
            if (string.IsNullOrWhiteSpace(headersJson))
            {
                return false;
            }

            string? traceParent = null;
            string? traceState = null;
            try
            {
                using (JsonDocument document = JsonDocument.Parse(headersJson!))
                {
                    if (document.RootElement.ValueKind != JsonValueKind.Object)
                    {
                        return false;
                    }

                    foreach (JsonProperty property in document.RootElement.EnumerateObject())
                    {
                        if (property.Value.ValueKind != JsonValueKind.String)
                        {
                            continue;
                        }

                        if (string.Equals(property.Name, TraceParentHeader, StringComparison.OrdinalIgnoreCase))
                        {
                            traceParent = property.Value.GetString();
                        }
                        else if (string.Equals(property.Name, TraceStateHeader, StringComparison.OrdinalIgnoreCase))
                        {
                            traceState = property.Value.GetString();
                        }
                    }
                }
            }
            catch (JsonException)
            {
                return false;
            }

            if (string.IsNullOrWhiteSpace(traceParent))
            {
                return false;
            }

            return ActivityContext.TryParse(traceParent, traceState, isRemote: true, out context);
        }
#endif
    }
}
