using System;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using OutboxFlow.Abstractions;

namespace OutboxFlow.EntityFrameworkCore
{
    /// <summary>
    /// Registers the OutboxFlow interceptors on a <see cref="DbContextOptionsBuilder"/>.
    /// </summary>
    public static class OutboxDbContextOptionsBuilderExtensions
    {
        /// <summary>
        /// Adds <see cref="OutboxSaveChangesInterceptor"/> and, when <paramref name="signal"/> is supplied,
        /// <see cref="OutboxTransactionInterceptor"/>.
        /// </summary>
        /// <param name="builder">Options builder.</param>
        /// <param name="store">Store receiving staged messages.</param>
        /// <param name="signal">Optional relay wake-up signal, notified once after each committed outbox write.</param>
        /// <returns>The builder.</returns>
        public static DbContextOptionsBuilder UseOutboxFlow(this DbContextOptionsBuilder builder, IOutboxStore store, IOutboxSignal? signal = null)
        {
            if (builder is null)
            {
                throw new ArgumentNullException(nameof(builder));
            }

            if (store is null)
            {
                throw new ArgumentNullException(nameof(store));
            }

            IInterceptor[] interceptors = signal is null
                ? new IInterceptor[] { new OutboxSaveChangesInterceptor(store) }
                : new IInterceptor[] { new OutboxSaveChangesInterceptor(store, signal), new OutboxTransactionInterceptor(signal) };
            return builder.AddInterceptors(interceptors);
        }

        /// <summary>
        /// Adds the OutboxFlow interceptors using the <see cref="IOutboxStore"/> and optional <see cref="IOutboxSignal"/>
        /// registered in <paramref name="services"/>.
        /// </summary>
        /// <param name="builder">Options builder.</param>
        /// <param name="services">Application service provider, for example from <c>AddDbContext((sp, options) =&gt; ...)</c>.</param>
        /// <returns>The builder.</returns>
        public static DbContextOptionsBuilder UseOutboxFlow(this DbContextOptionsBuilder builder, IServiceProvider services)
        {
            if (services is null)
            {
                throw new ArgumentNullException(nameof(services));
            }

            IOutboxStore store = services.GetService(typeof(IOutboxStore)) as IOutboxStore
                ?? throw new InvalidOperationException("No IOutboxStore is registered in the service provider.");
            return builder.UseOutboxFlow(store, services.GetService(typeof(IOutboxSignal)) as IOutboxSignal);
        }

        /// <summary>
        /// Adds <see cref="OutboxSaveChangesInterceptor"/> and, when <paramref name="signal"/> is supplied,
        /// <see cref="OutboxTransactionInterceptor"/>.
        /// </summary>
        /// <typeparam name="TContext">Context type.</typeparam>
        /// <param name="builder">Options builder.</param>
        /// <param name="store">Store receiving staged messages.</param>
        /// <param name="signal">Optional relay wake-up signal.</param>
        /// <returns>The builder.</returns>
        public static DbContextOptionsBuilder<TContext> UseOutboxFlow<TContext>(
            this DbContextOptionsBuilder<TContext> builder,
            IOutboxStore store,
            IOutboxSignal? signal = null)
            where TContext : DbContext =>
            (DbContextOptionsBuilder<TContext>)UseOutboxFlow((DbContextOptionsBuilder)builder, store, signal);
    }
}
