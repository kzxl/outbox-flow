using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using OutboxFlow.Abstractions;
using OutboxFlow.Core;
using OutboxFlow.Hosting;
using OutboxFlow.UnitTests.Infrastructure;

namespace OutboxFlow.UnitTests
{
    public sealed class HostingTests
    {
        private readonly FakeTimeProvider _clock = new FakeTimeProvider();

        [Fact]
        public async Task AddOutboxFlow_RegistersRelayRegistryStoresAndHostedService()
        {
            ServiceCollection services = new ServiceCollection();
            services.AddOutboxFlow(
                o => Configure(o, "host-1"),
                b => b.UseTimeProvider(_clock).UseInMemoryStores().AddHandler("topic.alpha", DelegateHandler.Ack()));

            await using ServiceProvider provider = services.BuildServiceProvider(validateScopes: true);

            OutboxRelayEngine engine = provider.GetRequiredService<OutboxRelayEngine>();
            Assert.Equal("host-1", engine.Options.WorkerId);
            Assert.Same(engine, provider.GetRequiredService<OutboxRelayEngine>());
            Assert.True(provider.GetRequiredService<OutboxHandlerRegistry>().Contains("TOPIC.ALPHA"));
            Assert.Same(provider.GetRequiredService<IOutboxStore>(), provider.GetRequiredService<IDeadLetterOperator>());
            Assert.IsType<InMemoryInboxStore>(provider.GetRequiredService<IInboxStore>());
            Assert.Same(engine.Signal, provider.GetRequiredService<IOutboxSignal>());
            Assert.Single(provider.GetServices<IHostedService>().OfType<OutboxBackgroundService>());
            Assert.NotNull(provider.GetRequiredService<OutboxHealthCheck>());
        }

        [Fact]
        public async Task AddHandler_ByType_ResolvesHandlerFromNewScopePerMessage()
        {
            HandlerProbe probe = new HandlerProbe();
            ServiceCollection services = new ServiceCollection();
            services.AddSingleton(probe);
            services.AddOutboxFlow(o => Configure(o), b => b
                .UseTimeProvider(_clock)
                .UseInMemoryStores()
                .AddHandler<ScopedProbeHandler>("topic.alpha"));

            await using ServiceProvider provider = services.BuildServiceProvider(validateScopes: true);
            IOutboxStore store = provider.GetRequiredService<IOutboxStore>();
            await store.EnqueueAsync(TestData.Message());
            await store.EnqueueAsync(TestData.Message());

            Assert.Equal(2, await provider.GetRequiredService<OutboxRelayEngine>().RunOnceAsync());

            Assert.Equal(2, probe.Created);
            Assert.Equal(2, probe.Disposed);
        }

        [Fact]
        public async Task AddHandler_Typed_DeserializesPayload()
        {
            HandlerProbe probe = new HandlerProbe();
            ServiceCollection services = new ServiceCollection();
            services.AddSingleton(probe);
            services.AddOutboxFlow(o => Configure(o), b => b
                .UseTimeProvider(_clock)
                .UseInMemoryStores()
                .AddHandler<ProbePayload, TypedProbeHandler>("topic.typed"));

            await using ServiceProvider provider = services.BuildServiceProvider(validateScopes: true);
            await provider.GetRequiredService<IOutboxStore>().EnqueueAsync(TestData.Message("topic.typed", "{\"value\":\"hello\"}"));

            await provider.GetRequiredService<OutboxRelayEngine>().RunOnceAsync();

            Assert.Equal(new[] { "hello" }, probe.Values.ToArray());
        }

        [Fact]
        public void AddHandler_DuplicateTopic_Throws()
        {
            ServiceCollection services = new ServiceCollection();

            Assert.Throws<InvalidOperationException>(() => services.AddOutboxFlow(configure: b => b
                .AddHandler("topic.alpha", DelegateHandler.Ack())
                .AddHandler("Topic.Alpha", DelegateHandler.Ack())));
        }

        [Fact]
        public async Task ResolvingRelay_WithoutStore_ThrowsDescriptiveError()
        {
            ServiceCollection services = new ServiceCollection();
            services.AddOutboxFlow(o => Configure(o));
            await using ServiceProvider provider = services.BuildServiceProvider();

            InvalidOperationException error = Assert.Throws<InvalidOperationException>(() => provider.GetRequiredService<OutboxRelayEngine>());
            Assert.Contains("IOutboxStore", error.Message, StringComparison.Ordinal);
        }

        [Fact]
        public async Task AddMiddleware_RunsInRegistrationOrder()
        {
            ConcurrentQueue<string> journal = new ConcurrentQueue<string>();
            ServiceCollection services = new ServiceCollection();
            services.AddOutboxFlow(o => Configure(o), b => b
                .UseTimeProvider(_clock)
                .UseInMemoryStores()
                .AddMiddleware(new RecordingMiddleware("first", journal))
                .AddMiddleware(new RecordingMiddleware("second", journal))
                .AddHandler("topic.alpha", DelegateHandler.Ack()));

            await using ServiceProvider provider = services.BuildServiceProvider();
            await provider.GetRequiredService<IOutboxStore>().EnqueueAsync(TestData.Message());
            await provider.GetRequiredService<OutboxRelayEngine>().RunOnceAsync();

            Assert.Equal(new[] { "first:before", "second:before", "second:after", "first:after" }, journal.ToArray());
        }

        [Fact]
        public void AddOutboxFlow_CalledTwice_ReusesBuilder_AndBackgroundServiceCanBeDisabled()
        {
            ServiceCollection services = new ServiceCollection();
            OutboxFlowBuilder first = services.AddOutboxFlow();
            OutboxFlowBuilder second = services.AddOutboxFlow(configure: b => b.DisableBackgroundService());

            Assert.Same(first, second);
            Assert.True(second.IsBackgroundServiceDisabled);
            Assert.DoesNotContain(services, d => d.ServiceType == typeof(IHostedService));
        }

        [Fact]
        public async Task BackgroundService_StartsRelay_ProcessesMessages_AndDrainsOnStop()
        {
            ServiceCollection services = new ServiceCollection();
            services.AddOutboxFlow(o => Configure(o), b => b
                .UseTimeProvider(_clock)
                .UseInMemoryStores()
                .EnsureSchemaOnStartup()
                .AddHandler("topic.alpha", DelegateHandler.Ack()));

            await using ServiceProvider provider = services.BuildServiceProvider();
            OutboxBackgroundService hosted = provider.GetServices<IHostedService>().OfType<OutboxBackgroundService>().Single();
            OutboxRelayEngine engine = provider.GetRequiredService<OutboxRelayEngine>();
            InMemoryOutboxStore store = provider.GetRequiredService<InMemoryOutboxStore>();

            await hosted.StartAsync(CancellationToken.None);
            await TestData.WaitUntilAsync(() => engine.IsRunning, "relay started");

            await store.EnqueueAsync(TestData.Message());
            await TestData.WaitUntilAsync(() => store.CountByStatus(OutboxMessageStatus.Succeeded) == 1, "message relayed");

            await hosted.StopAsync(CancellationToken.None).WaitAsync(TestData.Timeout);

            Assert.False(engine.IsRunning);
            Assert.Equal(1, engine.GetHealthSnapshot().TotalSucceeded);
        }

        [Fact]
        public async Task HealthCheck_ReportsUnhealthyWhenStopped_AndHealthyWhileRunning()
        {
            await using OutboxRelayEngine engine = new OutboxRelayEngine(
                new InMemoryOutboxStore(_clock),
                new OutboxHandlerRegistry(),
                TestData.Options(),
                timeProvider: _clock);
            OutboxHealthCheck check = new OutboxHealthCheck(engine);

            HealthCheckResult stopped = await check.CheckHealthAsync(new HealthCheckContext());
            Assert.Equal(HealthStatus.Unhealthy, stopped.Status);

            await engine.StartAsync();
            HealthCheckResult running = await check.CheckHealthAsync(new HealthCheckContext());
            Assert.Equal(HealthStatus.Healthy, running.Status);
            Assert.Equal("worker-1", running.Data["workerId"]);

            await engine.StopAsync();
            Assert.Equal(HealthStatus.Unhealthy, (await check.CheckHealthAsync(new HealthCheckContext())).Status);
        }

        [Theory]
        [InlineData(1000, 1, HealthStatus.Degraded)]
        [InlineData(2, 2, HealthStatus.Unhealthy)]
        public async Task HealthCheck_ReflectsConsecutivePollFailures(int unhealthyThreshold, int failuresToObserve, HealthStatus expected)
        {
            ObservableOutboxStore store = new ObservableOutboxStore(new InMemoryOutboxStore(_clock))
            {
                ClaimOverride = () => throw new InvalidOperationException("database unavailable"),
            };
            await using OutboxRelayEngine engine = new OutboxRelayEngine(store, new OutboxHandlerRegistry(), TestData.Options(), timeProvider: _clock);
            int errors = 0;
            TaskCompletionSource observed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            engine.Error += (_, _) =>
            {
                if (Interlocked.Increment(ref errors) >= failuresToObserve)
                {
                    observed.TrySetResult();
                }
            };
            OutboxHealthCheck check = new OutboxHealthCheck(engine, new OutboxHealthCheckOptions
            {
                DegradedPollFailureThreshold = 1,
                UnhealthyPollFailureThreshold = unhealthyThreshold,
            });

            await engine.StartAsync();
            await observed.Task.WaitAsync(TestData.Timeout);
            HealthCheckResult result = await check.CheckHealthAsync(new HealthCheckContext());
            await engine.StopAsync();

            Assert.Equal(expected, result.Status);
            Assert.Contains("database unavailable", result.Description, StringComparison.Ordinal);
        }

        private static void Configure(OutboxOptions options, string workerId = "worker-1")
        {
            OutboxOptions defaults = TestData.Options();
            options.WorkerId = workerId;
            options.MaxDegreeOfParallelism = defaults.MaxDegreeOfParallelism;
            options.PollIntervalMin = defaults.PollIntervalMin;
            options.PollIntervalMax = defaults.PollIntervalMax;
            options.ShutdownDrainTimeout = defaults.ShutdownDrainTimeout;
            options.RetryBackoff = defaults.RetryBackoff;
        }

        public sealed class HandlerProbe
        {
            private int _created;
            private int _disposed;

            public int Created => Volatile.Read(ref _created);

            public int Disposed => Volatile.Read(ref _disposed);

            public ConcurrentQueue<string> Values { get; } = new ConcurrentQueue<string>();

            public void OnCreated() => Interlocked.Increment(ref _created);

            public void OnDisposed() => Interlocked.Increment(ref _disposed);
        }

        public sealed class ScopedProbeHandler : IOutboxHandler, IDisposable
        {
            private readonly HandlerProbe _probe;

            public ScopedProbeHandler(HandlerProbe probe)
            {
                _probe = probe;
                _probe.OnCreated();
            }

            public Task<OutboxHandleResult> HandleAsync(OutboxMessage message, CancellationToken cancellationToken) =>
                Task.FromResult(OutboxHandleResult.Ack());

            public void Dispose() => _probe.OnDisposed();
        }

        public sealed class ProbePayload
        {
            public string Value { get; set; } = string.Empty;
        }

        public sealed class TypedProbeHandler : IOutboxHandler<ProbePayload>
        {
            private readonly HandlerProbe _probe;

            public TypedProbeHandler(HandlerProbe probe)
            {
                _probe = probe;
            }

            public Task<OutboxHandleResult> HandleAsync(ProbePayload payload, OutboxMessage message, CancellationToken cancellationToken)
            {
                _probe.Values.Enqueue(payload.Value);
                return Task.FromResult(OutboxHandleResult.Ack());
            }
        }
    }
}
