using System;
using System.Linq;
using System.Threading.Tasks;
using OutboxFlow.Abstractions;
using OutboxFlow.Core;
using OutboxFlow.UnitTests.Infrastructure;

namespace OutboxFlow.UnitTests
{
    public sealed class RetryBackoffCalculatorTests
    {
        [Theory]
        [InlineData(1, 1)]
        [InlineData(2, 2)]
        [InlineData(3, 4)]
        [InlineData(4, 8)]
        [InlineData(0, 1)]
        public void Exponential_WithoutJitter_DoublesPerAttempt(int attempt, int expectedSeconds)
        {
            RetryBackoffCalculator calculator = new RetryBackoffCalculator(new RetryBackoffOptions
            {
                BaseDelay = TimeSpan.FromSeconds(1),
                MaxDelay = TimeSpan.FromMinutes(10),
                JitterFactor = 0,
                UseDecorrelatedJitter = false,
            });

            Assert.Equal(TimeSpan.FromSeconds(expectedSeconds), calculator.Compute(attempt));
        }

        [Fact]
        public void Exponential_IsCappedAtMaxDelay()
        {
            RetryBackoffCalculator calculator = new RetryBackoffCalculator(new RetryBackoffOptions
            {
                BaseDelay = TimeSpan.FromSeconds(1),
                MaxDelay = TimeSpan.FromSeconds(30),
                JitterFactor = 0.5,
                UseDecorrelatedJitter = false,
            }, new Random(42));

            Assert.All(Enumerable.Range(1, 100), attempt => Assert.InRange(calculator.Compute(attempt), TimeSpan.Zero, TimeSpan.FromSeconds(30)));
            Assert.Equal(TimeSpan.FromSeconds(30), new RetryBackoffCalculator(new RetryBackoffOptions
            {
                BaseDelay = TimeSpan.FromSeconds(1),
                MaxDelay = TimeSpan.FromSeconds(30),
                JitterFactor = 0,
                UseDecorrelatedJitter = false,
            }).Compute(1000));
        }

        [Fact]
        public void Exponential_JitterStaysWithinConfiguredFactor()
        {
            RetryBackoffCalculator calculator = new RetryBackoffCalculator(new RetryBackoffOptions
            {
                BaseDelay = TimeSpan.FromSeconds(10),
                MaxDelay = TimeSpan.FromHours(1),
                JitterFactor = 0.2,
                UseDecorrelatedJitter = false,
            }, new Random(7));

            for (int i = 0; i < 200; i++)
            {
                // Attempt 3 => 40 s +/- 20 %.
                Assert.InRange(calculator.Compute(3).TotalMilliseconds, 32000, 48000);
            }
        }

        [Fact]
        public void DecorrelatedJitter_StaysBetweenBaseAndThreeTimesPreviousDelay()
        {
            RetryBackoffCalculator calculator = new RetryBackoffCalculator(new RetryBackoffOptions
            {
                BaseDelay = TimeSpan.FromSeconds(1),
                MaxDelay = TimeSpan.FromMinutes(5),
                UseDecorrelatedJitter = true,
            }, new Random(123));

            for (int i = 0; i < 200; i++)
            {
                // The first attempt uses the base delay as "previous", so the upper bound is 3 s.
                Assert.InRange(calculator.Compute(1).TotalMilliseconds, 1000, 3000);

                // Previous exponential delay of attempt 4 is 4 s, so the upper bound is 12 s.
                Assert.InRange(calculator.Compute(4).TotalMilliseconds, 1000, 12000);
                Assert.InRange(calculator.Compute(50).TotalMilliseconds, 1000, 300000);
            }
        }

        [Fact]
        public void InvalidOptions_AreRejected()
        {
            Assert.Throws<ArgumentOutOfRangeException>(() => new RetryBackoffCalculator(new RetryBackoffOptions
            {
                BaseDelay = TimeSpan.FromSeconds(10),
                MaxDelay = TimeSpan.FromSeconds(1),
            }));
            Assert.Throws<ArgumentOutOfRangeException>(() => new RetryBackoffCalculator(new RetryBackoffOptions { JitterFactor = 1.5 }));
            Assert.Throws<ArgumentOutOfRangeException>(() => new RetryBackoffCalculator(new RetryBackoffOptions { MaxAttempts = 0 }));
        }

        [Fact]
        public async Task Relay_DeadLettersMessageAutomatically_WhenMaxAttemptsReached()
        {
            FakeTimeProvider clock = new FakeTimeProvider();
            InMemoryOutboxStore store = new InMemoryOutboxStore(clock);
            OutboxHandlerRegistry registry = new OutboxHandlerRegistry();
            DelegateHandler handler = new DelegateHandler((_, _) => Task.FromResult(OutboxHandleResult.Retry(error: "still failing")));
            registry.Register("topic.alpha", handler);
            OutboxMessage message = TestData.Message();
            message.MaxAttempts = 3;
            await store.EnqueueAsync(message);

            await using OutboxRelayEngine engine = new OutboxRelayEngine(store, registry, TestData.Options(), timeProvider: clock);

            for (int attempt = 1; attempt <= 3; attempt++)
            {
                Assert.Equal(1, await engine.RunOnceAsync());

                // Exponential backoff without jitter: 1 s, 2 s.
                clock.Advance(TimeSpan.FromSeconds(Math.Pow(2, attempt - 1)));
            }

            Assert.Equal(3, handler.Calls);
            Assert.Equal(OutboxMessageStatus.DeadLettered, store.Find(message.Id)!.Status);
            DeadLetterEntry entry = Assert.Single(await store.ListAsync());
            Assert.Contains("Maximum attempts (3)", entry.Reason, StringComparison.Ordinal);
            Assert.Equal(3, entry.AttemptCount);
            Assert.Equal(0, await engine.RunOnceAsync());

            OutboxHealthSnapshot snapshot = engine.GetHealthSnapshot();
            Assert.Equal(2, snapshot.TotalRetried);
            Assert.Equal(1, snapshot.TotalDeadLettered);
        }
    }
}
