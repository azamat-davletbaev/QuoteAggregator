using System.Threading.Channels;
using Aggregator.Models;
using Aggregator.Monitoring;
using Aggregator.Processing;
using Aggregator.Storage;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;

namespace Aggregator.Tests;

public sealed class BatchWriterServiceTests
{
    [Fact]
    public async Task FlushAsync_RetryThenSuccess_WritesBatchExactlyOnce()
    {
        var store = new FakeTickStore(failuresBeforeSuccess: 1);
        var metrics = new Metrics(Array.Empty<string>());
        var channel = CreateChannel();
        var writer = CreateWriter(channel, store, metrics, batchSize: 3, dbMaxRetries: 1);

        await writer.StartAsync(CancellationToken.None);

        foreach (var tick in Enumerable.Range(0, 3).Select(NewTick))
        {
            await channel.Writer.WriteAsync(tick, CancellationToken.None);
        }

        channel.Writer.Complete();
        await WaitUntilAsync(() => metrics.Snapshot().Written == 3);

        Assert.Equal(2, store.Calls);
        var written = store.SuccessfulBatches;
        Assert.Single(written);
        Assert.Equal(3, written[0].Count);
        Assert.Equal(3L, metrics.Snapshot().Written);
        Assert.Equal(0L, metrics.Snapshot().Dropped);

        await writer.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task FlushAsync_AlwaysFail_DropsEveryBatch()
    {
        var store = new FakeTickStore(alwaysFail: true);
        var metrics = new Metrics(Array.Empty<string>());
        var channel = CreateChannel();
        var writer = CreateWriter(channel, store, metrics, batchSize: 3, dbMaxRetries: 0);

        await writer.StartAsync(CancellationToken.None);

        foreach (var tick in Enumerable.Range(0, 6).Select(NewTick))
        {
            await channel.Writer.WriteAsync(tick, CancellationToken.None);
        }

        channel.Writer.Complete();
        await WaitUntilAsync(() => metrics.Snapshot().Dropped == 6);

        Assert.Equal(2, store.Calls);
        Assert.Empty(store.SuccessfulBatches);
        Assert.Equal(0L, metrics.Snapshot().Written);
        Assert.Equal(6L, metrics.Snapshot().Dropped);

        await writer.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task ExecuteAsync_ChannelCompletion_DrainsRemainingItems()
    {
        var store = new FakeTickStore();
        var metrics = new Metrics(Array.Empty<string>());
        var channel = CreateChannel();
        var writer = CreateWriter(channel, store, metrics, batchSize: 100, dbMaxRetries: 0);

        await writer.StartAsync(CancellationToken.None);

        foreach (var tick in Enumerable.Range(0, 5).Select(NewTick))
        {
            await channel.Writer.WriteAsync(tick, CancellationToken.None);
        }

        channel.Writer.Complete();
        await WaitUntilAsync(() => metrics.Snapshot().Written == 5);

        var written = store.SuccessfulBatches;
        Assert.Single(written);
        Assert.Equal(5, written[0].Count);
        Assert.Equal(5L, metrics.Snapshot().Written);
        Assert.Equal(0L, metrics.Snapshot().Dropped);

        await writer.StopAsync(CancellationToken.None);
    }

    private static BatchWriterService CreateWriter(
        Channel<Tick> channel,
        ITickStore store,
        Metrics metrics,
        int batchSize,
        int dbMaxRetries)
    {
        var options = Options.Create(new PipelineOptions
        {
            BatchSize = batchSize,
            FlushIntervalMs = 10_000,
            DbMaxRetries = dbMaxRetries,
            DrainTimeoutSec = 10,
        });

        return new BatchWriterService(
            channel, store, options, metrics, NullLogger<BatchWriterService>.Instance, new FakeTimeProvider());
    }

    private static Tick NewTick(int i) =>
        new("alpha", $"TICKER{i}", 43210.5m + i, 0.5m, DateTimeOffset.FromUnixTimeMilliseconds(1_700_000_000_000L + i));

    private static Channel<Tick> CreateChannel() =>
        Channel.CreateBounded<Tick>(new BoundedChannelOptions(32)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = true,
            SingleWriter = true,
        });

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        var timeoutMs = 5_000L;
        var start = Environment.TickCount64;
        while (!condition())
        {
            if (Environment.TickCount64 - start > timeoutMs)
            {
                throw new TimeoutException("Condition was not met within the timeout.");
            }

            await Task.Delay(10);
        }
    }

    private sealed class FakeTickStore : ITickStore
    {
        private readonly int _failuresBeforeSuccess;
        private readonly bool _alwaysFail;
        private readonly object _gate = new();
        private readonly List<IReadOnlyList<Tick>> _successful = new();
        private int _calls;

        public FakeTickStore(int failuresBeforeSuccess = 0, bool alwaysFail = false)
        {
            _failuresBeforeSuccess = failuresBeforeSuccess;
            _alwaysFail = alwaysFail;
        }

        public int Calls => Volatile.Read(ref _calls);

        public IReadOnlyList<IReadOnlyList<Tick>> SuccessfulBatches
        {
            get
            {
                lock (_gate)
                {
                    return _successful.ToArray();
                }
            }
        }

        public Task WriteBatchAsync(IReadOnlyList<Tick> batch, CancellationToken ct)
        {
            var call = Interlocked.Increment(ref _calls);

            if (_alwaysFail)
            {
                throw new InvalidOperationException("always fail");
            }

            if (call <= _failuresBeforeSuccess)
            {
                throw new InvalidOperationException($"fail #{call}");
            }

            lock (_gate)
            {
                _successful.Add(batch.ToArray());
            }

            return Task.CompletedTask;
        }
    }
}
