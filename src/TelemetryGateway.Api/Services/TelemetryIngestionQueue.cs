using System.Threading.Channels;
using TelemetryGateway.Api.Models;

namespace TelemetryGateway.Api.Services;

/// <summary>
/// Bounded asynchronous background channel simulating broker-driven ingestion
/// with backpressure safety and clean CancellationToken shutdown.
/// </summary>
public sealed class TelemetryIngestionQueue
{
    private readonly Channel<SensorReading> _channel = Channel.CreateBounded<SensorReading>(
        new BoundedChannelOptions(1024)
        {
            SingleReader = true,
            SingleWriter = false,
            FullMode = BoundedChannelFullMode.Wait,
        });

    public ValueTask EnqueueAsync(SensorReading reading, CancellationToken cancellationToken) =>
        _channel.Writer.WriteAsync(reading, cancellationToken);

    public IAsyncEnumerable<SensorReading> ReadAllAsync(CancellationToken cancellationToken) =>
        _channel.Reader.ReadAllAsync(cancellationToken);

    public int ApproximateDepth => _channel.Reader.CanCount ? _channel.Reader.Count : 0;
}

public sealed class TelemetryBackgroundWorker : BackgroundService
{
    private readonly TelemetryIngestionQueue _queue;
    private readonly ILogger<TelemetryBackgroundWorker> _logger;

    public TelemetryBackgroundWorker(TelemetryIngestionQueue queue, ILogger<TelemetryBackgroundWorker> logger)
    {
        _queue = queue;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await foreach (var reading in _queue.ReadAllAsync(stoppingToken))
        {
            _logger.LogDebug(
                "Persisted telemetry reading {MessageId} for site {SiteId} ({Metric}={Value})",
                reading.MessageId,
                reading.SiteId,
                reading.Metric,
                reading.Value);
        }
    }
}
