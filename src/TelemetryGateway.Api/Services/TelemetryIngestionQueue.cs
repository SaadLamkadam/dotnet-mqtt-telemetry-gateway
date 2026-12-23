using System.Threading.Channels;
using TelemetryGateway.Api.Models;

namespace TelemetryGateway.Api.Services;

/// <summary>
/// Bounded asynchronous background channel simulating broker-driven ingestion
/// with backpressure safety, exponential backoff retry, DLQ routing, and clean shutdown.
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
    private readonly ITelemetrySink _sink;
    private readonly DeadLetterStore _dlq;
    private readonly TelemetryDiagnostics _diagnostics;
    private readonly RetryOptions _retryOptions;
    private readonly ILogger<TelemetryBackgroundWorker> _logger;

    public TelemetryBackgroundWorker(
        TelemetryIngestionQueue queue,
        ITelemetrySink sink,
        DeadLetterStore dlq,
        TelemetryDiagnostics diagnostics,
        RetryOptions retryOptions,
        ILogger<TelemetryBackgroundWorker> logger)
    {
        _queue = queue;
        _sink = sink;
        _dlq = dlq;
        _diagnostics = diagnostics;
        _retryOptions = retryOptions;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await foreach (var reading in _queue.ReadAllAsync(stoppingToken))
        {
            var maxAttempts = Math.Max(1, _retryOptions.MaxAttempts);
            for (var attempt = 1; attempt <= maxAttempts; attempt++)
            {
                try
                {
                    await _sink.PersistAsync(reading, stoppingToken);
                    break;
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex) when (attempt < maxAttempts)
                {
                    var delayMs = _retryOptions.BaseDelayMs * (1 << (attempt - 1)) + Random.Shared.Next(0, 6);
                    _logger.LogWarning(
                        ex,
                        "Persist attempt {Attempt}/{MaxAttempts} failed for {MessageId}; retrying in {DelayMs}ms",
                        attempt,
                        maxAttempts,
                        reading.MessageId,
                        delayMs);
                    await Task.Delay(delayMs, stoppingToken);
                }
                catch (Exception ex)
                {
                    _dlq.Record(reading, attempt, ex.Message, DateTimeOffset.UtcNow);
                    _diagnostics.RecordDeadLetter();
                    _logger.LogWarning(
                        ex,
                        "Routed poison reading {MessageId} for site {SiteId} to DLQ after {Attempts} attempts",
                        reading.MessageId,
                        reading.SiteId,
                        attempt);
                }
            }
        }
    }
}
