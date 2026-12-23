using System.Collections.Concurrent;
using TelemetryGateway.Api.Models;

namespace TelemetryGateway.Api.Services;

public sealed record DeadLetterEntry(
    SensorReading Reading,
    int Attempts,
    string Error,
    DateTimeOffset FailedAtUtc);

public interface ITelemetrySink
{
    ValueTask PersistAsync(SensorReading reading, CancellationToken cancellationToken);
}

public sealed class LoggingTelemetrySink : ITelemetrySink
{
    private readonly ILogger<LoggingTelemetrySink> _logger;

    public LoggingTelemetrySink(ILogger<LoggingTelemetrySink> logger)
    {
        _logger = logger;
    }

    public ValueTask PersistAsync(SensorReading reading, CancellationToken cancellationToken)
    {
        _logger.LogDebug(
            "Persisted telemetry reading {MessageId} for site {SiteId} ({Metric}={Value})",
            reading.MessageId,
            reading.SiteId,
            reading.Metric,
            reading.Value);
        return ValueTask.CompletedTask;
    }
}

public sealed record RetryOptions(int MaxAttempts = 3, int BaseDelayMs = 20);

/// <summary>
/// Thread-safe dead-letter queue storing poison telemetry readings after retry exhaustion
/// so healthy messages continue flowing without head-of-line blocking.
/// </summary>
public sealed class DeadLetterStore
{
    private readonly ConcurrentQueue<DeadLetterEntry> _entries = new();

    public void Record(SensorReading reading, int attempts, string error, DateTimeOffset failedAtUtc)
    {
        _entries.Enqueue(new DeadLetterEntry(reading, attempts, error, failedAtUtc));
    }

    public IReadOnlyList<DeadLetterEntry> GetForSite(string siteId) =>
        _entries
            .Where(e => string.Equals(e.Reading.SiteId, siteId, StringComparison.OrdinalIgnoreCase))
            .ToArray();

    public int TotalCount => _entries.Count;
}
