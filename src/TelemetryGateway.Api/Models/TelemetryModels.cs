namespace TelemetryGateway.Api.Models;

public sealed record SensorReading(
    string SiteId,
    string DeviceId,
    string MessageId,
    string Metric,
    double Value,
    DateTimeOffset TimestampUtc);

public sealed record TelemetryAlert(
    string AlertId,
    string SiteId,
    string DeviceId,
    string Metric,
    double TriggerValue,
    double ThresholdValue,
    int ConsecutiveBreaches,
    DateTimeOffset TriggeredAtUtc,
    string Severity);

public sealed record ThresholdRule(
    string Metric,
    double MaxValue,
    int RequiredConsecutiveBreaches,
    string Severity);

public sealed record IngestResponse(
    string Status,
    string MessageId,
    bool Duplicate,
    bool AlertTriggered,
    string? AlertId);

public sealed record OutboxExportManifest(
    string SiteId,
    string FileName,
    string ManifestFileName,
    int RecordCount,
    string Sha256,
    DateTimeOffset ExportedAtUtc);
