using System.Diagnostics;
using System.Text;

namespace TelemetryGateway.Api.Services;

/// <summary>
/// Built-in W3C ActivitySource tracing and lock-free Prometheus exposition counters
/// with zero third-party telemetry dependencies.
/// </summary>
public sealed class TelemetryDiagnostics : IDisposable
{
    public const string ActivitySourceName = "TelemetryGateway.Ingest";

    private readonly ActivitySource _activitySource = new(ActivitySourceName, "1.1.0");
    private readonly ActivityListener _listener;

    private long _accepted;
    private long _duplicates;
    private long _rejected;
    private long _rateLimited;
    private long _alertsTriggered;
    private long _deadLettered;

    public TelemetryDiagnostics()
    {
        _listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
        };
        ActivitySource.AddActivityListener(_listener);
    }

    public Activity? StartIngestActivity(string siteId, string metric)
    {
        var activity = _activitySource.StartActivity("telemetry.ingest", ActivityKind.Server);
        activity?.SetTag("telemetry.site_id", siteId);
        activity?.SetTag("telemetry.metric", metric);
        return activity;
    }

    public void RecordAccepted() => Interlocked.Increment(ref _accepted);
    public void RecordDuplicate() => Interlocked.Increment(ref _duplicates);
    public void RecordRejected() => Interlocked.Increment(ref _rejected);
    public void RecordRateLimited() => Interlocked.Increment(ref _rateLimited);
    public void RecordAlertTriggered() => Interlocked.Increment(ref _alertsTriggered);
    public void RecordDeadLetter() => Interlocked.Increment(ref _deadLettered);

    public string RenderPrometheusMetrics(int queueDepth, int dlqDepth)
    {
        var sb = new StringBuilder();
        sb.AppendLine("# HELP telemetry_ingest_accepted_total Accepted telemetry readings.");
        sb.AppendLine("# TYPE telemetry_ingest_accepted_total counter");
        sb.AppendLine($"telemetry_ingest_accepted_total {Interlocked.Read(ref _accepted)}");

        sb.AppendLine("# HELP telemetry_ingest_duplicates_total Suppressed duplicate MessageId deliveries.");
        sb.AppendLine("# TYPE telemetry_ingest_duplicates_total counter");
        sb.AppendLine($"telemetry_ingest_duplicates_total {Interlocked.Read(ref _duplicates)}");

        sb.AppendLine("# HELP telemetry_ingest_rejected_total Rejected invalid or cross-tenant payloads.");
        sb.AppendLine("# TYPE telemetry_ingest_rejected_total counter");
        sb.AppendLine($"telemetry_ingest_rejected_total {Interlocked.Read(ref _rejected)}");

        sb.AppendLine("# HELP telemetry_ingest_rate_limited_total Requests rejected with HTTP 429.");
        sb.AppendLine("# TYPE telemetry_ingest_rate_limited_total counter");
        sb.AppendLine($"telemetry_ingest_rate_limited_total {Interlocked.Read(ref _rateLimited)}");

        sb.AppendLine("# HELP telemetry_alerts_triggered_total Consecutive-breach alerts triggered.");
        sb.AppendLine("# TYPE telemetry_alerts_triggered_total counter");
        sb.AppendLine($"telemetry_alerts_triggered_total {Interlocked.Read(ref _alertsTriggered)}");

        sb.AppendLine("# HELP telemetry_dlq_routed_total Poison readings routed to the dead-letter queue.");
        sb.AppendLine("# TYPE telemetry_dlq_routed_total counter");
        sb.AppendLine($"telemetry_dlq_routed_total {Interlocked.Read(ref _deadLettered)}");

        sb.AppendLine("# HELP telemetry_queue_depth Current bounded channel depth.");
        sb.AppendLine("# TYPE telemetry_queue_depth gauge");
        sb.AppendLine($"telemetry_queue_depth {queueDepth}");

        sb.AppendLine("# HELP telemetry_dlq_depth Current dead-letter store depth.");
        sb.AppendLine("# TYPE telemetry_dlq_depth gauge");
        sb.AppendLine($"telemetry_dlq_depth {dlqDepth}");

        return sb.ToString();
    }

    public void Dispose()
    {
        _listener.Dispose();
        _activitySource.Dispose();
    }
}
