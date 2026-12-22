using TelemetryGateway.Api.Models;
using TelemetryGateway.Api.Services;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddSingleton<IdempotencyStore>();
builder.Services.AddSingleton<ThresholdAlertEvaluator>();
builder.Services.AddSingleton<TelemetryIngestionQueue>();
builder.Services.AddSingleton<AtomicOutboxWriter>();
builder.Services.AddHostedService<TelemetryBackgroundWorker>();

var app = builder.Build();

app.MapGet("/health", (TelemetryIngestionQueue queue) =>
    Results.Ok(new
    {
        status = "healthy",
        service = "dotnet-mqtt-telemetry-gateway",
        queueDepth = queue.ApproximateDepth,
        timestampUtc = DateTimeOffset.UtcNow,
    }));

app.MapGet("/api/v1/rules", (ThresholdAlertEvaluator evaluator) =>
{
    var rules = evaluator.GetRules();
    return Results.Ok(new { count = rules.Count, rules });
});

app.MapPost("/api/v1/telemetry/ingest", async (
    SensorReading reading,
    HttpRequest request,
    IdempotencyStore idempotency,
    ThresholdAlertEvaluator evaluator,
    TelemetryIngestionQueue queue,
    CancellationToken cancellationToken) =>
{
    if (string.IsNullOrWhiteSpace(reading.SiteId) ||
        string.IsNullOrWhiteSpace(reading.DeviceId) ||
        string.IsNullOrWhiteSpace(reading.MessageId) ||
        string.IsNullOrWhiteSpace(reading.Metric) ||
        double.IsNaN(reading.Value) ||
        double.IsInfinity(reading.Value))
    {
        return Results.BadRequest(new { error = "Invalid telemetry reading payload." });
    }

    var tenantHeader = request.Headers["X-Tenant-Site"].ToString();
    if (!string.IsNullOrWhiteSpace(tenantHeader) &&
        !string.Equals(tenantHeader, reading.SiteId, StringComparison.OrdinalIgnoreCase))
    {
        return Results.Json(
            new { error = "Tenant header does not match payload SiteId." },
            statusCode: StatusCodes.Status403Forbidden);
    }

    if (!idempotency.TryRegister(reading.SiteId, reading.MessageId, DateTimeOffset.UtcNow))
    {
        return Results.Ok(new IngestResponse(
            Status: "duplicate_suppressed",
            MessageId: reading.MessageId,
            Duplicate: true,
            AlertTriggered: false,
            AlertId: null));
    }

    var alert = evaluator.Evaluate(reading);
    await queue.EnqueueAsync(reading, cancellationToken);

    return Results.Accepted(
        value: new IngestResponse(
            Status: "accepted",
            MessageId: reading.MessageId,
            Duplicate: false,
            AlertTriggered: alert is not null,
            AlertId: alert?.AlertId));
});

app.MapGet("/api/v1/sites/{siteId}/alerts", (
    string siteId,
    HttpRequest request,
    ThresholdAlertEvaluator evaluator) =>
{
    var tenantHeader = request.Headers["X-Tenant-Site"].ToString();
    if (!string.IsNullOrWhiteSpace(tenantHeader) &&
        !string.Equals(tenantHeader, siteId, StringComparison.OrdinalIgnoreCase))
    {
        return Results.Json(
            new { error = "Cross-tenant alert access is forbidden." },
            statusCode: StatusCodes.Status403Forbidden);
    }

    var alerts = evaluator.GetAlertsForSite(siteId);
    return Results.Ok(new { siteId, count = alerts.Count, alerts });
});

app.MapPost("/api/v1/exports/{siteId}/snapshot", async (
    string siteId,
    HttpRequest request,
    ThresholdAlertEvaluator evaluator,
    AtomicOutboxWriter writer,
    CancellationToken cancellationToken) =>
{
    var tenantHeader = request.Headers["X-Tenant-Site"].ToString();
    if (!string.IsNullOrWhiteSpace(tenantHeader) &&
        !string.Equals(tenantHeader, siteId, StringComparison.OrdinalIgnoreCase))
    {
        return Results.Json(
            new { error = "Cross-tenant export access is forbidden." },
            statusCode: StatusCodes.Status403Forbidden);
    }

    var readings = evaluator.GetReadingsForSite(siteId);
    var manifest = await writer.WriteSnapshotAsync(siteId, readings, cancellationToken);
    return Results.Ok(manifest);
});

app.Run();

public partial class Program
{
}
