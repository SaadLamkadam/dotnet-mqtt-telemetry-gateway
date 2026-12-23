using System.Diagnostics;
using System.Threading.RateLimiting;
using Microsoft.AspNetCore.Mvc;
using TelemetryGateway.Api.Models;
using TelemetryGateway.Api.Services;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddProblemDetails();
builder.Services.AddSingleton<IdempotencyStore>();
builder.Services.AddSingleton<ThresholdAlertEvaluator>();
builder.Services.AddSingleton<TelemetryIngestionQueue>();
builder.Services.AddSingleton<AtomicOutboxWriter>();
builder.Services.AddSingleton<DeadLetterStore>();
builder.Services.AddSingleton<TelemetryDiagnostics>();
builder.Services.AddSingleton<RetryOptions>(_ => new RetryOptions(MaxAttempts: 3, BaseDelayMs: 20));
builder.Services.AddSingleton<ITelemetrySink, LoggingTelemetrySink>();
builder.Services.AddHostedService<TelemetryBackgroundWorker>();

builder.Services.AddRateLimiter(options =>
{
    options.RejectionStatusCode = StatusCodes.Status429TooManyRequests;
    options.GlobalLimiter = PartitionedRateLimiter.Create<HttpContext, string>(httpContext =>
    {
        var siteHeader = httpContext.Request.Headers["X-Tenant-Site"].ToString();
        var partitionKey = string.IsNullOrWhiteSpace(siteHeader) ? "__global__" : siteHeader.Trim().ToLowerInvariant();
        var limit = partitionKey == "__global__" ? 500 : 20;

        return RateLimitPartition.GetTokenBucketLimiter(partitionKey, _ => new TokenBucketRateLimiterOptions
        {
            TokenLimit = limit,
            TokensPerPeriod = limit,
            ReplenishmentPeriod = TimeSpan.FromSeconds(10),
            QueueLimit = 0,
            AutoReplenishment = true,
        });
    });

    options.OnRejected = async (context, cancellationToken) =>
    {
        var diagnostics = context.HttpContext.RequestServices.GetRequiredService<TelemetryDiagnostics>();
        diagnostics.RecordRateLimited();

        context.HttpContext.Response.StatusCode = StatusCodes.Status429TooManyRequests;
        context.HttpContext.Response.Headers["Retry-After"] = "10";
        context.HttpContext.Response.ContentType = "application/problem+json";

        var problem = new ProblemDetails
        {
            Type = "https://httpstatuses.com/429",
            Title = "Too Many Requests",
            Status = StatusCodes.Status429TooManyRequests,
            Detail = "Per-site ingestion token bucket exhausted. Retry after backoff.",
            Instance = context.HttpContext.Request.Path,
        };

        await context.HttpContext.Response.WriteAsJsonAsync(
            problem,
            options: null,
            contentType: "application/problem+json",
            cancellationToken: cancellationToken);
    };
});

var app = builder.Build();

app.Use(async (context, next) =>
{
    context.Response.OnStarting(() =>
    {
        var traceId = Activity.Current?.TraceId.ToString();
        if (!string.IsNullOrEmpty(traceId) && traceId != "00000000000000000000000000000000")
        {
            context.Response.Headers["X-Trace-Id"] = traceId;
        }

        return Task.CompletedTask;
    });

    await next();
});

app.UseRateLimiter();

app.MapGet("/health", (TelemetryIngestionQueue queue, DeadLetterStore dlq) =>
    Results.Ok(new
    {
        status = "healthy",
        service = "dotnet-mqtt-telemetry-gateway",
        version = "1.1.0",
        queueDepth = queue.ApproximateDepth,
        dlqDepth = dlq.TotalCount,
        timestampUtc = DateTimeOffset.UtcNow,
    }));

app.MapGet("/metrics", (TelemetryDiagnostics diagnostics, TelemetryIngestionQueue queue, DeadLetterStore dlq) =>
    Results.Text(
        diagnostics.RenderPrometheusMetrics(queue.ApproximateDepth, dlq.TotalCount),
        "text/plain; version=0.0.4; charset=utf-8"));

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
    TelemetryDiagnostics diagnostics,
    CancellationToken cancellationToken) =>
{
    using var activity = diagnostics.StartIngestActivity(reading.SiteId, reading.Metric);

    // Step 1: Validate payload fields and reject non-finite numeric readings.
    if (string.IsNullOrWhiteSpace(reading.SiteId) ||
        string.IsNullOrWhiteSpace(reading.DeviceId) ||
        string.IsNullOrWhiteSpace(reading.MessageId) ||
        string.IsNullOrWhiteSpace(reading.Metric) ||
        double.IsNaN(reading.Value) ||
        double.IsInfinity(reading.Value))
    {
        diagnostics.RecordRejected();
        return Results.Problem(
            title: "Invalid Telemetry Payload",
            detail: "SiteId, DeviceId, MessageId, Metric, and a finite numeric Value are required.",
            statusCode: StatusCodes.Status400BadRequest,
            type: "https://httpstatuses.com/400");
    }

    // Step 2: Enforce per-site tenant isolation via X-Tenant-Site header.
    var tenantHeader = request.Headers["X-Tenant-Site"].ToString();
    if (!string.IsNullOrWhiteSpace(tenantHeader) &&
        !string.Equals(tenantHeader, reading.SiteId, StringComparison.OrdinalIgnoreCase))
    {
        diagnostics.RecordRejected();
        return Results.Problem(
            title: "Tenant Isolation Violation",
            detail: "Tenant header does not match payload SiteId.",
            statusCode: StatusCodes.Status403Forbidden,
            type: "https://httpstatuses.com/403");
    }

    // Step 3: Suppress duplicate deliveries (at-least-once MQTT/ESB retry safety).
    if (!idempotency.TryRegister(reading.SiteId, reading.MessageId, DateTimeOffset.UtcNow))
    {
        diagnostics.RecordDuplicate();
        return Results.Ok(new IngestResponse(
            Status: "duplicate_suppressed",
            MessageId: reading.MessageId,
            Duplicate: true,
            AlertTriggered: false,
            AlertId: null));
    }

    // Step 4: Evaluate consecutive-breach rules to filter transient sensor spikes.
    var alert = evaluator.Evaluate(reading);
    if (alert is not null)
    {
        diagnostics.RecordAlertTriggered();
    }

    // Step 5: Enqueue to bounded Channel for non-blocking background persistence with retry + DLQ.
    await queue.EnqueueAsync(reading, cancellationToken);
    diagnostics.RecordAccepted();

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
    ThresholdAlertEvaluator evaluator,
    TelemetryDiagnostics diagnostics) =>
{
    var tenantHeader = request.Headers["X-Tenant-Site"].ToString();
    if (!string.IsNullOrWhiteSpace(tenantHeader) &&
        !string.Equals(tenantHeader, siteId, StringComparison.OrdinalIgnoreCase))
    {
        diagnostics.RecordRejected();
        return Results.Problem(
            title: "Cross-Tenant Access Forbidden",
            detail: "Cross-tenant alert access is forbidden.",
            statusCode: StatusCodes.Status403Forbidden,
            type: "https://httpstatuses.com/403");
    }

    var alerts = evaluator.GetAlertsForSite(siteId);
    return Results.Ok(new { siteId, count = alerts.Count, alerts });
});

app.MapGet("/api/v1/sites/{siteId}/dlq", (
    string siteId,
    HttpRequest request,
    DeadLetterStore dlq,
    TelemetryDiagnostics diagnostics) =>
{
    var tenantHeader = request.Headers["X-Tenant-Site"].ToString();
    if (!string.IsNullOrWhiteSpace(tenantHeader) &&
        !string.Equals(tenantHeader, siteId, StringComparison.OrdinalIgnoreCase))
    {
        diagnostics.RecordRejected();
        return Results.Problem(
            title: "Cross-Tenant Access Forbidden",
            detail: "Cross-tenant dead-letter queue access is forbidden.",
            statusCode: StatusCodes.Status403Forbidden,
            type: "https://httpstatuses.com/403");
    }

    var entries = dlq.GetForSite(siteId);
    return Results.Ok(new { siteId, count = entries.Count, entries });
});

app.MapPost("/api/v1/exports/{siteId}/snapshot", async (
    string siteId,
    HttpRequest request,
    ThresholdAlertEvaluator evaluator,
    AtomicOutboxWriter writer,
    TelemetryDiagnostics diagnostics,
    CancellationToken cancellationToken) =>
{
    var tenantHeader = request.Headers["X-Tenant-Site"].ToString();
    if (!string.IsNullOrWhiteSpace(tenantHeader) &&
        !string.Equals(tenantHeader, siteId, StringComparison.OrdinalIgnoreCase))
    {
        diagnostics.RecordRejected();
        return Results.Problem(
            title: "Cross-Tenant Access Forbidden",
            detail: "Cross-tenant export access is forbidden.",
            statusCode: StatusCodes.Status403Forbidden,
            type: "https://httpstatuses.com/403");
    }

    var readings = evaluator.GetReadingsForSite(siteId);
    var manifest = await writer.WriteSnapshotAsync(siteId, readings, cancellationToken);
    return Results.Ok(manifest);
});

app.Run();

public partial class Program
{
}
