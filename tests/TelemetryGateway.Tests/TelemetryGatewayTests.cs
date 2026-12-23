using System.Collections.Concurrent;
using System.Net;
using System.Net.Http.Json;
using System.Security.Cryptography;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using TelemetryGateway.Api.Models;
using TelemetryGateway.Api.Services;
using Xunit;

namespace TelemetryGateway.Tests;

public sealed class TelemetryGatewayTests : IClassFixture<WebApplicationFactory<Program>>
{
    private readonly WebApplicationFactory<Program> _factory;
    private readonly HttpClient _client;

    public TelemetryGatewayTests(WebApplicationFactory<Program> factory)
    {
        _factory = factory;
        _client = factory.CreateClient();
    }

    [Fact]
    public async Task HealthEndpoint_ReturnsHealthy()
    {
        var response = await _client.GetAsync("/health");
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);

        var body = await response.Content.ReadAsStringAsync();
        Assert.Contains("healthy", body);
    }

    [Fact]
    public async Task Ingest_ValidReading_ReturnsAccepted()
    {
        var reading = new SensorReading(
            "site-valletta",
            "meter-01",
            $"msg-{Guid.NewGuid():N}",
            "temperature_c",
            22.4,
            DateTimeOffset.UtcNow);

        var request = new HttpRequestMessage(HttpMethod.Post, "/api/v1/telemetry/ingest")
        {
            Content = JsonContent.Create(reading),
        };
        request.Headers.Add("X-Tenant-Site", "site-valletta");

        var response = await _client.SendAsync(request);
        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);

        var payload = await response.Content.ReadFromJsonAsync<IngestResponse>();
        Assert.NotNull(payload);
        Assert.Equal("accepted", payload.Status);
        Assert.False(payload.Duplicate);
    }

    [Fact]
    public async Task Ingest_DuplicateMessageId_IsSuppressed()
    {
        var messageId = $"dup-{Guid.NewGuid():N}";
        var reading = new SensorReading(
            "site-sliema",
            "meter-02",
            messageId,
            "temperature_c",
            24.1,
            DateTimeOffset.UtcNow);

        var first = await _client.PostAsJsonAsync("/api/v1/telemetry/ingest", reading);
        var second = await _client.PostAsJsonAsync("/api/v1/telemetry/ingest", reading);

        Assert.Equal(HttpStatusCode.Accepted, first.StatusCode);
        Assert.Equal(HttpStatusCode.OK, second.StatusCode);

        var secondBody = await second.Content.ReadFromJsonAsync<IngestResponse>();
        Assert.NotNull(secondBody);
        Assert.True(secondBody.Duplicate);
        Assert.Equal("duplicate_suppressed", secondBody.Status);
    }

    [Fact]
    public void Evaluator_SuppressesSingleSpike_FiresOnConsecutiveBreach()
    {
        var evaluator = new ThresholdAlertEvaluator();
        var t0 = DateTimeOffset.UtcNow;

        var spike = evaluator.Evaluate(new SensorReading("site-a", "d1", "m1", "temperature_c", 31.0, t0));
        Assert.Null(spike);

        var reset = evaluator.Evaluate(new SensorReading("site-a", "d1", "m2", "temperature_c", 23.0, t0.AddSeconds(10)));
        Assert.Null(reset);

        var firstSustained = evaluator.Evaluate(new SensorReading("site-a", "d1", "m3", "temperature_c", 30.5, t0.AddSeconds(20)));
        var secondSustained = evaluator.Evaluate(new SensorReading("site-a", "d1", "m4", "temperature_c", 32.0, t0.AddSeconds(30)));

        Assert.Null(firstSustained);
        Assert.NotNull(secondSustained);
        Assert.Equal("warning", secondSustained.Severity);
        Assert.Equal(2, secondSustained.ConsecutiveBreaches);
    }

    [Fact]
    public async Task AlertsEndpoint_EnforcesTenantIsolation()
    {
        var request = new HttpRequestMessage(HttpMethod.Get, "/api/v1/sites/site-beta/alerts");
        request.Headers.Add("X-Tenant-Site", "site-alpha");

        var response = await _client.SendAsync(request);
        Assert.Equal(HttpStatusCode.Forbidden, response.StatusCode);
    }

    [Fact]
    public async Task Ingest_InvalidPayload_ReturnsBadRequest()
    {
        var reading = new SensorReading("", "meter-x", "m-bad", "temperature_c", 20.0, DateTimeOffset.UtcNow);
        var response = await _client.PostAsJsonAsync("/api/v1/telemetry/ingest", reading);
        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
    }

    [Fact]
    public async Task AtomicOutboxWriter_WritesFileAndMatchingSha256Manifest()
    {
        var tempRoot = Path.Combine(Path.GetTempPath(), $"gw-test-{Guid.NewGuid():N}");
        try
        {
            var writer = new AtomicOutboxWriter(tempRoot);
            var readings = new[]
            {
                new SensorReading("site-gzira", "dev-1", "m-1", "power_kw", 48.2, DateTimeOffset.UtcNow),
            };

            var manifest = await writer.WriteSnapshotAsync("site-gzira", readings, CancellationToken.None);
            var filePath = Path.Combine(tempRoot, "site-gzira", manifest.FileName);
            var manifestPath = Path.Combine(tempRoot, "site-gzira", manifest.ManifestFileName);

            Assert.True(File.Exists(filePath));
            Assert.True(File.Exists(manifestPath));
            Assert.Equal(1, manifest.RecordCount);

            var actualBytes = await File.ReadAllBytesAsync(filePath);
            var actualHash = Convert.ToHexStringLower(SHA256.HashData(actualBytes));
            Assert.Equal(actualHash, manifest.Sha256);
        }
        finally
        {
            if (Directory.Exists(tempRoot))
            {
                Directory.Delete(tempRoot, recursive: true);
            }
        }
    }

    [Fact]
    public async Task ExportSnapshotEndpoint_ReturnsManifestForSite()
    {
        var reading = new SensorReading(
            "site-export",
            "meter-09",
            $"exp-{Guid.NewGuid():N}",
            "power_kw",
            88.5,
            DateTimeOffset.UtcNow);

        await _client.PostAsJsonAsync("/api/v1/telemetry/ingest", reading);

        var request = new HttpRequestMessage(HttpMethod.Post, "/api/v1/exports/site-export/snapshot");
        request.Headers.Add("X-Tenant-Site", "site-export");

        var response = await _client.SendAsync(request);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);

        var manifest = await response.Content.ReadFromJsonAsync<OutboxExportManifest>();
        Assert.NotNull(manifest);
        Assert.Equal("site-export", manifest.SiteId);
        Assert.True(manifest.RecordCount >= 1);
        Assert.Equal(64, manifest.Sha256.Length);
    }

    [Fact]
    public async Task RulesEndpoint_ReturnsConfiguredThresholds()
    {
        var response = await _client.GetAsync("/api/v1/rules");
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);

        var body = await response.Content.ReadAsStringAsync();
        Assert.Contains("temperature_c", body);
        Assert.Contains("power_kw", body);
    }

    [Fact]
    public async Task Ingest_TenantHeaderMismatch_ReturnsForbidden()
    {
        var reading = new SensorReading(
            "site-target",
            "meter-07",
            $"mis-{Guid.NewGuid():N}",
            "temperature_c",
            21.0,
            DateTimeOffset.UtcNow);

        var request = new HttpRequestMessage(HttpMethod.Post, "/api/v1/telemetry/ingest")
        {
            Content = JsonContent.Create(reading),
        };
        request.Headers.Add("X-Tenant-Site", "site-other");

        var response = await _client.SendAsync(request);
        Assert.Equal(HttpStatusCode.Forbidden, response.StatusCode);
    }

    [Fact]
    public async Task Ingest_InvalidPayload_ReturnsRfc7807ProblemDetails()
    {
        var reading = new SensorReading("", "meter-x", "m-rfc7807", "temperature_c", 20.0, DateTimeOffset.UtcNow);
        var response = await _client.PostAsJsonAsync("/api/v1/telemetry/ingest", reading);

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Equal("application/problem+json", response.Content.Headers.ContentType?.MediaType);

        var problem = await response.Content.ReadFromJsonAsync<ProblemDetails>();
        Assert.NotNull(problem);
        Assert.Equal(400, problem.Status);
    }

    [Fact]
    public async Task Ingest_PropagatesW3CTraceparent_ToResponseHeader()
    {
        const string expectedTraceId = "4bf92f3577b34da6a3ce929d0e0e4736";
        var reading = new SensorReading(
            "site-trace",
            "meter-04",
            $"trc-{Guid.NewGuid():N}",
            "temperature_c",
            22.0,
            DateTimeOffset.UtcNow);

        var request = new HttpRequestMessage(HttpMethod.Post, "/api/v1/telemetry/ingest")
        {
            Content = JsonContent.Create(reading),
        };
        request.Headers.Add("traceparent", $"00-{expectedTraceId}-00f067aa0ba902b7-01");

        var response = await _client.SendAsync(request);
        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        Assert.True(response.Headers.TryGetValues("X-Trace-Id", out var traceValues));
        Assert.Equal(expectedTraceId, traceValues.Single());
    }

    [Fact]
    public async Task MetricsEndpoint_ExposesPrometheusCounters()
    {
        var response = await _client.GetAsync("/metrics");
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Equal("text/plain", response.Content.Headers.ContentType?.MediaType);

        var body = await response.Content.ReadAsStringAsync();
        Assert.Contains("telemetry_ingest_accepted_total", body);
        Assert.Contains("telemetry_ingest_duplicates_total", body);
        Assert.Contains("telemetry_dlq_routed_total", body);
    }

    [Fact]
    public async Task Ingest_ExceedingPerSiteTokenBucket_Returns429ProblemDetailsWithRetryAfter()
    {
        HttpResponseMessage? rateLimited = null;
        for (var i = 0; i < 25; i++)
        {
            var reading = new SensorReading(
                "site-flood",
                "meter-flood",
                $"flood-{i}-{Guid.NewGuid():N}",
                "temperature_c",
                21.0 + i * 0.1,
                DateTimeOffset.UtcNow);

            var request = new HttpRequestMessage(HttpMethod.Post, "/api/v1/telemetry/ingest")
            {
                Content = JsonContent.Create(reading),
            };
            request.Headers.Add("X-Tenant-Site", "site-flood");

            var response = await _client.SendAsync(request);
            if (response.StatusCode == HttpStatusCode.TooManyRequests)
            {
                rateLimited = response;
                break;
            }
        }

        Assert.NotNull(rateLimited);
        Assert.True(rateLimited.Headers.Contains("Retry-After"));
        Assert.Equal("application/problem+json", rateLimited.Content.Headers.ContentType?.MediaType);
        var problem = await rateLimited.Content.ReadFromJsonAsync<ProblemDetails>();
        Assert.NotNull(problem);
        Assert.Equal(429, problem.Status);
    }

    [Fact]
    public async Task BackgroundWorker_RetriesFailingSinkThreeTimes_ThenRoutesToDlq()
    {
        var sink = new FlakyTestSink("msg-poison");
        using var customFactory = _factory.WithWebHostBuilder(builder =>
        {
            builder.ConfigureTestServices(services =>
            {
                services.RemoveAll<ITelemetrySink>();
                services.RemoveAll<RetryOptions>();
                services.AddSingleton(new RetryOptions(MaxAttempts: 3, BaseDelayMs: 5));
                services.AddSingleton<ITelemetrySink>(sink);
            });
        });

        using var client = customFactory.CreateClient();
        var poison = new SensorReading("site-dlq", "meter-d1", "msg-poison", "temperature_c", 25.0, DateTimeOffset.UtcNow);
        var healthy = new SensorReading("site-dlq", "meter-d1", "msg-ok", "temperature_c", 22.0, DateTimeOffset.UtcNow);

        var r1 = await client.PostAsJsonAsync("/api/v1/telemetry/ingest", poison);
        var r2 = await client.PostAsJsonAsync("/api/v1/telemetry/ingest", healthy);
        Assert.Equal(HttpStatusCode.Accepted, r1.StatusCode);
        Assert.Equal(HttpStatusCode.Accepted, r2.StatusCode);

        DlqPayload? dlqPayload = null;
        for (var i = 0; i < 30; i++)
        {
            var req = new HttpRequestMessage(HttpMethod.Get, "/api/v1/sites/site-dlq/dlq");
            req.Headers.Add("X-Tenant-Site", "site-dlq");
            var res = await client.SendAsync(req);
            res.EnsureSuccessStatusCode();
            dlqPayload = await res.Content.ReadFromJsonAsync<DlqPayload>();
            if (dlqPayload is not null && dlqPayload.Count >= 1 && sink.PersistedIds.Contains("msg-ok"))
            {
                break;
            }

            await Task.Delay(50);
        }

        Assert.NotNull(dlqPayload);
        Assert.Single(dlqPayload.Entries);
        Assert.Equal("msg-poison", dlqPayload.Entries[0].Reading.MessageId);
        Assert.Equal(3, dlqPayload.Entries[0].Attempts);
        Assert.Contains("msg-ok", sink.PersistedIds);
    }

    [Fact]
    public async Task DlqEndpoint_EnforcesTenantIsolation()
    {
        var request = new HttpRequestMessage(HttpMethod.Get, "/api/v1/sites/site-secret/dlq");
        request.Headers.Add("X-Tenant-Site", "site-other");

        var response = await _client.SendAsync(request);
        Assert.Equal(HttpStatusCode.Forbidden, response.StatusCode);
        Assert.Equal("application/problem+json", response.Content.Headers.ContentType?.MediaType);
    }

    private sealed record DlqPayload(string SiteId, int Count, List<DeadLetterEntry> Entries);

    private sealed class FlakyTestSink(string poisonMessageId) : ITelemetrySink
    {
        public ConcurrentBag<string> PersistedIds { get; } = new();

        public ValueTask PersistAsync(SensorReading reading, CancellationToken cancellationToken)
        {
            if (reading.MessageId == poisonMessageId)
            {
                throw new InvalidOperationException("Simulated transient storage outage.");
            }

            PersistedIds.Add(reading.MessageId);
            return ValueTask.CompletedTask;
        }
    }
}
