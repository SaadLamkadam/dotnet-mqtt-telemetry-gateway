using System.Collections.Concurrent;
using TelemetryGateway.Api.Models;

namespace TelemetryGateway.Api.Services;

/// <summary>
/// Evaluates telemetry readings per tenant site with consecutive-breach windows
/// to suppress transient sensor dropouts and reduce manual alert triage.
/// </summary>
public sealed class ThresholdAlertEvaluator
{
    private readonly ConcurrentDictionary<string, ThresholdRule> _rules = new(StringComparer.OrdinalIgnoreCase);
    private readonly ConcurrentDictionary<string, int> _breachCounts = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, ConcurrentQueue<TelemetryAlert>> _alertsBySite = new(StringComparer.OrdinalIgnoreCase);
    private readonly ConcurrentDictionary<string, ConcurrentQueue<SensorReading>> _readingsBySite = new(StringComparer.OrdinalIgnoreCase);

    public ThresholdAlertEvaluator()
    {
        _rules["temperature_c"] = new ThresholdRule("temperature_c", 28.0, 2, "warning");
        _rules["power_kw"] = new ThresholdRule("power_kw", 120.0, 2, "critical");
        _rules["humidity_pct"] = new ThresholdRule("humidity_pct", 80.0, 3, "warning");
    }

    public TelemetryAlert? Evaluate(SensorReading reading)
    {
        var readings = _readingsBySite.GetOrAdd(reading.SiteId, _ => new ConcurrentQueue<SensorReading>());
        readings.Enqueue(reading);
        while (readings.Count > 500 && readings.TryDequeue(out _))
        {
        }

        if (!_rules.TryGetValue(reading.Metric, out var rule))
        {
            return null;
        }

        var streakKey = $"{reading.SiteId}:{reading.DeviceId}:{reading.Metric}";
        if (reading.Value <= rule.MaxValue)
        {
            _breachCounts[streakKey] = 0;
            return null;
        }

        var count = _breachCounts.AddOrUpdate(streakKey, 1, (_, prev) => prev + 1);
        if (count < rule.RequiredConsecutiveBreaches)
        {
            return null;
        }

        var alert = new TelemetryAlert(
            AlertId: $"alt_{Guid.NewGuid():N}"[..16],
            SiteId: reading.SiteId,
            DeviceId: reading.DeviceId,
            Metric: reading.Metric,
            TriggerValue: reading.Value,
            ThresholdValue: rule.MaxValue,
            ConsecutiveBreaches: count,
            TriggeredAtUtc: reading.TimestampUtc,
            Severity: rule.Severity);

        var siteAlerts = _alertsBySite.GetOrAdd(reading.SiteId, _ => new ConcurrentQueue<TelemetryAlert>());
        siteAlerts.Enqueue(alert);
        while (siteAlerts.Count > 200 && siteAlerts.TryDequeue(out _))
        {
        }

        return alert;
    }

    public IReadOnlyList<TelemetryAlert> GetAlertsForSite(string siteId)
    {
        if (!_alertsBySite.TryGetValue(siteId, out var queue))
        {
            return [];
        }

        return queue.ToArray();
    }

    public IReadOnlyList<SensorReading> GetReadingsForSite(string siteId)
    {
        if (!_readingsBySite.TryGetValue(siteId, out var queue))
        {
            return [];
        }

        return queue.ToArray();
    }

    public IReadOnlyList<ThresholdRule> GetRules() => _rules.Values.ToArray();
}
