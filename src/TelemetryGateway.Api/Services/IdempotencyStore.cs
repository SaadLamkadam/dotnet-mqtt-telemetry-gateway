using System.Collections.Concurrent;

namespace TelemetryGateway.Api.Services;

/// <summary>
/// Thread-safe idempotency store that suppresses duplicate deliveries
/// from at-least-once MQTT brokers, ESB queues, or webhook retries.
/// </summary>
public sealed class IdempotencyStore
{
    private readonly ConcurrentDictionary<string, DateTimeOffset> _seen = new(StringComparer.Ordinal);
    private readonly TimeSpan _ttl;

    public IdempotencyStore(TimeSpan? ttl = null)
    {
        _ttl = ttl ?? TimeSpan.FromHours(24);
    }

    public bool TryRegister(string siteId, string messageId, DateTimeOffset nowUtc)
    {
        PruneExpired(nowUtc);
        var key = $"{siteId}:{messageId}";
        return _seen.TryAdd(key, nowUtc);
    }

    private void PruneExpired(DateTimeOffset nowUtc)
    {
        if (_seen.Count < 4096)
        {
            return;
        }

        foreach (var pair in _seen)
        {
            if (nowUtc - pair.Value > _ttl)
            {
                _seen.TryRemove(pair.Key, out _);
            }
        }
    }
}
