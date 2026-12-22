using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using TelemetryGateway.Api.Models;

namespace TelemetryGateway.Api.Services;

/// <summary>
/// Writes managed file transfer (MFT) batch exports atomically via temporary file
/// rename alongside a SHA-256 manifest checksum to prevent partial downstream reads.
/// </summary>
public sealed class AtomicOutboxWriter
{
    private readonly string _outboxRoot;

    public AtomicOutboxWriter(string? outboxRoot = null)
    {
        _outboxRoot = outboxRoot ?? Path.Combine(Path.GetTempPath(), "telemetry-gateway-outbox");
        Directory.CreateDirectory(_outboxRoot);
    }

    public string OutboxRoot => _outboxRoot;

    public async Task<OutboxExportManifest> WriteSnapshotAsync(
        string siteId,
        IReadOnlyList<SensorReading> readings,
        CancellationToken cancellationToken)
    {
        var safeSite = SanitizeSegment(siteId);
        var siteDir = Path.Combine(_outboxRoot, safeSite);
        Directory.CreateDirectory(siteDir);

        var stamp = DateTimeOffset.UtcNow;
        var fileName = $"{safeSite}_{stamp:yyyyMMddTHHmmssfffZ}.json";
        var manifestFileName = $"{fileName}.sha256.json";
        var targetPath = Path.Combine(siteDir, fileName);
        var tempPath = $"{targetPath}.tmp";

        var json = JsonSerializer.Serialize(readings, new JsonSerializerOptions { WriteIndented = true });
        var bytes = Encoding.UTF8.GetBytes(json);

        await File.WriteAllBytesAsync(tempPath, bytes, cancellationToken);
        File.Move(tempPath, targetPath, overwrite: true);

        var hashBytes = SHA256.HashData(bytes);
        var sha256 = Convert.ToHexStringLower(hashBytes);

        var manifest = new OutboxExportManifest(
            SiteId: siteId,
            FileName: fileName,
            ManifestFileName: manifestFileName,
            RecordCount: readings.Count,
            Sha256: sha256,
            ExportedAtUtc: stamp);

        var manifestPath = Path.Combine(siteDir, manifestFileName);
        var manifestTemp = $"{manifestPath}.tmp";
        var manifestJson = JsonSerializer.Serialize(manifest, new JsonSerializerOptions { WriteIndented = true });
        await File.WriteAllTextAsync(manifestTemp, manifestJson, cancellationToken);
        File.Move(manifestTemp, manifestPath, overwrite: true);

        return manifest;
    }

    private static string SanitizeSegment(string value)
    {
        var clean = new string(value.Where(c => char.IsLetterOrDigit(c) || c == '-' || c == '_').ToArray());
        return string.IsNullOrWhiteSpace(clean) ? "unknown-site" : clean;
    }
}
