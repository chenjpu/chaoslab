param(
  # Recent N-2 support matrix: current, N-1, and N-2 (NATS skipped 2.13, so N-2 is 2.12.15).
  [string[]]$Images = @(
    "nats:2.12.15",
    "nats:2.14.11",
    "nats:2.15.4"
  )
)
$ErrorActionPreference = "Stop"
$root = Resolve-Path (Join-Path $PSScriptRoot "..\..")
Push-Location $root
$results = @()
try {
  foreach ($image in $Images) {
    $env:NATS_IMAGE = $image
    Write-Host "=== $image ==="
    docker compose -f deploy/docker/docker-compose.yml up -d | Out-Null
    try {
      Start-Sleep -Seconds 2
      $safe = $image -replace '[:/]', '-'
      $out = "artifacts/version-probe-$safe.json"
      go run ./cmd/versionprobe --label $image `
        --urls nats://127.0.0.1:14222,nats://127.0.0.1:14223,nats://127.0.0.1:14224 `
        --out $out
      if (Test-Path $out) {
        $results += Get-Content $out -Raw | ConvertFrom-Json
      }
    } finally {
      docker compose -f deploy/docker/docker-compose.yml down -v 2>$null | Out-Null
      Remove-Item Env:NATS_IMAGE -ErrorAction SilentlyContinue
    }
  }
  $results | Format-Table label, version, max_payload, headers_supported, header_roundtrip, no_responders_status, local_oversize_rejected, local_conn_alive, raw_oversize_rejected, raw_oversize_conn_closed -AutoSize
} finally {
  Pop-Location
}
