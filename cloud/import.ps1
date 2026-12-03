# Download immutable snapshots using the signed-in operator's gcloud identity.
[CmdletBinding()]
param([string]$Bucket = 'nordic-grid-arin-collector-captures')
$ErrorActionPreference = 'Stop'
Push-Location (Join-Path $PSScriptRoot '..')
try {
    $cache = (New-Item -ItemType Directory -Force -Path '.cloud-captures').FullName
    gcloud storage rsync "gs://$Bucket/captures" $cache --quiet
    if ($LASTEXITCODE) { throw 'Cloud snapshot download failed' }
    docker compose up -d spark-iceberg
    if ($LASTEXITCODE) { throw 'Local Spark startup failed' }
    docker compose run --rm --no-deps -T -e ENTSOE_API_KEY= -v "${cache}:/captures:ro" dagster job execute -m nordic_grid.orchestration -j import_cloud_captures
    if ($LASTEXITCODE) { throw 'Cloud capture import failed' }
} finally {
    Pop-Location
}
