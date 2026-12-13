param(
    [Parameter(Position = 0)]
    [ValidateSet("up", "down", "status", "build-worker", "worker", "detect", "logs")]
    [string]$Action = "up",

    [Parameter(ValueFromRemainingArguments = $true)]
    [string[]]$ExtraArgs
)

$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $MyInvocation.MyCommand.Path

# Load .env
$EnvFile = Join-Path $Root ".env"
if (Test-Path $EnvFile) {
    Get-Content $EnvFile | ForEach-Object {
        $line = $_.Trim()
        if ($line -and -not $line.StartsWith("#") -and $line.Contains("=")) {
            $parts = $line.Split("=", 2)
            $key = $parts[0].Trim()
            $val = $parts[1].Trim()
            [System.Environment]::SetEnvironmentVariable($key, $val, "Process")
        }
    }
}

$PgDb       = if ($env:POSTGRES_DB) { $env:POSTGRES_DB } else { "deforest" }
$PgUser     = if ($env:POSTGRES_USER) { $env:POSTGRES_USER } else { "postgres" }
$PgPass     = if ($env:POSTGRES_PASSWORD) { $env:POSTGRES_PASSWORD } else { "postgres123" }
$PgPort     = if ($env:POSTGRES_PORT) { $env:POSTGRES_PORT } else { "5432" }

$MinioUser    = if ($env:MINIO_ROOT_USER) { $env:MINIO_ROOT_USER } else { "minioadmin" }
$MinioPass    = if ($env:MINIO_ROOT_PASSWORD) { $env:MINIO_ROOT_PASSWORD } else { "minioadmin123" }
$MinioBucket  = if ($env:MINIO_BUCKET) { $env:MINIO_BUCKET } else { "deforest-cogs" }
$MinioApiPort = if ($env:MINIO_API_PORT) { $env:MINIO_API_PORT } else { "9000" }
$MinioConPort = if ($env:MINIO_CONSOLE_PORT) { $env:MINIO_CONSOLE_PORT } else { "9001" }

$TitilerPort = if ($env:TITILER_PORT) { $env:TITILER_PORT } else { "8000" }
$StacApiPort = if ($env:STAC_API_PORT) { $env:STAC_API_PORT } else { "8080" }
$MartinPort  = if ($env:MARTIN_PORT) { $env:MARTIN_PORT } else { "3000" }
$WebPort     = if ($env:WEB_PORT) { $env:WEB_PORT } else { "8088" }
$ApiPort     = if ($env:API_PORT) { $env:API_PORT } else { "8090" }

$LocalStacCol = if ($env:LOCAL_STAC_COLLECTION) { $env:LOCAL_STAC_COLLECTION } else { "sentinel-2-ndvi" }
$StacUrl      = if ($env:STAC_API_URL) { $env:STAC_API_URL } else { "https://earth-search.aws.element84.com/v1" }
$DefaultBbox  = if ($env:DEFAULT_BBOX) { $env:DEFAULT_BBOX } else { "101.40,0.40,101.55,0.55" }
$DefaultStart = if ($env:DEFAULT_START_DATE) { $env:DEFAULT_START_DATE } else { "2025-01-01" }
$DefaultEnd   = if ($env:DEFAULT_END_DATE) { $env:DEFAULT_END_DATE } else { "2025-06-30" }
$DefaultCloud = if ($env:DEFAULT_MAX_CLOUD) { $env:DEFAULT_MAX_CLOUD } else { "30" }

$StacCollection      = if ($env:STAC_COLLECTION) { $env:STAC_COLLECTION } else { "sentinel-2-c1-l2a" }
$LocalStacComposites = if ($env:LOCAL_STAC_COLLECTION_COMPOSITES) { $env:LOCAL_STAC_COLLECTION_COMPOSITES } else { "sentinel-2-composites" }
$LocalStacAlerts     = if ($env:LOCAL_STAC_COLLECTION_ALERTS) { $env:LOCAL_STAC_COLLECTION_ALERTS } else { "deforestation-delta" }
$PublicWebUrl        = if ($env:PUBLIC_WEB_URL) { $env:PUBLIC_WEB_URL } else { "http://localhost:$WebPort" }
$IoWorkers           = if ($env:IO_WORKERS) { $env:IO_WORKERS } else { "4" }
$MaxAoiPixels        = if ($env:MAX_AOI_PIXELS) { $env:MAX_AOI_PIXELS } else { "30000000" }
$MaxQueuedJobs       = if ($env:MAX_QUEUED_JOBS) { $env:MAX_QUEUED_JOBS } else { "5" }
$ApiKey              = if ($env:API_KEY) { $env:API_KEY } else { "" }
$JobsDir             = Join-Path $Root "jobs"

$Network = "deforest-net"
$PgVol   = "deforest-pgstac-data"
$MnVol   = "deforest-minio-data"

function Ensure-Exists {
    param([string]$Kind, [string]$Name)
    podman $Kind exists $Name 2>$null
    if ($LASTEXITCODE -ne 0) {
        podman $Kind create $Name | Out-Null
    }
}

function Remove-ContainerIfExists {
    param([string]$Name)
    podman container exists $Name 2>$null
    if ($LASTEXITCODE -eq 0) {
        podman rm -f $Name | Out-Null
    }
}

function Wait-ForPostgis {
    Write-Host "Menunggu pgSTAC / PostGIS siap..." -ForegroundColor Cyan
    for ($i = 0; $i -lt 45; $i++) {
        podman exec deforest-postgis pg_isready -U $PgUser -d $PgDb *> $null
        if ($LASTEXITCODE -eq 0) {
            Write-Host "  pgSTAC siap." -ForegroundColor Green
            return
        }
        Start-Sleep -Seconds 2
    }
    throw "pgSTAC tidak kunjung siap. Cek log: .\run.ps1 logs deforest-postgis"
}

function Wait-ForHttp {
    param([string]$Name, [string]$Url)
    Write-Host "Menunggu $Name siap..." -ForegroundColor Cyan
    for ($i = 0; $i -lt 30; $i++) {
        try {
            $resp = Invoke-WebRequest -Uri $Url -UseBasicParsing -TimeoutSec 2
            if ($resp.StatusCode -ge 200 -and $resp.StatusCode -lt 400) {
                Write-Host "  $Name siap." -ForegroundColor Green
                return
            }
        } catch {
            # Masih startup, coba lagi
        }
        Start-Sleep -Seconds 2
    }
    throw "$Name tidak kunjung siap di $Url."
}

switch ($Action) {
    "up" {
        Ensure-Exists network $Network
        Ensure-Exists volume $PgVol
        Ensure-Exists volume $MnVol

        $DbInitFile = Join-Path $Root "db\init\01_schema.sql"

        Write-Host "[1/6] Menjalankan pgSTAC (PostgreSQL + PostGIS + pgSTAC)..." -ForegroundColor Cyan
        Remove-ContainerIfExists deforest-postgis
        podman run -d --name deforest-postgis --network $Network `
            -e "POSTGRES_DB=$PgDb" `
            -e "POSTGRES_USER=$PgUser" `
            -e "POSTGRES_PASSWORD=$PgPass" `
            -e "POSTGRES_HOST_AUTH_METHOD=md5" `
            -p "${PgPort}:5432" `
            -v "${PgVol}:/var/lib/postgresql/data" `
            -v "${DbInitFile}:/docker-entrypoint-initdb.d/99_deforest_schema.sql:ro" `
            ghcr.io/stac-utils/pgstac:v0.8.5 | Out-Null
        if ($LASTEXITCODE -ne 0) { throw "Gagal menjalankan pgSTAC." }

        Write-Host "[2/6] Menjalankan MinIO (Chainguard)..." -ForegroundColor Cyan
        Remove-ContainerIfExists deforest-minio
        podman run -d --name deforest-minio --network $Network `
            -e "MINIO_ROOT_USER=$MinioUser" `
            -e "MINIO_ROOT_PASSWORD=$MinioPass" `
            -p "${MinioApiPort}:9000" `
            -p "${MinioConPort}:9001" `
            -v "${MnVol}:/data" `
            cgr.dev/chainguard/minio:latest server /data --console-address ":9001" | Out-Null
        if ($LASTEXITCODE -ne 0) { throw "Gagal menjalankan MinIO." }

        Wait-ForPostgis
        Wait-ForHttp "MinIO" "http://localhost:${MinioApiPort}/minio/health/live"

        Write-Host "[3/6] Membuat bucket MinIO '$MinioBucket'..." -ForegroundColor Cyan
        $mcHost = "http://${MinioUser}:${MinioPass}@deforest-minio:9000"
        podman run --rm --network $Network `
            -e "MC_HOST_local=$mcHost" `
            cgr.dev/chainguard/minio-client:latest mb --ignore-existing "local/$MinioBucket"
        if ($LASTEXITCODE -ne 0) { throw "Gagal membuat bucket MinIO '$MinioBucket'." }
        podman run --rm --network $Network `
            -e "MC_HOST_local=$mcHost" `
            cgr.dev/chainguard/minio-client:latest anonymous set download "local/$MinioBucket"
        if ($LASTEXITCODE -ne 0) { throw "Gagal set policy download bucket '$MinioBucket'." }

        Write-Host "[4/6] Menjalankan STAC FastAPI (stac-fastapi-pgstac)..." -ForegroundColor Cyan
        Remove-ContainerIfExists deforest-stac-api
        podman run -d --name deforest-stac-api --network $Network `
            -e "ENVIRONMENT=production" `
            -e "POSTGRES_USER=$PgUser" `
            -e "POSTGRES_PASS=$PgPass" `
            -e "POSTGRES_DBNAME=$PgDb" `
            -e "POSTGRES_DB=$PgDb" `
            -e "POSTGRES_HOST_READER=deforest-postgis" `
            -e "POSTGRES_HOST_WRITER=deforest-postgis" `
            -e "POSTGRES_HOST=deforest-postgis" `
            -e "POSTGRES_PORT=5432" `
            -e "PGUSER=$PgUser" `
            -e "PGPASSWORD=$PgPass" `
            -e "PGDATABASE=$PgDb" `
            -e "PGHOST=deforest-postgis" `
            -e "PGPORT=5432" `
            -e "ENABLE_TRANSACTIONS_EXTENSIONS=true" `
            -e "USE_API_HYDRATE=true" `
            -p "${StacApiPort}:8080" `
            ghcr.io/stac-utils/stac-fastapi-pgstac:latest `
            uvicorn stac_fastapi.pgstac.app:create_app --factory --host 0.0.0.0 --port 8080 | Out-Null
        if ($LASTEXITCODE -ne 0) { throw "Gagal menjalankan stac-fastapi-pgstac." }

        Write-Host "[5/6] Menjalankan TiTiler-PgSTAC..." -ForegroundColor Cyan
        Remove-ContainerIfExists deforest-titiler
        podman run -d --name deforest-titiler --network $Network `
            -e "POSTGRES_USER=$PgUser" `
            -e "POSTGRES_PASSWORD=$PgPass" `
            -e "POSTGRES_PASS=$PgPass" `
            -e "POSTGRES_DBNAME=$PgDb" `
            -e "POSTGRES_DB=$PgDb" `
            -e "POSTGRES_HOST=deforest-postgis" `
            -e "POSTGRES_PORT=5432" `
            -e "PGUSER=$PgUser" `
            -e "PGPASSWORD=$PgPass" `
            -e "PGDATABASE=$PgDb" `
            -e "PGHOST=deforest-postgis" `
            -e "PGPORT=5432" `
            -e "AWS_ACCESS_KEY_ID=$MinioUser" `
            -e "AWS_SECRET_ACCESS_KEY=$MinioPass" `
            -e "AWS_REGION=us-east-1" `
            -e "AWS_S3_ENDPOINT=deforest-minio:9000" `
            -e "AWS_HTTPS=NO" `
            -e "AWS_VIRTUAL_HOSTING=FALSE" `
            -e "CPL_VSIL_CURL_ALLOWED_EXTENSIONS=.tif,.tiff" `
            -e "GDAL_DISABLE_READDIR_ON_OPEN=EMPTY_DIR" `
            -e "GDAL_HTTP_MERGE_CONSECUTIVE_RANGES=YES" `
            -e "TITILER_PGSTAC_API_CORS_ORIGINS=*" `
            -p "${TitilerPort}:8000" `
            ghcr.io/stac-utils/titiler-pgstac:latest `
            uvicorn titiler.pgstac.main:app --host 0.0.0.0 --port 8000 | Out-Null
        if ($LASTEXITCODE -ne 0) { throw "Gagal menjalankan titiler-pgstac." }

        Write-Host "[6/7] Menjalankan Martin (Vector Tiles)..." -ForegroundColor Cyan
        Remove-ContainerIfExists deforest-martin
        podman run -d --name deforest-martin --network $Network `
            -p "${MartinPort}:3000" `
            ghcr.io/maplibre/martin:v0.15.0 `
            --listen-addresses 0.0.0.0:3000 `
            "postgres://${PgUser}:${PgPass}@deforest-postgis:5432/${PgDb}" | Out-Null
        if ($LASTEXITCODE -ne 0) { throw "Gagal menjalankan Martin." }

        Write-Host "[7/8] Menjalankan Composite Generator API (FastAPI async)..." -ForegroundColor Cyan
        podman image exists deforest-worker:local 2>$null
        if ($LASTEXITCODE -ne 0) {
            podman build -t deforest-worker:local (Join-Path $Root "worker")
            if ($LASTEXITCODE -ne 0) { throw "Build deforest-worker gagal." }
        }
        $WorkerDir = Join-Path $Root "worker"
        $OutDir    = Join-Path $Root "output"
        if (-not (Test-Path $OutDir)) { New-Item -ItemType Directory -Path $OutDir | Out-Null }
        if (-not (Test-Path $JobsDir)) { New-Item -ItemType Directory -Path $JobsDir | Out-Null }
        Remove-ContainerIfExists deforest-api
        podman run -d --name deforest-api --network $Network `
            -e "DATABASE_URL=postgresql://${PgUser}:${PgPass}@deforest-postgis:5432/${PgDb}" `
            -e "LOCAL_STAC_API_URL=http://deforest-stac-api:8080" `
            -e "LOCAL_STAC_COLLECTION=$LocalStacCol" `
            -e "MINIO_ENDPOINT=http://deforest-minio:9000" `
            -e "MINIO_ACCESS_KEY=$MinioUser" `
            -e "MINIO_SECRET_KEY=$MinioPass" `
            -e "MINIO_BUCKET=$MinioBucket" `
            -e "STAC_API_URL=$StacUrl" `
            -e "STAC_COLLECTION=$StacCollection" `
            -e "LOCAL_STAC_COLLECTION_COMPOSITES=$LocalStacComposites" `
            -e "LOCAL_STAC_COLLECTION_ALERTS=$LocalStacAlerts" `
            -e "PUBLIC_WEB_URL=$PublicWebUrl" `
            -e "IO_WORKERS=$IoWorkers" `
            -e "MAX_AOI_PIXELS=$MaxAoiPixels" `
            -e "MAX_QUEUED_JOBS=$MaxQueuedJobs" `
            -e "API_KEY=$ApiKey" `
            -e "JOBS_DIR=/data/jobs" `
            -p "${ApiPort}:8090" `
            -v "${WorkerDir}:/app" `
            -v "${JobsDir}:/data/jobs" `
            -v "${OutDir}:/data/output" `
            deforest-worker:local uvicorn api:app --host 0.0.0.0 --port 8090 | Out-Null
        if ($LASTEXITCODE -ne 0) { throw "Gagal menjalankan Composite API." }

        Write-Host "[8/8] Menjalankan WebGIS UI (MapLibre)..." -ForegroundColor Cyan
        $WebHtml = Join-Path $Root "web\index.html"
        $WebConf = Join-Path $Root "web\nginx.conf"
        Remove-ContainerIfExists deforest-web
        podman run -d --name deforest-web --network $Network `
            -p "${WebPort}:8080" `
            -v "${WebHtml}:/usr/share/nginx/html/index.html:ro" `
            -v "${WebConf}:/etc/nginx/conf.d/default.conf:ro" `
            -v "${OutDir}:/usr/share/nginx/html/exports:ro" `
            docker.io/nginxinc/nginx-unprivileged:stable-alpine | Out-Null
        if ($LASTEXITCODE -ne 0) { throw "Gagal menjalankan WebGIS UI." }

        Write-Host "`nStack pgSTAC berjalan!" -ForegroundColor Green
        Write-Host "  WebGIS MapLibre  : http://localhost:$WebPort"
        Write-Host "  Composite API    : http://localhost:$ApiPort/docs"
        Write-Host "  pgSTAC / PostGIS : localhost:$PgPort (db: $PgDb)"
        Write-Host "  STAC FastAPI     : http://localhost:$StacApiPort/docs"
        Write-Host "  TiTiler-PgSTAC   : http://localhost:$TitilerPort/docs"
        Write-Host "  MinIO Console    : http://localhost:$MinioConPort ($MinioUser / $MinioPass)"
        Write-Host "  Martin Catalog   : http://localhost:$MartinPort/catalog"
        Write-Host "`nLangkah berikutnya: .\run.ps1 worker" -ForegroundColor Yellow
    }

    "build-worker" {
        $WorkerDir = Join-Path $Root "worker"
        Write-Host "Building image deforest-worker:local..." -ForegroundColor Cyan
        podman build -t deforest-worker:local $WorkerDir
    }

    "worker" {
        podman image exists deforest-worker:local 2>$null
        if ($LASTEXITCODE -ne 0) {
            $WorkerDir = Join-Path $Root "worker"
            Write-Host "Image belum ada, building deforest-worker:local..." -ForegroundColor Cyan
            podman build -t deforest-worker:local $WorkerDir
            if ($LASTEXITCODE -ne 0) { throw "Build worker gagal." }
        }

        $WorkerDir = Join-Path $Root "worker"
        $OutDir = Join-Path $Root "output"
        if (-not (Test-Path $OutDir)) { New-Item -ItemType Directory -Path $OutDir | Out-Null }

        $Cmd = @("python", "download_sentinel_cog.py")
        if ($ExtraArgs) {
            $Cmd += $ExtraArgs
        }

        podman run --rm --network $Network `
            -e "DATABASE_URL=postgresql://${PgUser}:${PgPass}@deforest-postgis:5432/${PgDb}" `
            -e "LOCAL_STAC_API_URL=http://deforest-stac-api:8080" `
            -e "LOCAL_STAC_COLLECTION=$LocalStacCol" `
            -e "MINIO_ENDPOINT=http://deforest-minio:9000" `
            -e "MINIO_ACCESS_KEY=$MinioUser" `
            -e "MINIO_SECRET_KEY=$MinioPass" `
            -e "MINIO_BUCKET=$MinioBucket" `
            -e "STAC_API_URL=$StacUrl" `
            -e "STAC_COLLECTION=$StacCollection" `
            -e "LOCAL_STAC_COLLECTION_COMPOSITES=$LocalStacComposites" `
            -e "LOCAL_STAC_COLLECTION_ALERTS=$LocalStacAlerts" `
            -e "PUBLIC_WEB_URL=$PublicWebUrl" `
            -e "IO_WORKERS=$IoWorkers" `
            -e "MAX_AOI_PIXELS=$MaxAoiPixels" `
            -e "DEFAULT_BBOX=$DefaultBbox" `
            -e "DEFAULT_START_DATE=$DefaultStart" `
            -e "DEFAULT_END_DATE=$DefaultEnd" `
            -e "DEFAULT_MAX_CLOUD=$DefaultCloud" `
            -e "TITILER_PORT=$TitilerPort" `
            -e "STAC_API_PORT=$StacApiPort" `
            -v "${WorkerDir}:/app" `
            -v "${OutDir}:/data/output" `
            deforest-worker:local @Cmd
        if ($LASTEXITCODE -ne 0) { throw "Gagal menjalankan worker." }
    }

    "detect" {
        podman image exists deforest-worker:local 2>$null
        if ($LASTEXITCODE -ne 0) {
            $WorkerDir = Join-Path $Root "worker"
            Write-Host "Image belum ada, building deforest-worker:local..." -ForegroundColor Cyan
            podman build -t deforest-worker:local $WorkerDir
            if ($LASTEXITCODE -ne 0) { throw "Build worker gagal." }
        }

        $WorkerDir = Join-Path $Root "worker"
        $OutDir = Join-Path $Root "output"
        if (-not (Test-Path $OutDir)) { New-Item -ItemType Directory -Path $OutDir | Out-Null }

        $Cmd = @("python", "detect_deforestation.py")
        if ($ExtraArgs) {
            $Cmd += $ExtraArgs
        }

        podman run --rm --network $Network `
            -e "DATABASE_URL=postgresql://${PgUser}:${PgPass}@deforest-postgis:5432/${PgDb}" `
            -e "LOCAL_STAC_API_URL=http://deforest-stac-api:8080" `
            -e "MINIO_ENDPOINT=http://deforest-minio:9000" `
            -e "MINIO_ACCESS_KEY=$MinioUser" `
            -e "MINIO_SECRET_KEY=$MinioPass" `
            -e "MINIO_BUCKET=$MinioBucket" `
            -e "STAC_API_URL=$StacUrl" `
            -e "STAC_COLLECTION=$StacCollection" `
            -e "LOCAL_STAC_COLLECTION_COMPOSITES=$LocalStacComposites" `
            -e "LOCAL_STAC_COLLECTION_ALERTS=$LocalStacAlerts" `
            -e "PUBLIC_WEB_URL=$PublicWebUrl" `
            -e "IO_WORKERS=$IoWorkers" `
            -e "MAX_AOI_PIXELS=$MaxAoiPixels" `
            -v "${WorkerDir}:/app" `
            -v "${OutDir}:/data/output" `
            deforest-worker:local @Cmd
        if ($LASTEXITCODE -ne 0) { throw "Gagal menjalankan detect." }
    }

    "status" {
        podman ps -a --filter "network=$Network"
    }

    "logs" {
        if ($ExtraArgs -and $ExtraArgs.Count -gt 0) {
            podman logs -f $ExtraArgs[0]
        } else {
            Write-Host "Gunakan: .\run.ps1 logs <nama-container>"
            Write-Host "Container: deforest-postgis | deforest-minio | deforest-stac-api | deforest-titiler | deforest-martin"
        }
    }

    "down" {
        foreach ($name in @("deforest-web", "deforest-api", "deforest-martin", "deforest-titiler", "deforest-stac-api", "deforest-minio", "deforest-postgis")) {
            Remove-ContainerIfExists $name
        }
        Write-Host "Semua container dihentikan & dihapus. Volume data tetap aman." -ForegroundColor Green
    }
}
