<#
.SYNOPSIS
    Non-destructive PostgreSQL 15 backup script for ChronoGraph Airflow metadata (pg_dump custom format).

.DESCRIPTION
    Strictly targets ONLY the ChronoGraph Airflow metadata service (`airflow-postgres` /
    `chronograph-airflow-db`, PostgreSQL major version 15, database `airflow`).
    Explicitly refuses `postgres`, `chronograph-postgres`, `medicore-postgres`, and any unrelated
    container or database. Never modifies active data, never exposes credentials in CLI args or logs,
    writes a SHA-256 checksum, verifies archive TOC with pg_restore --list, and emits a BOM-free
    UTF-8 manifest. Retention cleanup is strictly dry-run unless -ApplyRetentionDelete is passed.
#>
[CmdletBinding()]
param(
    [string]$Service = "airflow-postgres",
    [string]$ComposeFile = "docker-compose.yml",
    [string]$BackupDir = ".\backups",
    [string]$DatabaseName = "",
    [string]$DatabaseUser = "",
    [string]$EncryptWithGpgRecipient = "",
    [switch]$AllowUntrustedGpgKey,
    [switch]$RemovePlaintextAfterEncrypt,
    [int]$RetentionDays = 30,
    [switch]$ApplyRetentionDelete
)

$ErrorActionPreference = "Stop"
Set-StrictMode -Version Latest

$expectedProject = "chronograph"
$expectedService = "airflow-postgres"
$expectedDatabase = "airflow"
$expectedContainerName = "chronograph-airflow-db"
$forbiddenTargets = @("postgres", "chronograph-postgres", "medicore-postgres", "keycloak-postgres", "chronograph-keycloak-db")
$artifactPattern = '^chronograph-airflow-[0-9]{8}T[0-9]{6}Z\.dump(\.gpg|\.age)?(\.sha256|\.toc|\.manifest\.json)?$'

if ($RetentionDays -lt 1) {
    throw "RetentionDays must be >= 1."
}
if ($Service -cin $forbiddenTargets -or $Service -cne $expectedService) {
    throw "Refusing Airflow backup target service '$Service'. Only '$expectedService' is permitted."
}
if ($DatabaseName -and $DatabaseName -cne $expectedDatabase) {
    throw "Refusing Airflow database name '$DatabaseName'. Only '$expectedDatabase' is permitted."
}
if ($RemovePlaintextAfterEncrypt -and -not $EncryptWithGpgRecipient) {
    throw "RemovePlaintextAfterEncrypt requires -EncryptWithGpgRecipient."
}
if ($EncryptWithGpgRecipient -and -not (Get-Command gpg -ErrorAction SilentlyContinue)) {
    throw "gpg was not found on PATH; aborting before dump so no plaintext backup is created."
}

$composeBase = @("compose", "-f", $ComposeFile, "--profile", "with-airflow")

$containerIds = @(& docker @composeBase ps -q $expectedService 2>$null | Where-Object { $_ -and $_.Trim() })
if ($LASTEXITCODE -ne 0) {
    throw "Failed querying Docker Compose service '$expectedService' from '$ComposeFile'."
}
if ($containerIds.Count -ne 1) {
    throw "Expected exactly 1 running container for '$expectedService', found $($containerIds.Count). Aborting fail-closed."
}
$containerId = $containerIds[0].Trim()

$inspectRaw = (& docker inspect --format '{{.Name}}|{{index .Config.Labels `com.docker.compose.project`}}|{{index .Config.Labels `com.docker.compose.service`}}' $containerId 2>$null | Out-String).Trim()
if ($LASTEXITCODE -ne 0 -or -not $inspectRaw) {
    throw "Failed to inspect container metadata for '$containerId'. Aborting fail-closed."
}
$parts = $inspectRaw -split '\|', 3
if ($parts.Count -ne 3) {
    throw "Unexpected container metadata format for '$containerId'. Aborting fail-closed."
}
$actualContainerName = $parts[0].TrimStart('/')
$actualProject = $parts[1]
$actualService = $parts[2]

if ($actualContainerName -in $forbiddenTargets -or $actualContainerName -match '(?i)medicore') {
    throw "Refusing forbidden container '$actualContainerName'. Only '$expectedContainerName' is permitted."
}
if ($actualProject -cne $expectedProject) {
    throw "Refusing Compose project '$actualProject'. Expected '$expectedProject'."
}
if ($actualService -cne $expectedService) {
    throw "Refusing Compose service label '$actualService'. Expected '$expectedService'."
}
if ($actualContainerName -cne $expectedContainerName) {
    throw "Refusing container name '$actualContainerName'. Expected '$expectedContainerName'."
}

if (-not $DatabaseUser) {
    $dbUserRaw = & docker @composeBase exec -T $expectedService sh -c 'set -euf; IFS=; printf %s ${POSTGRES_USER:-airflow}'
    if ($LASTEXITCODE -ne 0) { throw "Failed resolving Airflow DB user." }
    $DatabaseUser = ($dbUserRaw | Out-String).Trim()
}
if (-not $DatabaseName) {
    $dbNameRaw = & docker @composeBase exec -T $expectedService sh -c 'set -euf; IFS=; printf %s ${POSTGRES_DB:-airflow}'
    if ($LASTEXITCODE -ne 0) { throw "Failed resolving Airflow DB name." }
    $DatabaseName = ($dbNameRaw | Out-String).Trim()
}
if (-not $DatabaseUser -or -not $DatabaseName) {
    throw "Unable to resolve Airflow PostgreSQL user or database name."
}
if ($DatabaseUser -notmatch '^[A-Za-z0-9_.-]+$' -or $DatabaseName -notmatch '^[A-Za-z0-9_.-]+$') {
    throw "Invalid characters in Airflow DB user or DB name."
}
if ($DatabaseName -cne $expectedDatabase) {
    throw "Refusing configured Airflow database '$DatabaseName'. Only '$expectedDatabase' is permitted."
}

$preflightSql = "SELECT current_database() || '|' || current_setting('server_version_num') || '|' || current_setting('server_version');"
$preflightRaw = (& docker @composeBase exec -T `
    -e "AF_DB_USER=$DatabaseUser" `
    -e "AF_DB_NAME=$DatabaseName" `
    -e "AF_SQL=$preflightSql" `
    $expectedService sh -c 'set -euf; IFS=; export PGPASSWORD=${POSTGRES_PASSWORD-}; exec psql -v ON_ERROR_STOP=1 -At -U $AF_DB_USER -d $AF_DB_NAME -c $AF_SQL' | Out-String).Trim()
if ($LASTEXITCODE -ne 0 -or -not $preflightRaw) {
    throw "Airflow PostgreSQL preflight verification failed. Aborting fail-closed."
}
$pfParts = $preflightRaw -split '\|', 3
if ($pfParts.Count -ne 3) {
    throw "Unexpected Airflow PostgreSQL preflight format."
}
$liveDbName = $pfParts[0].Trim()
$serverVersionNumText = $pfParts[1].Trim()
$pgVersion = $pfParts[2].Trim()

if ($liveDbName -cne $expectedDatabase) {
    throw "Refusing live Airflow database '$liveDbName'. Expected '$expectedDatabase'."
}
$serverVersionNum = 0
if (-not [int]::TryParse($serverVersionNumText, [ref]$serverVersionNum) -or $serverVersionNum -lt 150000 -or $serverVersionNum -ge 160000 -or $pgVersion -notmatch '^15(\.|$)') {
    throw "Refusing PostgreSQL version '$pgVersion' (server_version_num=$serverVersionNumText). Airflow metadata backup requires PostgreSQL major version 15."
}

$resolvedBackupDir = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($BackupDir)
$createdBackupDir = $false
if (-not (Test-Path -LiteralPath $resolvedBackupDir)) {
    New-Item -ItemType Directory -Force -Path $resolvedBackupDir | Out-Null
    $createdBackupDir = $true
}

$stamp = (Get-Date).ToUniversalTime().ToString("yyyyMMddTHHmmssZ")
$dumpPath = Join-Path $resolvedBackupDir "chronograph-airflow-$stamp.dump"
$shaPath = "$dumpPath.sha256"
$tocPath = "$dumpPath.toc"
$manifestPath = "$dumpPath.manifest.json"
$manifestTmpPath = "$manifestPath.partial"
$tmpDumpPath = "$dumpPath.partial"
$encryptedPath = $null
$encryptedShaPath = $null
$encryptedSha256 = $null
$encryptedBytes = $null
$containerTmp = "/tmp/cg-airflow-dump-$stamp.dump"
$containerTmpPossible = $false
$backupSucceeded = $false
$utf8NoBom = [System.Text.UTF8Encoding]::new($false)

Write-Host "Starting non-destructive Airflow pg_dump for container='$actualContainerName' database='$liveDbName' (PostgreSQL $pgVersion)..."

try {
    $containerTmpPossible = $true
    & docker @composeBase exec -T `
        -e "AF_DB_USER=$DatabaseUser" `
        -e "AF_DB_NAME=$DatabaseName" `
        -e "AF_OUT=$containerTmp" `
        $expectedService sh -c 'set -euf; IFS=; export PGPASSWORD=${POSTGRES_PASSWORD-}; exec pg_dump --format=custom --compress=6 --no-owner --no-acl --username=$AF_DB_USER --dbname=$AF_DB_NAME --file=$AF_OUT'
    if ($LASTEXITCODE -ne 0) { throw "pg_dump exited with code $LASTEXITCODE." }

    $tocLines = & docker @composeBase exec -T $expectedService pg_restore --list $containerTmp
    if ($LASTEXITCODE -ne 0 -or -not $tocLines) { throw "pg_restore --list failed for '$containerTmp'." }
    [System.IO.File]::WriteAllText($tocPath, (($tocLines -join "`n") + "`n"), $utf8NoBom)

    & docker cp "${containerId}:${containerTmp}" $tmpDumpPath | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "docker cp failed transferring Airflow backup archive." }
    if (-not (Test-Path -LiteralPath $tmpDumpPath) -or (Get-Item -LiteralPath $tmpDumpPath).Length -eq 0) {
        throw "Airflow pg_dump produced an empty backup file."
    }
    Move-Item -LiteralPath $tmpDumpPath -Destination $dumpPath -Force

    $plaintextFileName = [System.IO.Path]::GetFileName($dumpPath)
    $plaintextBytes = (Get-Item -LiteralPath $dumpPath).Length
    $sha256 = (Get-FileHash -LiteralPath $dumpPath -Algorithm SHA256).Hash.ToLowerInvariant()
    [System.IO.File]::WriteAllText($shaPath, "$sha256  $plaintextFileName`n", [System.Text.Encoding]::ASCII)

    $countSql = "SELECT count(*)::text FROM pg_tables WHERE schemaname = 'public';"
    $tableCountRaw = (& docker @composeBase exec -T `
        -e "AF_DB_USER=$DatabaseUser" `
        -e "AF_DB_NAME=$DatabaseName" `
        -e "AF_SQL=$countSql" `
        $expectedService sh -c 'set -euf; IFS=; export PGPASSWORD=${POSTGRES_PASSWORD-}; exec psql -q -v ON_ERROR_STOP=1 -At -U $AF_DB_USER -d $AF_DB_NAME -c $AF_SQL' | Out-String).Trim()
    if ($LASTEXITCODE -ne 0) { throw "Failed querying Airflow public table count." }
    $tableCount = 0
    if (-not [int]::TryParse($tableCountRaw, [ref]$tableCount) -or $tableCount -le 0) {
        throw "Unexpected Airflow public table count '$tableCountRaw'."
    }

    $survivingFileName = $plaintextFileName
    $survivingBytes = $plaintextBytes
    if ($EncryptWithGpgRecipient) {
        $encryptedPath = "$dumpPath.gpg"
        $encryptedShaPath = "$encryptedPath.sha256"
        $gpgArgs = @("--batch", "--yes")
        if ($AllowUntrustedGpgKey) { $gpgArgs += @("--trust-model", "always") }
        $gpgArgs += @("--output", $encryptedPath, "--encrypt", "--recipient", $EncryptWithGpgRecipient, $dumpPath)
        & gpg @gpgArgs
        if ($LASTEXITCODE -ne 0) { throw "gpg encryption failed with exit code $LASTEXITCODE." }
        if (-not (Test-Path -LiteralPath $encryptedPath) -or (Get-Item -LiteralPath $encryptedPath).Length -eq 0) {
            throw "gpg produced an empty encrypted Airflow archive."
        }
        $encryptedBytes = (Get-Item -LiteralPath $encryptedPath).Length
        $encryptedSha256 = (Get-FileHash -LiteralPath $encryptedPath -Algorithm SHA256).Hash.ToLowerInvariant()
        $encryptedFileName = [System.IO.Path]::GetFileName($encryptedPath)
        [System.IO.File]::WriteAllText($encryptedShaPath, "$encryptedSha256  $encryptedFileName`n", [System.Text.Encoding]::ASCII)
        if ($RemovePlaintextAfterEncrypt) {
            Remove-Item -LiteralPath $dumpPath -Force
            $survivingFileName = $encryptedFileName
            $survivingBytes = $encryptedBytes
        }
    }

    $manifest = [ordered]@{
        schema_version      = 2
        created_at_utc      = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
        project             = $expectedProject
        service             = $expectedService
        container_name      = $actualContainerName
        database_name       = $expectedDatabase
        postgres_version    = $pgVersion
        format              = "pg_dump_custom"
        backup_file         = $survivingFileName
        backup_bytes        = $survivingBytes
        plaintext_file      = $plaintextFileName
        plaintext_bytes     = $plaintextBytes
        plaintext_sha256    = $sha256
        sha256              = $sha256
        toc_verified        = $true
        encrypted_file      = if ($encryptedPath) { [System.IO.Path]::GetFileName($encryptedPath) } else { $null }
        encrypted_bytes     = $encryptedBytes
        encrypted_sha256    = $encryptedSha256
        public_table_count  = $tableCount
        fernet_key_reminder = "Persist AIRFLOW_FERNET_KEY in a separate secret manager for decryption after restore."
    }
    $manifestJson = $manifest | ConvertTo-Json -Depth 4
    [System.IO.File]::WriteAllText($manifestTmpPath, ($manifestJson + "`n"), $utf8NoBom)
    Move-Item -LiteralPath $manifestTmpPath -Destination $manifestPath -Force
    $backupSucceeded = $true
} finally {
    if ($containerTmpPossible) {
        try { & docker @composeBase exec -T $expectedService rm -f $containerTmp *> $null } catch {}
    }
    if (-not $backupSucceeded) {
        $toClean = @($tmpDumpPath, $manifestTmpPath, $manifestPath, $shaPath, $tocPath, $dumpPath)
        if ($encryptedShaPath) { $toClean += $encryptedShaPath }
        if ($encryptedPath) { $toClean += $encryptedPath }
        foreach ($candidate in $toClean) {
            if ($candidate -and (Test-Path -LiteralPath $candidate)) {
                Remove-Item -LiteralPath $candidate -Force -ErrorAction SilentlyContinue
            }
        }
        if ($createdBackupDir -and (Test-Path -LiteralPath $resolvedBackupDir)) {
            if (@(Get-ChildItem -LiteralPath $resolvedBackupDir -Force -ErrorAction SilentlyContinue).Count -eq 0) {
                Remove-Item -LiteralPath $resolvedBackupDir -Force -ErrorAction SilentlyContinue
            }
        }
    }
}

$cutoff = (Get-Date).ToUniversalTime().AddDays(-$RetentionDays)
$expired = Get-ChildItem -LiteralPath $resolvedBackupDir -File -ErrorAction SilentlyContinue |
    Where-Object { $_.LastWriteTimeUtc -lt $cutoff -and $_.Name -match $artifactPattern }
foreach ($old in $expired) {
    if ($ApplyRetentionDelete) {
        Remove-Item -LiteralPath $old.FullName -Force
        Write-Host "Deleted expired Airflow backup artifact: $($old.Name)"
    } else {
        Write-Host "[DRY-RUN] Expired Airflow backup artifact eligible for retention removal: $($old.Name)"
    }
}

Write-Host "Airflow backup verified successfully: $manifestPath"
