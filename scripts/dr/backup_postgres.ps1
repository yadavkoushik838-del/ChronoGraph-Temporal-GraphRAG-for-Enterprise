<#
.SYNOPSIS
    Non-destructive PostgreSQL 16 backup script for ChronoGraph (pg_dump custom format).

.DESCRIPTION
    Executes pg_dump inside the running Docker Compose PostgreSQL service without
    modifying, dropping, or locking the active database for writes, never exposes
    credentials on command lines or stdout, writes a SHA-256 checksum, verifies
    the archive TOC with pg_restore --list, and emits a secret-free JSON manifest.

    Optionally encrypts the dump with GPG when -EncryptWithGpgRecipient is provided.
    GPG trust checks remain enabled by default; pass -AllowUntrustedGpgKey only when
    using an explicitly trusted ephemeral keyring.
    Retention cleanup is strictly dry-run unless -ApplyRetentionDelete is explicitly passed.
#>
[CmdletBinding()]
param(
    [string]$Service = "postgres",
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
$expectedService = "postgres"
$expectedDatabase = "chronograph"
$expectedContainerName = "chronograph-postgres"
$forbiddenTargets = @("airflow-postgres", "medicore-postgres", "chronograph-airflow-db")
$artifactPattern = '^chronograph-postgres-[0-9]{8}T[0-9]{6}Z\.dump(\.gpg|\.age)?(\.sha256|\.toc|\.manifest\.json)?$'

if ($RetentionDays -lt 1) {
    throw "RetentionDays must be >= 1."
}

# Fail closed before any directory creation or Docker invocation if target service/DB is invalid.
if ($Service -cin $forbiddenTargets -or $Service -cne $expectedService) {
    throw "Refusing backup target service '$Service'. Only the ChronoGraph primary service '$expectedService' is permitted (airflow-postgres, medicore-postgres, and unrelated services are forbidden)."
}
if ($DatabaseName -and $DatabaseName -cne $expectedDatabase) {
    throw "Refusing database name '$DatabaseName'. Only the ChronoGraph primary database '$expectedDatabase' is permitted."
}
if ($RemovePlaintextAfterEncrypt -and -not $EncryptWithGpgRecipient) {
    throw "RemovePlaintextAfterEncrypt requires -EncryptWithGpgRecipient."
}
if ($EncryptWithGpgRecipient -and -not (Get-Command gpg -ErrorAction SilentlyContinue)) {
    throw "gpg was not found on PATH; aborting before dump so no plaintext backup is created."
}

$composeBase = @("compose", "-f", $ComposeFile)

# Verify the target service is running (single container only) without altering it
$containerIds = @(& docker @composeBase ps -q $expectedService 2>$null | Where-Object { $_ -and $_.Trim() })
if ($LASTEXITCODE -ne 0) {
    throw "Failed querying Docker Compose service '$expectedService' from '$ComposeFile'."
}
if ($containerIds.Count -ne 1) {
    throw "Expected exactly 1 running container for ChronoGraph service '$expectedService', found $($containerIds.Count). Aborting fail-closed."
}
$containerId = $containerIds[0].Trim()

# Verify Compose project label, service label, and container name via docker inspect (no env/secrets read;
# Go backtick keys avoid Windows PowerShell 5.1 stripping inner double quotes on native commands).
$inspectRaw = (& docker inspect --format '{{.Name}}|{{index .Config.Labels `com.docker.compose.project`}}|{{index .Config.Labels `com.docker.compose.service`}}' $containerId 2>$null | Out-String).Trim()
if ($LASTEXITCODE -ne 0 -or -not $inspectRaw) {
    throw "Failed to inspect target container metadata for '$containerId'. Aborting fail-closed."
}
$parts = $inspectRaw -split '\|', 3
if ($parts.Count -ne 3) {
    throw "Unexpected container metadata format for '$containerId'. Aborting fail-closed."
}
$actualContainerName = $parts[0].TrimStart('/')
$actualProject = $parts[1]
$actualService = $parts[2]

if ($actualContainerName -in $forbiddenTargets -or $actualContainerName -match '(?i)(airflow|medicore)') {
    throw "Refusing forbidden container '$actualContainerName'. Only '$expectedContainerName' is permitted."
}
if ($actualProject -cne $expectedProject) {
    throw "Refusing Compose project '$actualProject'. Expected ChronoGraph project '$expectedProject'."
}
if ($actualService -cne $expectedService) {
    throw "Refusing Compose service label '$actualService'. Expected '$expectedService'."
}
if ($actualContainerName -cne $expectedContainerName) {
    throw "Refusing container name '$actualContainerName'. Expected '$expectedContainerName'."
}

# Resolve non-secret DB/user names inside the container env when not explicitly passed
if (-not $DatabaseUser) {
    $dbUserRaw = & docker @composeBase exec -T $expectedService sh -c 'set -euf; IFS=; printf %s ${POSTGRES_USER:-chronograph}'
    if ($LASTEXITCODE -ne 0) {
        throw "Failed resolving PostgreSQL user from service '$expectedService'."
    }
    $DatabaseUser = ($dbUserRaw | Out-String).Trim()
}
if (-not $DatabaseName) {
    $dbNameRaw = & docker @composeBase exec -T $expectedService sh -c 'set -euf; IFS=; printf %s ${POSTGRES_DB:-chronograph}'
    if ($LASTEXITCODE -ne 0) {
        throw "Failed resolving PostgreSQL database name from service '$expectedService'."
    }
    $DatabaseName = ($dbNameRaw | Out-String).Trim()
}
if (-not $DatabaseUser -or -not $DatabaseName) {
    throw "Unable to resolve PostgreSQL user or database name from service '$expectedService'."
}
if ($DatabaseUser -notmatch '^[A-Za-z0-9_.-]+$' -or $DatabaseName -notmatch '^[A-Za-z0-9_.-]+$') {
    throw "Invalid characters in database user or database name."
}
if ($DatabaseName -cne $expectedDatabase) {
    throw "Refusing configured database '$DatabaseName' inside '$actualContainerName'. Only '$expectedDatabase' is permitted."
}

# Verify running server is PostgreSQL major version 16 and current_database() is 'chronograph' before dumping
$preflightSql = "SELECT current_database() || '|' || current_setting('server_version_num') || '|' || current_setting('server_version');"
$preflightRaw = (& docker @composeBase exec -T `
    -e "CG_DB_USER=$DatabaseUser" `
    -e "CG_DB_NAME=$DatabaseName" `
    -e "CG_SQL=$preflightSql" `
    $expectedService sh -c 'set -euf; IFS=; export PGPASSWORD=${POSTGRES_PASSWORD-}; exec psql -v ON_ERROR_STOP=1 -At -U $CG_DB_USER -d $CG_DB_NAME -c $CG_SQL' | Out-String).Trim()
if ($LASTEXITCODE -ne 0 -or -not $preflightRaw) {
    throw "PostgreSQL preflight verification failed on service '$expectedService'. Aborting fail-closed."
}
$pfParts = $preflightRaw -split '\|', 3
if ($pfParts.Count -ne 3) {
    throw "Unexpected PostgreSQL preflight response format. Aborting fail-closed."
}
$liveDbName = $pfParts[0].Trim()
$serverVersionNumText = $pfParts[1].Trim()
$pgVersion = $pfParts[2].Trim()

if ($liveDbName -cne $expectedDatabase) {
    throw "Refusing live database '$liveDbName'. Expected '$expectedDatabase'."
}
$serverVersionNum = 0
if (-not [int]::TryParse($serverVersionNumText, [ref]$serverVersionNum) -or $serverVersionNum -lt 160000 -or $serverVersionNum -ge 170000 -or $pgVersion -notmatch '^16(\.|$)') {
    throw "Refusing PostgreSQL version '$pgVersion' (server_version_num=$serverVersionNumText). Only PostgreSQL major version 16 is permitted."
}

$resolvedBackupDir = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($BackupDir)
$createdBackupDir = $false
if (-not (Test-Path -LiteralPath $resolvedBackupDir)) {
    New-Item -ItemType Directory -Force -Path $resolvedBackupDir | Out-Null
    $createdBackupDir = $true
}

$stamp = (Get-Date).ToUniversalTime().ToString("yyyyMMddTHHmmssZ")
$prefix = "chronograph-$expectedService-$stamp"
$dumpPath = Join-Path $resolvedBackupDir "$prefix.dump"
$shaPath = "$dumpPath.sha256"
$tocPath = "$dumpPath.toc"
$manifestPath = "$dumpPath.manifest.json"
$manifestTmpPath = "$manifestPath.partial"
$tmpDumpPath = "$dumpPath.partial"
$encryptedPath = $null
$encryptedShaPath = $null
$encryptedSha256 = $null
$encryptedBytes = $null
$containerTmp = "/tmp/cg-dump-$stamp.dump"
$containerTmpPossible = $false
$backupSucceeded = $false
$utf8NoBom = [System.Text.UTF8Encoding]::new($false)

Write-Host "Starting non-destructive pg_dump for project='$expectedProject' service='$expectedService' container='$actualContainerName' database='$liveDbName' (PostgreSQL $pgVersion)..."

# Write custom-format archive inside container temp storage and copy out with `docker cp`
# to guarantee binary integrity (PowerShell 5.1 '>' redirection corrupts binary stdout).
# On any failure before manifest commit, remove all host partial artifacts and container temp files.
try {
    $containerTmpPossible = $true
    & docker @composeBase exec -T `
        -e "CG_DB_USER=$DatabaseUser" `
        -e "CG_DB_NAME=$DatabaseName" `
        -e "CG_OUT=$containerTmp" `
        $expectedService sh -c 'set -euf; IFS=; export PGPASSWORD=${POSTGRES_PASSWORD-}; exec pg_dump --format=custom --compress=6 --no-owner --no-acl --username=$CG_DB_USER --dbname=$CG_DB_NAME --file=$CG_OUT'
    if ($LASTEXITCODE -ne 0) {
        throw "pg_dump exited with code $LASTEXITCODE."
    }

    # Verify binary archive integrity via pg_restore --list (read-only) before copying out
    $tocLines = & docker @composeBase exec -T $expectedService pg_restore --list $containerTmp
    if ($LASTEXITCODE -ne 0 -or -not $tocLines) {
        throw "pg_restore --list integrity verification failed for '$containerTmp'."
    }
    [System.IO.File]::WriteAllText($tocPath, (($tocLines -join "`n") + "`n"), $utf8NoBom)

    & docker cp "${containerId}:${containerTmp}" $tmpDumpPath | Out-Null
    if ($LASTEXITCODE -ne 0) {
        throw "docker cp failed transferring backup archive from container."
    }
    if (-not (Test-Path -LiteralPath $tmpDumpPath) -or (Get-Item -LiteralPath $tmpDumpPath).Length -eq 0) {
        throw "pg_dump produced an empty backup file."
    }
    Move-Item -LiteralPath $tmpDumpPath -Destination $dumpPath -Force

    $plaintextFileName = [System.IO.Path]::GetFileName($dumpPath)
    $plaintextBytes = (Get-Item -LiteralPath $dumpPath).Length
    $sha256 = (Get-FileHash -LiteralPath $dumpPath -Algorithm SHA256).Hash.ToLowerInvariant()
    if ($sha256 -notmatch '^[0-9a-f]{64}$') {
        throw "Failed computing valid SHA-256 digest for '$dumpPath'."
    }
    [System.IO.File]::WriteAllText($shaPath, "$sha256  $plaintextFileName`n", [System.Text.Encoding]::ASCII)

    # Capture Alembic revision and public table row counts atomically in one REPEATABLE READ READ ONLY
    # transaction. Note: this runs after pg_dump unless writes are quiesced (see DR doc Section 3).
    $metadataSql = "BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY; SELECT '__alembic_version__,' || version_num FROM alembic_version LIMIT 1; SELECT tablename || ',' || ((xpath('/row/cnt/text()', query_to_xml(format('SELECT count(*) AS cnt FROM %I.%I', schemaname, tablename), false, true, '')))[1]::text) FROM pg_tables WHERE schemaname = 'public' ORDER BY tablename; COMMIT;"
    $metadataRaw = @(& docker @composeBase exec -T `
        -e "CG_DB_USER=$DatabaseUser" `
        -e "CG_DB_NAME=$DatabaseName" `
        -e "CG_SQL=$metadataSql" `
        $expectedService sh -c 'set -euf; IFS=; export PGPASSWORD=${POSTGRES_PASSWORD-}; exec psql -q -v ON_ERROR_STOP=1 -At -U $CG_DB_USER -d $CG_DB_NAME -c $CG_SQL')
    if ($LASTEXITCODE -ne 0) {
        throw "Metadata snapshot query (alembic_version + table row counts) failed with exit code $LASTEXITCODE."
    }

    $alembicRev = ""
    $tableCounts = [ordered]@{}
    foreach ($line in $metadataRaw) {
        $trimmed = "$line".Trim()
        if (-not $trimmed) {
            continue
        }
        if ($trimmed -match '^__alembic_version__,(.+)$') {
            $alembicRev = $matches[1].Trim()
        } elseif ($trimmed -match '^([A-Za-z0-9_]+),([0-9]+)$') {
            $tableCounts[$matches[1]] = [int]$matches[2]
        } else {
            throw "Unexpected metadata snapshot line format: '$trimmed'."
        }
    }
    if (-not $alembicRev -or $alembicRev -notmatch '^[A-Za-z0-9_.-]+$') {
        throw "Failed capturing non-empty alembic_version revision from '$expectedDatabase'."
    }
    if ($tableCounts.Count -eq 0 -or -not $tableCounts.Contains('alembic_version')) {
        throw "Failed capturing non-empty public table row counts (including alembic_version) from '$expectedDatabase'."
    }

    $survivingFileName = $plaintextFileName
    $survivingBytes = $plaintextBytes

    if ($EncryptWithGpgRecipient) {
        $encryptedPath = "$dumpPath.gpg"
        $encryptedShaPath = "$encryptedPath.sha256"
        $gpgArgs = @("--batch", "--yes")
        if ($AllowUntrustedGpgKey) {
            $gpgArgs += @("--trust-model", "always")
        }
        $gpgArgs += @("--output", $encryptedPath, "--encrypt", "--recipient", $EncryptWithGpgRecipient, $dumpPath)
        & gpg @gpgArgs
        if ($LASTEXITCODE -ne 0) {
            throw "gpg encryption failed with exit code $LASTEXITCODE."
        }
        if (-not (Test-Path -LiteralPath $encryptedPath) -or (Get-Item -LiteralPath $encryptedPath).Length -eq 0) {
            throw "gpg produced an empty encrypted backup file."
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
        alembic_revision    = $alembicRev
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
        snapshot_consistent = "metadata_repeatable_read_separate_from_pg_dump"
        table_row_counts    = $tableCounts
    }
    $manifestJson = $manifest | ConvertTo-Json -Depth 5
    [System.IO.File]::WriteAllText($manifestTmpPath, ($manifestJson + "`n"), $utf8NoBom)
    Move-Item -LiteralPath $manifestTmpPath -Destination $manifestPath -Force
    $backupSucceeded = $true
} finally {
    if ($containerTmpPossible) {
        try {
            & docker @composeBase exec -T $expectedService rm -f $containerTmp *> $null
        } catch {
            # Never mask the primary backup failure during best-effort temp cleanup.
        }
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
            $remaining = @(Get-ChildItem -LiteralPath $resolvedBackupDir -Force -ErrorAction SilentlyContinue)
            if ($remaining.Count -eq 0) {
                Remove-Item -LiteralPath $resolvedBackupDir -Force -ErrorAction SilentlyContinue
            }
        }
    }
}

# Retention preview (dry-run by default), strictly restricted to chronograph-postgres-* artifacts
$cutoff = (Get-Date).ToUniversalTime().AddDays(-$RetentionDays)
$expired = Get-ChildItem -LiteralPath $resolvedBackupDir -File -ErrorAction SilentlyContinue |
    Where-Object { $_.LastWriteTimeUtc -lt $cutoff -and $_.Name -match $artifactPattern }
foreach ($old in $expired) {
    if ($ApplyRetentionDelete) {
        Remove-Item -LiteralPath $old.FullName -Force
        Write-Host "Deleted expired backup artifact: $($old.Name)"
    } else {
        Write-Host "[DRY-RUN] Expired backup artifact eligible for retention removal: $($old.Name)"
    }
}

Write-Host "Backup verified successfully: $manifestPath"
