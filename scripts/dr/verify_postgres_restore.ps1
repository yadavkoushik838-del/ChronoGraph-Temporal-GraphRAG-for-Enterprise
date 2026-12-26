<#
.SYNOPSIS
    Isolated PostgreSQL 16 restore verification script for ChronoGraph backups.

.DESCRIPTION
    Verifies a pg_dump custom-format archive inside a disposable ephemeral
    postgres:16-alpine container (--rm, --network none, ZERO named volumes).
    Refuses to touch any active Compose container or database volume.

    Validates:
      1. SHA-256 checksum (when .sha256 sidecar exists)
      2. pg_restore --list TOC readability
      3. Clean pg_restore --exit-on-error --single-transaction into isolated DB
      4. alembic_version revision & presence of all 19 control-plane tables
      5. Exact table row counts against .manifest.json (when provided)
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$BackupFile,
    [string]$ManifestFile = "",
    [string]$ChecksumFile = "",
    [string]$PostgresImage = "postgres:16-alpine",
    [string]$VerifyDbName = "chronograph_restore_verify"
)

$ErrorActionPreference = "Stop"
Set-StrictMode -Version Latest

if ($VerifyDbName -in @("chronograph", "postgres", "template0", "template1", "airflow")) {
    throw "Refusing unsafe VerifyDbName '$VerifyDbName'. Use an isolated verification database name."
}
if ($VerifyDbName -notmatch '^[A-Za-z0-9_]+$') {
    throw "VerifyDbName contains invalid characters."
}

$resolvedDump = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($BackupFile)
if (-not (Test-Path -LiteralPath $resolvedDump)) {
    throw "Backup file not found: $resolvedDump"
}
if ($resolvedDump -match '\.(gpg|age)$') {
    throw "Decrypt backup archive to a secure temporary file before invoking isolated restore verification."
}

if (-not $ChecksumFile -and (Test-Path -LiteralPath "$resolvedDump.sha256")) {
    $ChecksumFile = "$resolvedDump.sha256"
}
if (-not $ManifestFile -and (Test-Path -LiteralPath "$resolvedDump.manifest.json")) {
    $ManifestFile = "$resolvedDump.manifest.json"
}

$actualSha = (Get-FileHash -LiteralPath $resolvedDump -Algorithm SHA256).Hash.ToLowerInvariant()
if ($ChecksumFile) {
    if (-not (Test-Path -LiteralPath $ChecksumFile)) {
        throw "Checksum file not found: $ChecksumFile"
    }
    $checksumRaw = (Get-Content -LiteralPath $ChecksumFile -Raw)
    if (-not $checksumRaw -or -not $checksumRaw.Trim()) {
        throw "Checksum file is empty: $ChecksumFile"
    }
    $expected = ($checksumRaw.Trim() -split '\s+')[0].ToLowerInvariant()
    if ($expected -notmatch '^[0-9a-f]{64}$') {
        throw "Invalid SHA-256 checksum format in '$ChecksumFile'."
    }
    if ($expected -ne $actualSha) {
        throw "SHA-256 checksum mismatch! expected=$expected actual=$actualSha"
    }
    Write-Host "SHA-256 checksum verified."
} else {
    Write-Warning "No .sha256 checksum file supplied or found; skipping checksum comparison."
}

$expectedTables = @(
    "alembic_version",
    "organizations",
    "users",
    "workspaces",
    "organization_memberships",
    "workspace_memberships",
    "conversations",
    "conversation_messages",
    "connector_watermarks",
    "workspace_settings",
    "audit_events",
    "revoked_tokens",
    "background_jobs",
    "background_job_attempts",
    "source_embeddings",
    "ai_usage_events",
    "workspace_ai_quotas",
    "investigations",
    "investigation_notes",
    "evaluation_runs"
)

# Validate manifest metadata up front before launching an isolated container
$manifest = $null
$manifestCounts = @{}
if ($ManifestFile) {
    if (-not (Test-Path -LiteralPath $ManifestFile)) {
        throw "Manifest file not found: $ManifestFile"
    }
    $manifest = Get-Content -LiteralPath $ManifestFile -Raw -Encoding UTF8 | ConvertFrom-Json
    if (-not $manifest) {
        throw "Manifest file is empty or invalid JSON: $ManifestFile"
    }
    if (-not $manifest.PSObject.Properties['alembic_revision'] -or -not "$($manifest.alembic_revision)".Trim()) {
        throw "Manifest is missing required non-empty 'alembic_revision': $ManifestFile"
    }
    if (-not $manifest.PSObject.Properties['table_row_counts'] -or -not $manifest.table_row_counts) {
        throw "Manifest is missing required non-empty 'table_row_counts': $ManifestFile"
    }
    foreach ($prop in $manifest.table_row_counts.PSObject.Properties) {
        $manifestCounts[$prop.Name] = [int]$prop.Value
    }
    if ($manifestCounts.Count -eq 0) {
        throw "Manifest 'table_row_counts' is empty: $ManifestFile"
    }
    $missingInManifest = $expectedTables | Where-Object { -not $manifestCounts.ContainsKey($_) }
    if ($missingInManifest) {
        throw "Manifest 'table_row_counts' is missing expected tables: $($missingInManifest -join ', ')"
    }
    $manifestPlainSha = ""
    if ($manifest.PSObject.Properties['plaintext_sha256'] -and $manifest.plaintext_sha256) {
        $manifestPlainSha = "$($manifest.plaintext_sha256)".Trim().ToLowerInvariant()
    } elseif ($manifest.PSObject.Properties['sha256'] -and $manifest.sha256) {
        $manifestPlainSha = "$($manifest.sha256)".Trim().ToLowerInvariant()
    }
    if ($manifestPlainSha) {
        if ($manifestPlainSha -notmatch '^[0-9a-f]{64}$') {
            throw "Manifest contains invalid SHA-256 format."
        }
        if ($manifestPlainSha -ne $actualSha) {
            throw "Dump SHA-256 mismatch against manifest! manifest=$manifestPlainSha actual=$actualSha"
        }
    }
    Write-Host "Manifest pre-validation passed."
}

$stamp = (Get-Date).ToUniversalTime().ToString("yyyyMMddTHHmmssZ")
$containerName = "chronograph-dr-verify-$stamp"
$rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
try {
    $pwBytes = New-Object byte[] 24
    $rng.GetBytes($pwBytes)
    $ephemeralPw = [System.Convert]::ToBase64String($pwBytes)
} finally {
    $rng.Dispose()
}
$dumpDir = [System.IO.Path]::GetDirectoryName($resolvedDump)
$dumpName = [System.IO.Path]::GetFileName($resolvedDump)
$containerAttempted = $false

try {
    Write-Host "Launching isolated ephemeral container '$containerName' (--rm, --network none, no volumes)..."
    $containerAttempted = $true
    & docker run -d --rm `
        --name $containerName `
        --network none `
        -e "POSTGRES_USER=verify_admin" `
        -e "POSTGRES_DB=postgres" `
        -e "POSTGRES_PASSWORD=$ephemeralPw" `
        -v "${dumpDir}:/backups:ro" `
        $PostgresImage | Out-Null
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to launch isolated PostgreSQL container '$containerName'."
    }

    # Wait for ephemeral PostgreSQL readiness on TCP (ignores initdb temporary Unix-socket server)
    $ready = $false
    for ($i = 0; $i -lt 30; $i++) {
        & docker exec $containerName pg_isready -h 127.0.0.1 -U verify_admin -d postgres *> $null
        if ($LASTEXITCODE -eq 0) {
            $ready = $true
            break
        }
        Start-Sleep -Seconds 1
    }
    if (-not $ready) {
        throw "Isolated PostgreSQL container did not become ready within 30 seconds."
    }

    # Verify ephemeral restore engine is PostgreSQL major version 16
    $verifyVerSql = "SELECT current_setting('server_version_num') || '|' || current_setting('server_version');"
    $verifyVerRaw = (& docker exec -e "CG_SQL=$verifyVerSql" $containerName sh -c 'set -euf; IFS=; export PGPASSWORD=${POSTGRES_PASSWORD-}; exec psql -v ON_ERROR_STOP=1 -At -U verify_admin -d postgres -c $CG_SQL' | Out-String).Trim()
    if ($LASTEXITCODE -ne 0 -or -not $verifyVerRaw) {
        throw "Failed querying isolated PostgreSQL version."
    }
    $verParts = $verifyVerRaw -split '\|', 2
    $verNum = 0
    if ($verParts.Count -ne 2 -or -not [int]::TryParse($verParts[0].Trim(), [ref]$verNum) -or $verNum -lt 160000 -or $verNum -ge 170000 -or $verParts[1].Trim() -notmatch '^16(\.|$)') {
        throw "Refusing isolated PostgreSQL image '$PostgresImage' with version '$verifyVerRaw'. Only PostgreSQL major version 16 is permitted."
    }

    # Verify archive TOC before restore
    & docker exec $containerName pg_restore --list "/backups/$dumpName" *> $null
    if ($LASTEXITCODE -ne 0) {
        throw "pg_restore --list failed on '/backups/$dumpName'."
    }
    Write-Host "Archive TOC verified via pg_restore --list."

    # Create isolated database & restore transactionally
    & docker exec -e "CG_DB=$VerifyDbName" $containerName sh -c 'set -euf; IFS=; export PGPASSWORD=${POSTGRES_PASSWORD-}; exec createdb -U verify_admin $CG_DB'
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to create isolated verification DB '$VerifyDbName'."
    }

    & docker exec -e "CG_DB=$VerifyDbName" -e "CG_DUMP=/backups/$dumpName" $containerName sh -c 'set -euf; IFS=; export PGPASSWORD=${POSTGRES_PASSWORD-}; exec pg_restore --exit-on-error --single-transaction --no-owner --no-acl -U verify_admin -d $CG_DB $CG_DUMP'
    if ($LASTEXITCODE -ne 0) {
        throw "pg_restore failed during isolated restore verification."
    }
    Write-Host "Isolated transactional pg_restore succeeded."

    # Check Alembic revision
    $revSql = "SELECT version_num FROM alembic_version LIMIT 1;"
    $restoredRev = (& docker exec -e "CG_DB=$VerifyDbName" -e "CG_SQL=$revSql" $containerName sh -c 'set -euf; IFS=; export PGPASSWORD=${POSTGRES_PASSWORD-}; exec psql -v ON_ERROR_STOP=1 -At -U verify_admin -d $CG_DB -c $CG_SQL' | Out-String).Trim()
    if ($LASTEXITCODE -ne 0) {
        throw "Failed querying alembic_version from restored database."
    }
    if (-not $restoredRev) {
        throw "Restored database is missing alembic_version revision."
    }
    Write-Host "Restored Alembic revision: $restoredRev"

    # Check all required tables and row counts
    $rowCountSql = "SELECT tablename || ',' || ((xpath('/row/cnt/text()', query_to_xml(format('SELECT count(*) AS cnt FROM %I.%I', schemaname, tablename), false, true, '')))[1]::text) FROM pg_tables WHERE schemaname = 'public' ORDER BY tablename;"
    $rowsRaw = @(& docker exec -e "CG_DB=$VerifyDbName" -e "CG_SQL=$rowCountSql" $containerName sh -c 'set -euf; IFS=; export PGPASSWORD=${POSTGRES_PASSWORD-}; exec psql -v ON_ERROR_STOP=1 -At -U verify_admin -d $CG_DB -c $CG_SQL')
    if ($LASTEXITCODE -ne 0) {
        throw "Failed querying table row counts from restored database."
    }
    $restoredCounts = @{}
    foreach ($line in $rowsRaw) {
        if ("$line" -match '^([A-Za-z0-9_]+),([0-9]+)$') {
            $restoredCounts[$matches[1]] = [int]$matches[2]
        }
    }

    $missingTables = $expectedTables | Where-Object { -not $restoredCounts.ContainsKey($_) }
    if ($missingTables) {
        throw "Restored DB is missing expected tables: $($missingTables -join ', ')"
    }
    Write-Host "All $($expectedTables.Count) expected control-plane tables verified present."

    if ($manifest) {
        if ("$($manifest.alembic_revision)".Trim() -ne $restoredRev) {
            throw "Alembic revision mismatch! manifest=$($manifest.alembic_revision) restored=$restoredRev"
        }
        foreach ($tName in $manifestCounts.Keys) {
            $expCount = $manifestCounts[$tName]
            if (-not $restoredCounts.ContainsKey($tName)) {
                throw "Manifest table '$tName' missing after restore."
            }
            if ($restoredCounts[$tName] -ne $expCount) {
                throw "Row count mismatch for '$tName': manifest=$expCount restored=$($restoredCounts[$tName])"
            }
        }
        Write-Host "All $($manifestCounts.Count) manifest table row counts matched exactly."
    }

    Write-Host "ISOLATED RESTORE VERIFICATION PASSED."
} finally {
    if ($containerAttempted) {
        try {
            & docker rm -f $containerName *> $null
        } catch {
            # Best-effort cleanup; never mask the primary verification error.
        }
    }
}
