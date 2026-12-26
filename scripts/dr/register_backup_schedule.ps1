<#
.SYNOPSIS
    Generates (or registers with -Apply) a daily Windows Task Scheduler job for ChronoGraph DR backups.

.DESCRIPTION
    Dry-run by default: prints the exact scheduled task configuration without touching Task Scheduler.
    Pass -Apply explicitly to register the daily backup task on a Windows host.
#>
[CmdletBinding()]
param(
    [string]$TaskName = "ChronoGraph-Daily-Postgres-Backup",
    [string]$RepoRoot = "",
    [string]$BackupDir = ".\backups",
    [string]$StartTime = "02:00",
    [int]$RetentionDays = 30,
    [string]$EncryptWithGpgRecipient = "",
    [switch]$Apply
)

$ErrorActionPreference = "Stop"
Set-StrictMode -Version Latest

if ($RetentionDays -lt 1) { throw "RetentionDays must be >= 1." }
if ($StartTime -notmatch '^(?:[01]\d|2[0-3]):[0-5]\d$') { throw "StartTime must be HH:mm (24h)." }

if (-not $RepoRoot) {
    $RepoRoot = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath((Join-Path $PSScriptRoot "..\.."))
}
$backupScript = Join-Path $RepoRoot "scripts\dr\backup_postgres.ps1"
if (-not (Test-Path -LiteralPath $backupScript)) {
    throw "Backup script not found: $backupScript"
}

$argParts = @(
    "-NoProfile",
    "-NonInteractive",
    "-ExecutionPolicy", "Bypass",
    "-File", "`"$backupScript`"",
    "-BackupDir", "`"$BackupDir`"",
    "-RetentionDays", "$RetentionDays"
)
if ($EncryptWithGpgRecipient) {
    $argParts += @("-EncryptWithGpgRecipient", "`"$EncryptWithGpgRecipient`"", "-RemovePlaintextAfterEncrypt")
}
$argLine = $argParts -join " "

if (-not $Apply) {
    Write-Host "[DRY-RUN] Would register Windows Scheduled Task:"
    Write-Host "  Name:        $TaskName"
    Write-Host "  Schedule:    Daily at $StartTime"
    Write-Host "  WorkingDir:  $RepoRoot"
    Write-Host "  Execute:     powershell.exe $argLine"
    Write-Host "  Note:        Set COMPOSE_PROJECT_NAME=chronograph in the service account environment."
    Write-Host "  Re-run with -Apply to register the task."
    exit 0
}

$action = New-ScheduledTaskAction -Execute "powershell.exe" -Argument $argLine -WorkingDirectory $RepoRoot
$trigger = New-ScheduledTaskTrigger -Daily -At $StartTime
$settings = New-ScheduledTaskSettingsSet -StartWhenAvailable -ExecutionTimeLimit (New-TimeSpan -Hours 1)
Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $trigger -Settings $settings -Force | Out-Null
Write-Host "Registered scheduled task '$TaskName' (daily at $StartTime)."
