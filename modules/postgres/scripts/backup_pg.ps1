# =============================================================================
# backup_pg.ps1
# Skrip PowerShell Backup pg_dump & Verifikasi Restore untuk `umkm_warehouse`
# Modul            : modules/postgres/scripts/
# Penanggung Jawab : Reza Pahlepi (241712010)
#
# Contoh penggunaan:
#   .\modules\postgres\scripts\backup_pg.ps1
#   .\modules\postgres\scripts\backup_pg.ps1 -VerifyRestore -IncludeZip
#   .\modules\postgres\scripts\backup_pg.ps1 -ContainerName umkm-postgres -OutputDir backups
# =============================================================================

param(
    [ValidateSet("docker", "local")]
    [string]$Mode = "docker",
    [string]$ContainerName = "umkm-postgres",
    [string]$OutputDir = "backups",
    [switch]$IncludeZip,
    [switch]$VerifyRestore
)

$ErrorActionPreference = "Stop"
$RepoRoot = Resolve-Path (Join-Path $PSScriptRoot "..\..\..")
$BackupScript = Join-Path $PSScriptRoot "backup_restore.py"

$PythonCmd = if (Get-Command python -ErrorAction SilentlyContinue) { "python" } else { "py" }

$BackupArgs = @($BackupScript, "backup", "--mode", $Mode, "--container", $ContainerName, "--output-dir", (Join-Path $RepoRoot $OutputDir))
if ($IncludeZip) {
    $BackupArgs += "--zip"
}

Write-Host "[1/2] Menjalankan pg_dump untuk database umkm_warehouse ($Mode)..." -ForegroundColor Cyan
$BackupJson = & $PythonCmd @BackupArgs
$BackupJson | Write-Output
$BackupMeta = $BackupJson | ConvertFrom-Json

if ($VerifyRestore) {
    Write-Host "[2/2] Menjalankan verifikasi restore 100% ke database bersih sementara..." -ForegroundColor Cyan
    & $PythonCmd $BackupScript verify-restore --mode $Mode --container $ContainerName --sql $BackupMeta.sql_path --manifest $BackupMeta.manifest_path
}
