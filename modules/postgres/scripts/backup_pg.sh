#!/usr/bin/env bash
# =============================================================================
# backup_pg.sh
# Skrip Bash Backup pg_dump & Verifikasi Restore untuk `umkm_warehouse`
# Modul            : modules/postgres/scripts/
# Penanggung Jawab : Reza Pahlepi (241712010)
#
# Contoh penggunaan:
#   ./modules/postgres/scripts/backup_pg.sh
#   ./modules/postgres/scripts/backup_pg.sh --verify --zip
# =============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"
MODE="${POSTGRES_BACKUP_MODE:-docker}"
CONTAINER="${POSTGRES_CONTAINER:-umkm-postgres}"
OUTPUT_DIR="${POSTGRES_BACKUP_DIR:-${REPO_ROOT}/backups}"
VERIFY=false
INCLUDE_ZIP=false

for arg in "$@"; do
  case "$arg" in
    --verify) VERIFY=true ;;
    --zip) INCLUDE_ZIP=true ;;
    --local) MODE="local" ;;
    --docker) MODE="docker" ;;
    *) ;;
  esac
done

PYTHON_BIN="python3"
if ! command -v "$PYTHON_BIN" >/dev/null 2>&1; then
  PYTHON_BIN="python"
fi

BACKUP_ARGS=("${SCRIPT_DIR}/backup_restore.py" "backup" "--mode" "$MODE" "--container" "$CONTAINER" "--output-dir" "$OUTPUT_DIR")
if [ "$INCLUDE_ZIP" = true ]; then
  BACKUP_ARGS+=("--zip")
fi

echo "[1/2] Menjalankan pg_dump untuk database umkm_warehouse (${MODE})..."
RESULT="$("$PYTHON_BIN" "${BACKUP_ARGS[@]}")"
echo "$RESULT"

if [ "$VERIFY" = true ]; then
  SQL_PATH="$("$PYTHON_BIN" -c 'import json,sys; d=json.loads(sys.argv[1]); print(d["sql_path"])' "$RESULT")"
  MANIFEST_PATH="$("$PYTHON_BIN" -c 'import json,sys; d=json.loads(sys.argv[1]); print(d["manifest_path"])' "$RESULT")"
  echo "[2/2] Menjalankan verifikasi restore 100% ke database bersih sementara..."
  "$PYTHON_BIN" "${SCRIPT_DIR}/backup_restore.py" verify-restore \
    --mode "$MODE" \
    --container "$CONTAINER" \
    --sql "$SQL_PATH" \
    --manifest "$MANIFEST_PATH"
fi
