#!/usr/bin/env bash
set -euo pipefail

# ChronoGraph — Ubuntu 24.04 LTS Server Provisioning Script (₹0 Free-Tier Compatible)
# Installs Docker Engine, Compose v2, UFW firewall, age, rclone, jq, and cron.
# Non-destructive: safe to re-run. Does NOT invent secrets or deploy paid resources.

if [[ "${EUID}" -ne 0 ]]; then
  echo "ERROR: Run as root (sudo bash scripts/deploy/provision_ubuntu.sh)" >&2
  exit 1
fi

TARGET_USER="${SUDO_USER:-ubuntu}"
INSTALL_DIR="${CHRONOGRAPH_INSTALL_DIR:-/opt/chronograph}"
BACKUP_DIR="${CHRONOGRAPH_BACKUP_DIR:-/var/backups/chronograph}"
LOG_DIR="/var/log/chronograph"

echo "[1/5] Installing system packages..."
export DEBIAN_FRONTEND=noninteractive
apt-get update -y
apt-get install -y --no-install-recommends \
  ca-certificates curl gnupg jq age rclone cron ufw fail2ban

echo "[2/5] Installing Docker Engine and Compose v2..."
if ! command -v docker >/dev/null 2>&1; then
  curl -fsSL https://get.docker.com | sh
fi
if id "${TARGET_USER}" >/dev/null 2>&1; then
  usermod -aG docker "${TARGET_USER}" || true
fi
systemctl enable --now docker
systemctl enable --now cron

echo "[3/5] Configuring UFW firewall (SSH, HTTP 80, HTTPS 443 only)..."
ufw default deny incoming
ufw default allow outgoing
ufw allow OpenSSH
ufw allow 80/tcp
ufw allow 443/tcp
ufw --force enable

echo "[4/5] Creating ChronoGraph directories..."
mkdir -p "${INSTALL_DIR}" "${BACKUP_DIR}" "${LOG_DIR}" "${INSTALL_DIR}/secrets"
chmod 700 "${INSTALL_DIR}/secrets" "${BACKUP_DIR}"
if id "${TARGET_USER}" >/dev/null 2>&1; then
  chown -R "${TARGET_USER}:${TARGET_USER}" "${INSTALL_DIR}" "${BACKUP_DIR}" "${LOG_DIR}"
fi

echo "[5/5] Done. Next steps:"
echo "  1. Re-login so docker group membership applies to ${TARGET_USER}."
echo "  2. Copy repository to ${INSTALL_DIR} and create ${INSTALL_DIR}/.env (chmod 600)."
echo "  3. Place read-only Prometheus bearer token in ${INSTALL_DIR}/secrets/metrics_token (chmod 600)."
echo "  4. Run: bash scripts/deploy/deploy_prod.sh"
