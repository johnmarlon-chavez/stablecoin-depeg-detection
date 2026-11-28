#!/usr/bin/env bash
# Instala y arranca el servicio systemd live_paridad. Ejecutar con sudo desde la raiz del repo:
#   sudo bash scripts/instalar_live_paridad.sh [usuario]
set -euo pipefail
REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
USUARIO="${1:-${SUDO_USER:-$(whoami)}}"
[ -f /etc/default/live_paridad ] || install -m 644 "$REPO/scripts/live_paridad.env.example" /etc/default/live_paridad
sed -e "s|__USUARIO__|$USUARIO|g" -e "s|__REPO__|$REPO|g" "$REPO/scripts/live_paridad.service" \
  > /etc/systemd/system/live_paridad.service
systemctl daemon-reload
systemctl enable --now live_paridad
systemctl status live_paridad --no-pager | head -15
