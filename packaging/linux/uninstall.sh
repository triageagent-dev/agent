#!/bin/sh
# Remove the Triage spot. --purge also removes its identity and settings.
set -eu
[ "$(id -u)" -eq 0 ] || { echo "run with sudo" >&2; exit 1; }
systemctl disable --now triage-agent 2>/dev/null || true
rm -f /etc/systemd/system/triage-agent.service /usr/bin/triage-agent
systemctl daemon-reload
if [ "${1:-}" = "--purge" ]; then rm -rf /etc/triage-agent /var/lib/triage-agent; fi
echo "triage-agent is removed."
