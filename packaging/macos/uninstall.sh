#!/bin/sh
# Remove the Triage spot from a Mac. --purge also removes its identity,
# history and log.
set -eu
[ "$(id -u)" -eq 0 ] || { echo "uninstall.sh: run with sudo" >&2; exit 1; }
LABEL=dev.triageagent.spot
launchctl bootout "system/$LABEL" 2>/dev/null || true
rm -f "/Library/LaunchDaemons/$LABEL.plist" /usr/local/bin/triage-spot
if [ "${1:-}" = "--purge" ]; then
	rm -rf "/Library/Application Support/triage-spot"
	rm -f /var/log/triage-spot.log /var/log/triage-spot.log.old
fi
echo "triage-spot is removed."
