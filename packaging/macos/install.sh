#!/bin/sh
# Install the Triage spot on a Mac as a launchd daemon.
#
# Joined to a core, with the values the core shows for a new host key:
#   sudo sh install.sh --core <core-host> --ca SHA256:<fp> --tenant <tenant-id> \
#     --name <name> --key tak_<id>_<secret>
#
# --telemetry critical sends only what a prognosis is made from, and the Mac
# is then one computer in the core, not one application for each daemon.
#
# On its own, to try it, with a local page at http://127.0.0.1:8088 :
#   sudo sh install.sh
set -eu

CORE="" CA="" TENANT="" NAME="" KEY="" UI="" TELEMETRY="full"
HERE="$(cd "$(dirname "$0")" && pwd)"
BINARY="$HERE/triage-spot"

die() { echo "install.sh: $*" >&2; exit 1; }

while [ $# -gt 0 ]; do
	case "$1" in
	--core) CORE="$2"; shift 2 ;;
	--ca) CA="$2"; shift 2 ;;
	--tenant) TENANT="$2"; shift 2 ;;
	--name) NAME="$2"; shift 2 ;;
	--key) KEY="$2"; shift 2 ;;
	--ui) UI="$2"; shift 2 ;;
	--telemetry) TELEMETRY="$2"; shift 2 ;;
	--binary) BINARY="$2"; shift 2 ;;
	*) die "unknown argument $1" ;;
	esac
done

[ "$(id -u)" -eq 0 ] || die "run with sudo"
[ -x "$BINARY" ] || die "no agent binary at $BINARY"
case "$TELEMETRY" in full | critical) ;; *) die "--telemetry is full or critical" ;; esac
if [ -n "$CORE" ]; then
	[ -n "$CA" ] && [ -n "$TENANT" ] && [ -n "$NAME" ] || die "--core needs --ca, --tenant and --name"
	case "$CA" in SHA256:*) ;; *) die "--ca must be SHA256:<hex>" ;; esac
	case "$KEY" in "" | tak_*_*) ;; *) die "--key must be an agent key (tak_...)" ;; esac
elif [ -z "$UI" ]; then
	UI="127.0.0.1:8088"
fi
# Each value becomes one XML element of the daemon's property list.
for v in "$CORE" "$CA" "$TENANT" "$NAME" "$UI"; do
	case "$v" in *[\<\>\&\ ]*) die "a value holds a space or one of < > &" ;; esac
done

LABEL=dev.triageagent.spot
PLIST="/Library/LaunchDaemons/$LABEL.plist"
STATE="/Library/Application Support/triage-spot"
BIN=/usr/local/bin/triage-spot
LOG=/var/log/triage-spot.log

launchctl bootout "system/$LABEL" 2>/dev/null || true
install -d -m 0755 /usr/local/bin
install -m 0755 "$BINARY" "$BIN"
install -d -m 0700 "$STATE" "$STATE/join"
if [ -n "$KEY" ]; then
	(umask 077 && printf '%s\n' "$KEY" >"$STATE/join/enroll.key")
fi

{
	cat <<XML
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>$LABEL</string>
  <key>ProgramArguments</key>
  <array>
    <string>$BIN</string>
    <string>--mode=host</string>
    <string>--log-file=$LOG</string>
    <string>--use-metrics-enabled</string>
    <string>--host-telemetry=$TELEMETRY</string>
XML
	if [ -n "$CORE" ]; then
		for a in "--triage-endpoint=wss://$CORE/events/ws" "--target-tenant=$TENANT" \
			"--join-ca-fingerprint=$CA" "--cluster-name=$NAME"; do
			echo "    <string>$a</string>"
		done
	fi
	[ -z "$UI" ] || echo "    <string>--ui-listen=$UI</string>"
	cat <<XML
  </array>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><true/>
  <!-- Background: macOS keeps its CPU and disk use behind the person's. -->
  <key>ProcessType</key><string>Background</string>
</dict>
</plist>
XML
} >"$PLIST"
chmod 0644 "$PLIST"
launchctl bootstrap system "$PLIST"

echo "triage-spot is installed and started. Log: $LOG"
[ -z "$UI" ] || echo "Local page: http://$UI"
