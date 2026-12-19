#!/bin/sh
# Install the Triage spot on a Mac as a launchd daemon.
#
# Joined to a core, with the values the core shows for a new host key:
#   sudo sh install.sh --core <core-host> --ca SHA256:<fp> --tenant <tenant-id> \
#     --name <name> --key tak_<id>_<secret>
#
# A laptop of a fleet reports over OTLP to a receiver instead (no connection
# held to the core). The same command installs every laptop: it carries the
# fleet's token, and the laptop gets its own certificate from the receiver:
#   sudo sh install.sh --otlp <host:port> --token <token> [--name <name>]
# or with a certificate issued for this laptop:
#   sudo sh install.sh --otlp <host:port> --cert <file> --cert-key <file> [--name <name>]
#
# --telemetry critical sends only what a prognosis is made from, and the Mac
# is then one computer in the core, not one application for each daemon.
#
# On its own, to try it, with a local page at http://127.0.0.1:8088 :
#   sudo sh install.sh
set -eu

CORE="" CA="" TENANT="" NAME="" KEY="" UI="" TELEMETRY="" OTLP="" CERT="" CERTKEY="" TOKEN=""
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
	--otlp) OTLP="$2"; shift 2 ;;
	--cert) CERT="$2"; shift 2 ;;
	--cert-key) CERTKEY="$2"; shift 2 ;;
	--token) TOKEN="$2"; shift 2 ;;
	--binary) BINARY="$2"; shift 2 ;;
	*) die "unknown argument $1" ;;
	esac
done

[ "$(id -u)" -eq 0 ] || die "run with sudo"
[ -x "$BINARY" ] || die "no agent binary at $BINARY"
if [ -n "$OTLP" ]; then
	[ -z "$CORE" ] && [ -z "$KEY" ] || die "--otlp replaces --core and --key"
	if [ -z "$TOKEN" ]; then
		[ -f "$CERT" ] && [ -f "$CERTKEY" ] || die "--otlp needs --token, or --cert and --cert-key, the files of this computer's client certificate"
	fi
	case "$OTLP" in *:*) ;; *) die "--otlp is <host>:<port>" ;; esac
	# Over OTLP a computer reports its parts, which is what critical sends.
	[ -z "$TELEMETRY" ] || [ "$TELEMETRY" = critical ] || die "--otlp sends critical telemetry only"
	TELEMETRY=critical
fi
[ -n "$TELEMETRY" ] || TELEMETRY=full
case "$TELEMETRY" in full | critical) ;; *) die "--telemetry is full or critical" ;; esac
if [ -n "$OTLP" ]; then
	:
elif [ -n "$CORE" ]; then
	[ -n "$CA" ] && [ -n "$TENANT" ] && [ -n "$NAME" ] || die "--core needs --ca, --tenant and --name"
	case "$CA" in SHA256:*) ;; *) die "--ca must be SHA256:<hex>" ;; esac
	case "$KEY" in "" | tak_*_*) ;; *) die "--key must be an agent key (tak_...)" ;; esac
elif [ -z "$UI" ]; then
	UI="127.0.0.1:8088"
fi
# Each value becomes one XML element of the daemon's property list.
for v in "$CORE" "$CA" "$TENANT" "$NAME" "$UI" "$OTLP"; do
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
if [ -n "$OTLP" ]; then
	install -d -m 0700 "$STATE/otlp"
	if [ -n "$TOKEN" ]; then
		rm -f "$STATE/otlp/tls.crt" "$STATE/otlp/tls.key"
		(umask 077 && printf '%s\n' "$TOKEN" >"$STATE/otlp/fleet.token")
	else
		install -m 0600 "$CERT" "$STATE/otlp/tls.crt"
		install -m 0600 "$CERTKEY" "$STATE/otlp/tls.key"
	fi
	rm -f "$STATE/join/enroll.key"
fi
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
	if [ -n "$OTLP" ]; then
		echo "    <string>--export-otlp-endpoint=$OTLP</string>"
		echo "    <string>--export-otlp-cert-file=$STATE/otlp/tls.crt</string>"
		echo "    <string>--export-otlp-key-file=$STATE/otlp/tls.key</string>"
		[ -z "$TOKEN" ] || echo "    <string>--export-otlp-token-file=$STATE/otlp/fleet.token</string>"
		echo "    <string>--join-state-dir=$STATE/join</string>"
		[ -z "$NAME" ] || echo "    <string>--cluster-name=$NAME</string>"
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
