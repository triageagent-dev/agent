#!/bin/sh
# Install the Triage spot on a Linux computer as a systemd service, from the
# unpacked kit (the program and its unit are beside this script).
#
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
# --telemetry critical sends only what a prognosis is made from, and the
# computer is then one computer in the core, not one application for each
# service: a laptop. Without it every service is an application: a server.
set -eu

CORE="" CA="" TENANT="" NAME="" KEY="" TELEMETRY="" OTLP="" CERT="" CERTKEY="" TOKEN=""
HERE="$(cd "$(dirname "$0")" && pwd)"

die() { echo "install.sh: $*" >&2; exit 1; }

while [ $# -gt 0 ]; do
	case "$1" in
	--core) CORE="$2"; shift 2 ;;
	--ca) CA="$2"; shift 2 ;;
	--tenant) TENANT="$2"; shift 2 ;;
	--name) NAME="$2"; shift 2 ;;
	--key) KEY="$2"; shift 2 ;;
	--telemetry) TELEMETRY="$2"; shift 2 ;;
	--otlp) OTLP="$2"; shift 2 ;;
	--cert) CERT="$2"; shift 2 ;;
	--cert-key) CERTKEY="$2"; shift 2 ;;
	--token) TOKEN="$2"; shift 2 ;;
	*) die "unknown argument $1" ;;
	esac
done

[ "$(id -u)" -eq 0 ] || die "run with sudo"
if [ -n "$OTLP" ]; then
	[ -z "$CORE" ] && [ -z "$KEY" ] || die "--otlp replaces --core and --key"
	if [ -z "$TOKEN" ]; then
		[ -f "$CERT" ] && [ -f "$CERTKEY" ] || die "--otlp needs --token, or --cert and --cert-key, the files of this computer's client certificate"
	fi
	case "$OTLP" in *:*) ;; *) die "--otlp is <host>:<port>" ;; esac
	# Over OTLP a computer reports its parts, which is what critical sends.
	[ -z "$TELEMETRY" ] || [ "$TELEMETRY" = critical ] || die "--otlp sends critical telemetry only"
	TELEMETRY=critical
else
	[ -n "$CORE" ] && [ -n "$CA" ] && [ -n "$TENANT" ] && [ -n "$NAME" ] || die "--core, --ca, --tenant and --name are required"
	case "$CA" in SHA256:*) ;; *) die "--ca must be SHA256:<hex>" ;; esac
	case "$KEY" in "" | tak_*_*) ;; *) die "--key must be an agent key (tak_...)" ;; esac
fi
[ -n "$TELEMETRY" ] || TELEMETRY=full
case "$TELEMETRY" in full | critical) ;; *) die "--telemetry is full or critical" ;; esac
# Each value is one word of the service's command line.
for v in "$CORE" "$CA" "$TENANT" "$NAME" "$OTLP"; do
	case "$v" in *[[:space:]]*) die "a value holds a space" ;; esac
done
command -v systemctl >/dev/null 2>&1 || die "systemd is required"
[ -f "$HERE/triage-agent" ] && [ -f "$HERE/triage-agent.service" ] || die "the kit is not complete in $HERE"

systemctl stop triage-agent 2>/dev/null || true
install -m 0755 "$HERE/triage-agent" /usr/bin/triage-agent
install -m 0644 "$HERE/triage-agent.service" /etc/systemd/system/triage-agent.service

umask 077
mkdir -p /etc/triage-agent /var/lib/triage-agent/join
chmod 0700 /var/lib/triage-agent/join
ENV=/etc/triage-agent/env
[ -f "$ENV" ] && cp -p "$ENV" "$ENV.bak"
if [ -n "$OTLP" ]; then
	# Beside the join state: the one place the service may write, and the
	# certificate an enrolment brings is written by the service.
	O=/var/lib/triage-agent/join/otlp
	mkdir -p "$O"
	TOKENARG=""
	if [ -n "$TOKEN" ]; then
		rm -f "$O/tls.crt" "$O/tls.key"
		printf '%s\n' "$TOKEN" >"$O/fleet.token"
		TOKENARG=" --export-otlp-token-file=$O/fleet.token"
	else
		install -m 0600 "$CERT" "$O/tls.crt"
		install -m 0600 "$CERTKEY" "$O/tls.key"
	fi
	cat >"$ENV" <<EOF
# Written by install.sh; after an edit run: systemctl restart triage-agent
TA_ENDPOINT=--export-otlp-endpoint=${OTLP}
TA_JOIN_STATE_DIR=--join-state-dir=/var/lib/triage-agent/join
TA_CLUSTER_NAME=${NAME:+--cluster-name=${NAME}}
TA_COLLECTORS=--log-metrics-enabled --use-metrics-enabled
TA_EXTRA=--host-telemetry=critical --export-otlp-cert-file=$O/tls.crt --export-otlp-key-file=$O/tls.key$TOKENARG
EOF
	rm -f /var/lib/triage-agent/join/enroll.key
else
	cat >"$ENV" <<EOF
# Written by install.sh; after an edit run: systemctl restart triage-agent
TA_ENDPOINT=--triage-endpoint=wss://${CORE}/events/ws
TA_TENANT=--target-tenant=${TENANT}
TA_JOIN_CA_FINGERPRINT=--join-ca-fingerprint=${CA}
TA_JOIN_STATE_DIR=--join-state-dir=/var/lib/triage-agent/join
TA_CLUSTER_NAME=--cluster-name=${NAME}
TA_COLLECTORS=--log-metrics-enabled --use-metrics-enabled
TA_EXTRA=--host-telemetry=${TELEMETRY}
EOF
	if [ -n "$KEY" ]; then
		printf '%s\n' "$KEY" >/var/lib/triage-agent/join/enroll.key
	fi
fi

systemctl daemon-reload
systemctl enable triage-agent >/dev/null 2>&1
systemctl restart triage-agent
echo "triage-agent is installed and started as ${NAME:-$(hostname)}. Follow it with: journalctl -u triage-agent -f"
