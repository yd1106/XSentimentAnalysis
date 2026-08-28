#!/usr/bin/env bash
# =============================================================================
# start_kafka.sh — bring up ZooKeeper + the Kafka broker and create the two
# project topics. Idempotent: re-running it on a live broker is a no-op.
#
# Usage:  bash start_kafka.sh          # start broker + ensure topics exist
#         bash start_kafka.sh --reset  # also purge the topics (fresh demo state)
#         bash start_kafka.sh --stop   # stop broker + ZooKeeper
#
# Kafka on this image runs in classic ZooKeeper mode (not KRaft), and its data
# lives in /tmp/kafka-logs + /tmp/zookeeper — so a VM reboot wipes the topics
# and you must run this again.
# =============================================================================

set -uo pipefail

BROKER="localhost:9092"
TOPICS="raw-tweets classified-tweets"

RED=$'\033[31m'; GRN=$'\033[32m'; YLW=$'\033[33m'; BLD=$'\033[1m'; RST=$'\033[0m'
ok()   { printf "  ${GRN}OK${RST}   %s\n" "$*"; }
warn() { printf "  ${YLW}WARN${RST} %s\n" "$*"; }
die()  { printf "  ${RED}FAIL${RST} %s\n" "$*"; exit 1; }
act()  { printf "  ${BLD}->${RST}   %s\n" "$*"; }

# --- resolve a WORKING Kafka home -------------------------------------------
# The image's KAFKA_HOME symlink is broken, so never trust it blindly.
if [ -z "${KAFKA_HOME:-}" ] || [ ! -x "${KAFKA_HOME}/bin/kafka-topics.sh" ]; then
    KAFKA_HOME="$(ls -d /usr/local/kafka/kafka_* /opt/kafka_* "$HOME"/kafka_* 2>/dev/null \
                  | while read -r d; do [ -x "$d/bin/kafka-topics.sh" ] && echo "$d"; done \
                  | sort -V | tail -1)"
    [ -n "$KAFKA_HOME" ] || die "No usable Kafka install found. Run setup_vm.sh first."
    warn "\$KAFKA_HOME was unusable; using $KAFKA_HOME for this run."
fi
K="$KAFKA_HOME"
ok "Kafka home: $K"

port_up() { (ss -ltn 2>/dev/null || netstat -ltn 2>/dev/null) | grep -q ":$1 "; }

wait_port() {  # $1=port $2=seconds $3=label
    for _ in $(seq 1 "$2"); do port_up "$1" && { ok "$3 is up on port $1"; return 0; }; sleep 1; done
    return 1
}

# --- --stop ------------------------------------------------------------------
if [ "${1:-}" = "--stop" ]; then
    act "stopping broker..."; "$K/bin/kafka-server-stop.sh"    >/dev/null 2>&1
    sleep 3
    act "stopping ZooKeeper..."; "$K/bin/zookeeper-server-stop.sh" >/dev/null 2>&1
    sleep 2
    port_up 9092 && warn "port 9092 still listening" || ok "broker stopped"
    port_up 2181 && warn "port 2181 still listening" || ok "ZooKeeper stopped"
    exit 0
fi

# --- ZooKeeper ---------------------------------------------------------------
if port_up 2181; then
    ok "ZooKeeper already running on 2181"
else
    act "starting ZooKeeper..."
    "$K/bin/zookeeper-server-start.sh" -daemon "$K/config/zookeeper.properties"
    wait_port 2181 30 "ZooKeeper" || die "ZooKeeper did not start — see $K/logs/zookeeper.out"
fi

# --- Broker ------------------------------------------------------------------
if port_up 9092; then
    ok "broker already running on 9092"
else
    act "starting Kafka broker..."
    "$K/bin/kafka-server-start.sh" -daemon "$K/config/server.properties"
    wait_port 9092 60 "broker" || die "Broker did not start — see $K/logs/server.log"
fi

# --- Topics ------------------------------------------------------------------
wait_topic_gone() {  # $1=topic $2=seconds — poll instead of guessing a fixed sleep
    for _ in $(seq 1 "$2"); do
        "$K/bin/kafka-topics.sh" --list --bootstrap-server "$BROKER" 2>/dev/null | grep -qx "$1" || return 0
        sleep 1
    done
    return 1
}

if [ "${1:-}" = "--reset" ]; then
    for t in $TOPICS; do
        act "deleting topic $t"
        "$K/bin/kafka-topics.sh" --delete --bootstrap-server "$BROKER" --topic "$t" >/dev/null 2>&1
        # deletion is asynchronous; recreating before it's done resurrects old data
        # under the same topic name instead of a clean slate — so verify, don't guess.
        wait_topic_gone "$t" 30 \
            && ok "topic '$t' deleted" \
            || warn "topic '$t' still listed after 30s — recreating anyway, old data may linger"
    done
fi

for t in $TOPICS; do
    "$K/bin/kafka-topics.sh" --create --if-not-exists --bootstrap-server "$BROKER" \
        --topic "$t" --partitions 1 --replication-factor 1 >/dev/null 2>&1 \
        && ok "topic '$t' ready" \
        || warn "could not create topic '$t'"
done

printf "\n  Topics on %s:\n" "$BROKER"
"$K/bin/kafka-topics.sh" --list --bootstrap-server "$BROKER" | sed 's/^/    /'
printf "\n"
