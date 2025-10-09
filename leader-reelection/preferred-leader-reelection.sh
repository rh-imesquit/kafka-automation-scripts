#!/usr/bin/env bash

# Preferential Leader Election (multi-topics by priorities in YAML)
# Author: Ian Mesquita (imesquit@redhat.com)

set -euo pipefail

if [ $# -ne 2 ]; then
  echo "Correct format: $0 <bootstrap-server> <yaml-file>"
  exit 1
fi

BOOTSTRAP_SERVER="$1"
YAML_FILE="$2"

if [ ! -f "$YAML_FILE" ]; then
  echo "[ERROR] YAML file not found: $YAML_FILE"
  exit 1
fi

process_topic() {
  local topic="$1"

  local TMP_FILE
  TMP_FILE="$(mktemp -t ktopic-desc.XXXXXX)"
  local TIMESTAMP
  TIMESTAMP=$(date +"%Y%m%d-%H%M%S")
  local PARTITIONS_FILE
  PARTITIONS_FILE="$(pwd)/${topic}_partitions-to-re-elect_${TIMESTAMP}.json"

  echo "[INFO] Collecting topic description: $topic"
  kafka-topics --bootstrap-server "$BOOTSTRAP_SERVER" --describe --topic "$topic" > "$TMP_FILE" || {
    echo "[ERROR] Failed to describe topic '${topic}'. Skipping."
    rm -f "$TMP_FILE"
    return 1
  }

  local rebalance_needed=false
  local JSON_CONTENT='{"partitions": ['
  local first_entry=true
  
  while IFS= read -r line; do
    partition=$(echo "$line" | sed -E 's/.*Partition: ([0-9]+).*/\1/')
    leader=$(echo "$line" | sed -E 's/.*Leader: ([0-9-]+).*/\1/')
    replicas=$(echo "$line" | sed -E 's/.*Replicas: ([0-9,]+).*/\1/' | tr -d '[:space:]')
    isr=$(echo "$line" | sed -E 's/.*Isr: ([0-9,]+).*/\1/' | tr -d '[:space:]')

    if [[ -z "$partition" || -z "$leader" || -z "$replicas" || -z "$isr" ]]; then
      continue
    fi

    if [[ "$leader" == "-1" ]]; then
      echo "[WARN] Partition $partition of topic $topic has no current leader (leader=-1). Skipping."
      continue
    fi

    preferred_leader=$(echo "$replicas" | cut -d',' -f1)

    if [[ ",$isr," == *",${preferred_leader},"* && "$leader" != "$preferred_leader" ]]; then
      if [ "$first_entry" = true ]; then
        JSON_CONTENT="$JSON_CONTENT {\"topic\": \"$topic\", \"partition\": $partition}"
        first_entry=false
      else
        JSON_CONTENT="$JSON_CONTENT, {\"topic\": \"$topic\", \"partition\": $partition}"
      fi
      echo "[INFO] $topic p=$partition: current leader=$leader, preferred=$preferred_leader (in ISR) → marked for election."
      rebalance_needed=true
    elif [[ ",$isr," != *",${preferred_leader},"* ]]; then
      echo "[INFO] $topic p=$partition: preferred=$preferred_leader is NOT in ISR (ISR={$isr}). No rebalance needed."
    else
      echo "[DEBUG] $topic p=$partition: current leader=$leader is already the preferred ($preferred_leader)."
    fi

  done < <(grep "Partition:" "$TMP_FILE" || true)

  JSON_CONTENT="$JSON_CONTENT ]}"

  if $rebalance_needed; then
    echo "$JSON_CONTENT" > "$PARTITIONS_FILE"
    echo "[INFO] Rebalance required for '$topic'. JSON generated: $PARTITIONS_FILE"
    cat "$PARTITIONS_FILE"

    kafka-leader-election \
      --bootstrap-server "$BOOTSTRAP_SERVER" \
      --election-type PREFERRED \
      --path-to-json-file "$PARTITIONS_FILE"
  else
    echo "[INFO] $topic: no partitions require rebalance. Nothing to do."
  fi

  rm -f "$TMP_FILE"
}

# ---------------------------
# Simple YAML parser:
#   line "N:" defines priority N
#   lines "- topic-name" list topics under that priority
# AWK output: "PRIORITY TOPIC"
# Sorts by priority and processes each topic sequentially.
# ---------------------------
awk '
  /^[[:space:]]*[0-9]+:[[:space:]]*$/ {
    prio=$1; sub(":", "", prio); next
  }
  /^[[:space:]]*-[[:space:]]*/ {
    t=$0
    sub(/^[[:space:]]*-[[:space:]]*/, "", t)
    if (prio != "") printf "%d %s\n", prio, t
  }
' "$YAML_FILE" | sort -n -k1,1 | while read -r PRIORITY TOPIC; do
  if [[ -z "${TOPIC:-}" ]]; then
    continue
  fi
  echo ""
  echo "======================"
  echo "[INFO] Priority $PRIORITY - topic: $TOPIC"
  echo "======================"
  process_topic "$TOPIC" || true
done

echo ""
echo "[INFO] Processing completed."
