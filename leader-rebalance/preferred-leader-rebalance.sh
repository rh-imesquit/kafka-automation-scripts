#!/usr/bin/env bash

# Preferential Leader Election (multi-tópicos por prioridades em YAML)
# Author: Ian Mesquita (imesquit@redhat.com)

set -euo pipefail

if [ $# -ne 2 ]; then
  echo "Formato correto: $0 <bootstrap-server> <arquivo-yaml>"
  exit 1
fi

BOOTSTRAP_SERVER="$1"
YAML_FILE="$2"

if [ ! -f "$YAML_FILE" ]; then
  echo "[ERROR] Arquivo YAML não encontrado: $YAML_FILE"
  exit 1
fi

process_topic() {
  local topic="$1"

  local TMP_FILE
  TMP_FILE="$(mktemp -t ktopic-desc.XXXXXX)"
  local TIMESTAMP
  TIMESTAMP=$(date +"%Y%m%d-%H%M%S")
  local PARTITIONS_FILE
  PARTITIONS_FILE="$(pwd)/${topic}_partitions-to-reassign_${TIMESTAMP}.json"

  echo "[INFO] Coletando descrição do tópico: $topic"
  kafka-topics --bootstrap-server "$BOOTSTRAP_SERVER" --describe --topic "$topic" > "$TMP_FILE" || {
    echo "[ERROR] Falha ao descrever o tópico '${topic}'. Pulando."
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
      echo "[WARN] Partição $partition do tópico $topic sem líder atual (leader=-1). Pulando."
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
      echo "[INFO] $topic p=$partition: líder atual=$leader, preferencial=$preferred_leader (no ISR) → marcar para eleição."
      rebalance_needed=true
    elif [[ ",$isr," != *",${preferred_leader},"* ]]; then
      echo "[INFO] $topic p=$partition: preferencial=$preferred_leader NÃO está no ISR (ISR={$isr}). Sem rebalance."
    else
      echo "[DEBUG] $topic p=$partition: líder atual=$leader já é o preferencial ($preferred_leader)."
    fi

  done < <(grep "Partition:" "$TMP_FILE" || true)

  JSON_CONTENT="$JSON_CONTENT ]}"

  if $rebalance_needed; then
    echo "$JSON_CONTENT" > "$PARTITIONS_FILE"
    echo "[INFO] Rebalanceamento necessário em '$topic'. JSON gerado: $PARTITIONS_FILE"
    cat "$PARTITIONS_FILE"

    kafka-leader-election \
      --bootstrap-server "$BOOTSTRAP_SERVER" \
      --election-type PREFERRED \
      --path-to-json-file "$PARTITIONS_FILE"
  else
    echo "[INFO] $topic: nenhuma partição precisa de rebalanceamento. Nada a fazer."
  fi

  rm -f "$TMP_FILE"
}

# ---------------------------
# Parse simples do YAML:
#   linha "N:" define prioridade N
#   linhas "- nome-do-topico" listam tópicos dessa prioridade
# Saída do awk: "PRIORIDADE TOPICO"
# Ordena por prioridade e processa tópico a tópico.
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
  echo "[INFO] Prioridade $PRIORITY → tópico: $TOPIC"
  echo "======================"
  process_topic "$TOPIC" || true
done

echo ""
echo "[INFO] Processamento finalizado."