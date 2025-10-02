#!/bin/bash

# Verifica se os argumentos foram passados
if [ $# -ne 2 ]; then
  echo "Formato correto: $0 <bootstrap-server> <topic-name>"
  exit 1
fi

# CONFIG
BOOTSTRAP_SERVER="$1"
TOPIC_NAME="$2"
TMP_FILE="/tmp/kafka-topic-description.txt"
TIMESTAMP=$(date +"%Y%m%d-%H%M%S")
PARTITIONS_FILE="$(pwd)/${TOPIC_NAME}_partitions-to-reassign_${TIMESTAMP}.json"

# 1. Coletar descrição do tópico
kafka-topics --bootstrap-server "$BOOTSTRAP_SERVER" --describe --topic "$TOPIC_NAME" > "$TMP_FILE"

# 2. Inicializar flag
rebalance_needed=false

# 3. Montar JSON apenas se necessário
JSON_CONTENT="{\"partitions\": ["
first_entry=true

# 4. Processar cada partição
while IFS= read -r line; do
  partition=$(echo "$line" | sed -E 's/.*Partition: ([0-9]+).*/\1/')
  leader=$(echo "$line" | sed -E 's/.*Leader: ([0-9]+).*/\1/')
  replicas=$(echo "$line" | sed -E 's/.*Replicas: ([0-9,]+).*/\1/' | tr -d '[:space:]')
  isr=$(echo "$line" | sed -E 's/.*Isr: ([0-9,]+).*/\1/' | tr -d '[:space:]')

  # Pega o líder preferencial (primeira réplica da lista)
  preferred_leader=$(echo "$replicas" | cut -d',' -f1)

  # Caso 1: preferencial está no ISR e não é o líder atual → rebalance
  if [[ "$isr" == *"$preferred_leader"* && "$leader" != "$preferred_leader" ]]; then
    if [ "$first_entry" = true ]; then
      JSON_CONTENT="$JSON_CONTENT {\"topic\": \"$TOPIC_NAME\", \"partition\": $partition}"
      first_entry=false
    else
      JSON_CONTENT="$JSON_CONTENT, {\"topic\": \"$TOPIC_NAME\", \"partition\": $partition}"
    fi
    echo "[INFO] Partição $partition: líder atual=$leader, preferencial=$preferred_leader (no ISR) → será reeleita."
    rebalance_needed=true

  # Caso 2: preferencial ainda não está no ISR
  elif [[ "$isr" != *"$preferred_leader"* ]]; then
    echo "[INFO] Partição $partition: líder preferencial=$preferred_leader ainda não está no ISR (ISR={$isr}). Sem rebalance."

  # Caso 3: já está com o líder preferencial
  else
    echo "[DEBUG] Partição $partition: líder atual=$leader já é o preferencial ($preferred_leader). Nenhuma ação."
  fi

done < <(grep "Partition:" "$TMP_FILE")

JSON_CONTENT="$JSON_CONTENT ]}"

# 5. Executar eleição se necessário
if $rebalance_needed; then
  echo "$JSON_CONTENT" > "$PARTITIONS_FILE"
  echo "[INFO] Rebalanceamento necessário. Arquivo JSON gerado: $PARTITIONS_FILE"
  cat "$PARTITIONS_FILE"

  kafka-leader-election \
    --bootstrap-server "$BOOTSTRAP_SERVER" \
    --election-type PREFERRED \
    --path-to-json-file "$PARTITIONS_FILE"
else
  echo "[INFO] Nenhuma partição precisa de rebalanceamento. Nada a fazer."
fi

rm -f "$TMP_FILE"
