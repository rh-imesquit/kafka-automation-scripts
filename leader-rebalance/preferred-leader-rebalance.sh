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
PARTITIONS_FILE="/tmp/partitions-to-reassign.json"

# 1. Coletar descrição do tópico
kafka-topics --bootstrap-server "$BOOTSTRAP_SERVER" --describe --topic "$TOPIC_NAME" > "$TMP_FILE"

# 2. Inicializar sets
declare -A leaders_set
declare -A isr_set
declare -A replicas_set

# 3. Extrair dados e popular sets
while IFS= read -r line; do
  partition=$(echo "$line" | sed -E 's/.*Partition: ([0-9]+).*/\1/')
  leader=$(echo "$line" | sed -E 's/.*Leader: ([0-9]+).*/\1/')
  replicas=$(echo "$line" | sed -E 's/.*Replicas: ([0-9,]+).*/\1/' | tr -d '[:space:]')
  isr=$(echo "$line" | sed -E 's/.*Isr: ([0-9,]+).*/\1/' | tr -d '[:space:]')

  leaders_set[$leader]=1

  IFS=',' read -ra rep_arr <<< "$replicas"
  for r in "${rep_arr[@]}"; do
    [[ $r =~ ^[0-9]+$ ]] && replicas_set[$r]=1
  done

  IFS=',' read -ra isr_arr <<< "$isr"
  for i in "${isr_arr[@]}"; do
    [[ $i =~ ^[0-9]+$ ]] && isr_set[$i]=1
  done

done < <(grep "Partition:" "$TMP_FILE")

# 4. Verificar se todas as réplicas estão no ISR
for r in "${!replicas_set[@]}"; do
  if [[ -z "${isr_set[$r]}" ]]; then
    echo "[WARN] Broker $r ainda não está no ISR. Aguardando sincronização..."
    echo "[INFO] Abortando rebalanceamento. Ainda aguardando brokers entrarem no ISR."
    exit 0
  fi
done

# 5. Verificar se todos os brokers do ISR são líderes
rebalance_needed=false
for b in "${!isr_set[@]}"; do
  if [[ -z "${leaders_set[$b]}" ]]; then
    echo "[WARN] Broker $b está no ISR, mas não lidera nenhuma particao."
    rebalance_needed=true
  fi
done

# 6. Se necessário, montar JSON e executar rebalanceamento
if $rebalance_needed; then
  echo "{" > "$PARTITIONS_FILE"
  echo "  \"partitions\": [" >> "$PARTITIONS_FILE"
  grep "Partition:" "$TMP_FILE" | while read -r line; do
    partition=$(echo "$line" | sed -E 's/.*Partition: ([0-9]+).*/\1/')
    echo "    {\"topic\": \"$TOPIC_NAME\", \"partition\": $partition}," >> "$PARTITIONS_FILE"
  done
  sed -i '$ s/,$//' "$PARTITIONS_FILE"  # Remove última vírgula
  echo "  ]" >> "$PARTITIONS_FILE"
  echo "}" >> "$PARTITIONS_FILE"

  echo "[INFO] Desbalanceamento detectado. Executando rebalanceamento de líderes para particoes."

  kafka-leader-election \
    --bootstrap-server "$BOOTSTRAP_SERVER" \
    --election-type PREFERRED \
    --path-to-json-file "$PARTITIONS_FILE"
else
  echo "[INFO] Cluster já está balanceado. Nenhuma ação necessária."
fi

rm -f "$TMP_FILE" "$PARTITIONS_FILE"
