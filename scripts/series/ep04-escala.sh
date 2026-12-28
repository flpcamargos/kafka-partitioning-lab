#!/usr/bin/env bash
# Ep. 4, falas 3 a 6 e 15: tópico com 6 partições, consumidor de 500 ms por mensagem, 1, 3, 6 e 8 instâncias.
# Antes: ./gradlew :series-lab:classes
. "$(dirname "$0")/lib.sh"
start_evidence ep04 terminal
export TOPIC=pagamentos-ep4 GROUP_ID=extrato-ep4 PROCESSING_MS=500
WINDOW=${WINDOW:-12}; WINDOWS=${WINDOWS:-3}

GROUPS_CMD="bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group $GROUP_ID"
members() { q "$GROUPS_CMD --members 2>/dev/null" | awk -v g="$GROUP_ID" '$1 == g {print $NF}'; }
active_is() { [ "$(members | wc -l)" = "$1" ] && [ "$(members | awk '{s += $1} END {print s}')" = 6 ]; }
committed() { q "$GROUPS_CMD 2>/dev/null" | awk -v g="$GROUP_ID" '$1 == g && $4 != "-" {s += $4} END {print s + 0}'; }

step "Prepara: 6 partições e 3.000 eventos espalhados com o RoundRobinPartitioner"
create_topic $TOPIC 6 3
run "seq 1 3000 | bin/kafka-console-producer.sh --topic $TOPIC --bootstrap-server localhost:9092 --command-property partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner"

SUMMARY=""
for n in 1 3 6 8; do
  step "Fala 15: $n instância(s) no mesmo grupo"
  printf '\n$ docker compose -f compose.cluster.yaml --profile demo up -d --scale consumidor=%s consumidor\n' "$n"
  dc --profile demo up -d --no-deps --no-recreate --scale consumidor=$n consumidor 2>&1 | grep -c Started | sed 's/$/ container(s) novo(s)/;s/^/   /'
  wait_until 60 "$n membros e 6 partições com dono" active_is $n
  run "$GROUPS_CMD --members | awk 'NF {printf \"%-14s %-18s %s\\n\", \$1, \$(NF-1), \$NF}'"
  IDLE=$(members | grep -c '^0$')
  RATES=""
  for window in $(seq "$WINDOWS"); do
    FROM=$(committed); T0=$(now_ms)
    sleep "$WINDOW"   # a janela de medição é a variável
    TO=$(committed); T1=$(now_ms)
    RATE=$(awk -v d=$((TO - FROM)) -v t=$((T1 - T0)) 'BEGIN {printf "%.1f", d * 1000 / t}')
    note "janela $window: $RATE mensagens/s em $(( (T1 - T0) / 1000 )) s"
    RATES="$RATES $RATE"
  done
  MEDIAN=$(echo $RATES | tr " " "\n" | sort -n | sed -n "$(( (WINDOWS + 1) / 2 ))p")
  note "mediana: $MEDIAN mensagens/s; instâncias sem partição: $IDLE"
  SUMMARY="$SUMMARY$n $MEDIAN $IDLE$RATES\n"
  if [ "$n" -gt 6 ]; then EXPECTED=$((n - 6)); else EXPECTED=0; fi
  check "instâncias paradas com $n no grupo" "$EXPECTED" "$IDLE"
done

step "Resumo (teto teórico: 2 mensagens/s por instância com partição)"
printf "instancias mediana paradas janelas\n$SUMMARY" | column -t
RATE6=$(printf "$SUMMARY" | awk '$1 == 6 {print $2}'); RATE8=$(printf "$SUMMARY" | awk '$1 == 8 {print $2}')
check "de 6 para 8 instâncias a vazão não cresce (diferença até 10%)" sim "$(awk -v a="$RATE6" -v b="$RATE8" 'BEGIN {print (b <= a * 1.1) ? "sim" : "nao"}')"
dc --profile demo stop consumidor >/dev/null 2>&1
finish
