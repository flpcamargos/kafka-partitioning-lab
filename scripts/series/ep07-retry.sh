#!/usr/bin/env bash
# Ep. 7, falas 9, 10 e 14: retry bloqueante, retry topics e erro permanente, com a app Spring do series-lab.
# Antes: ./gradlew :series-lab:installDist
. "$(dirname "$0")/lib.sh"
start_evidence ep07 terminal
APP=pedidos-app

send() { run "printf '%s\n' $* | bin/kafka-console-producer.sh --topic pedidos --bootstrap-server localhost:9092"; }
describe_cmd() { echo "bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group $1"; }
row() { q "$(describe_cmd "$1") 2>/dev/null" | awk -v t="$2" '$2 == t'; }
lag() { row "$1" pedidos | awk '{print $6}'; }
lag_is() { [ "$(lag "$1")" = "$2" ]; }
owned() { row "$1" "$2" | awk '$7 != "-"' | grep -q .; }
end_of() { q "bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic $1" | awk -F: '{s += $3} END {print s + 0}'; }
end_is() { [ "$(end_of "$1")" = "$2" ]; }
app_up() { # <perfil> <offset reset>
  printf '\n$ PERFIL=%s docker compose -f compose.cluster.yaml --profile demo up -d pedidos-app\n' "$1"
  PERFIL=$1 OFFSET_RESET=$2 dc --profile demo up -d --no-deps --force-recreate $APP >/dev/null 2>&1
}
app_log() { printf '\n$ docker compose -f compose.cluster.yaml logs pedidos-app\n'; dc --profile demo logs --no-log-prefix $APP | grep -E 'pedido processado|DLT' | tail -"${1:-10}"; }

step "Prepara: tópico pedidos com 1 partição, para a fila ficar visível"
create_topic pedidos 1 3

step "Fala 9: retry bloqueante, a cada 1 s"
app_up bloqueante earliest
wait_until 60 "a app com a partição" owned pedidos-bloqueante pedidos
send 100 250 -5
wait_until 20 "o grupo parar no -5" lag_is pedidos-bloqueante 1
run "$(describe_cmd pedidos-bloqueante)"
send 80 90 120
run "$(describe_cmd pedidos-bloqueante)"
check "lag com 3 pedidos bons atrás do -5" 4 "$(lag pedidos-bloqueante)"
send 60 70
run "$(describe_cmd pedidos-bloqueante)"
check "lag subiu com mais 2" 6 "$(lag pedidos-bloqueante)"
app_log
dc --profile demo rm -sfv $APP >/dev/null 2>&1

step "Fala 10: @RetryableTopic"
# latest: esta parte começa daqui, sem reler os pedidos da parte 1
app_up retry-topic latest
for level in retry-1000 retry-2000 retry-4000 dlt; do wait_until 60 "listener do $level" owned "pedidos-retry-topic-$level" "pedidos-$level"; done
wait_until 60 "listener principal" owned pedidos-retry-topic pedidos
run "bin/kafka-topics.sh --bootstrap-server localhost:9092 --list | grep pedidos"
send 100 250 -5 80
wait_until 10 "o tópico principal sem lag" lag_is pedidos-retry-topic 0
note "tópico principal sem lag; o -5 já saiu do caminho"
wait_until 30 "o -5 na DLT" end_is pedidos-dlt 1
run "bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic pedidos-dlt --from-beginning --max-messages 1"
for level in retry-1000 retry-2000 retry-4000 dlt; do check "mensagens em pedidos-$level" 1 "$(end_of pedidos-$level)"; done
send 5
wait_until 10 "o corrigido processado" lag_is pedidos-retry-topic 0
sleep 1   # o log da app sai logo depois do commit
app_log
dc --profile demo rm -sfv $APP >/dev/null 2>&1

step "Fala 14: erro permanente com exclude vai direto para a DLT"
app_up permanente latest
wait_until 60 "listener principal" owned pedidos-permanente pedidos
wait_until 60 "listener da DLT" owned pedidos-permanente-dlt pedidos-dlt
send -7
wait_until 20 "o -7 na DLT" end_is pedidos-dlt 2
for level in retry-1000 retry-2000 retry-4000; do check "pedidos-$level não recebeu o -7" 1 "$(end_of pedidos-$level)"; done
dc --profile demo rm -sfv $APP >/dev/null 2>&1
finish
