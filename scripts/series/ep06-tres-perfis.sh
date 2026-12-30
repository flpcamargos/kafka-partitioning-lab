#!/usr/bin/env bash
# Ep. 6, fala 14: separa o efeito da idempotência do efeito do acks. A demo gravada (ep06-duplicatas.sh) muda os dois
# juntos; aqui um terceiro perfil usa acks=all com a idempotência desligada. Os três enviam ao mesmo tempo, para
# tópicos com o mesmo líder, e sofrem a mesma pausa.
# Uso: [ROUNDS=5] [PAUSE_S=5] scripts/series/ep06-tres-perfis.sh
. "$(dirname "$0")/lib.sh"
ROUNDS=${ROUNDS:-5}; PAUSE_S=${PAUSE_S:-5}; MESSAGES=${MESSAGES:-50000}
LEADER=${LEADER:-3}   # o broker-1 fica livre para rodar as ferramentas
TAG=$(date +%H%M%S)
PROFILES="acks1-sem acksall-com acksall-sem"
start_evidence ep06 tres-perfis
RESULTS=$(mktemp -d)

unpause() { docker unpause "$(container "broker-$LEADER")" >/dev/null 2>&1; }
trap 'unpause; rm -rf "$RESULTS"' EXIT   # interrompido no meio da pausa, o script não deixa o broker congelado
trap 'exit 130' INT TERM

profile() { # <nome> <idempotência> <acks>
  run "printf 'enable.idempotence=$2\nacks=$3\nretries=2147483647\nrequest.timeout.ms=1000\n' | tee /tmp/$1.properties"
}
topic() { echo "perfil-$1-$TAG-$round"; }
producer_cmd() { # <perfil>
  local acks=""
  [ "$1" = acks1-sem ] && acks=" --acks 1"
  echo "bin/kafka-verifiable-producer.sh --bootstrap-server localhost:9092 --topic $(topic "$1") --max-messages $MESSAGES --throughput 5000$acks --command-config /tmp/$1.properties"
}
# total, repetidas, faltando e recuos (um valor menor que o anterior, na ordem do log)
summary() {
  q "bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic $1 --from-beginning --timeout-ms 8000 2>/dev/null" |
    tr -d '\r' | awk -v n="$MESSAGES" '
    {total++; if (seen[$1]++) dup++; else distinct++; if (NR > 1 && $1 + 0 < last) back++; last = $1 + 0}
    END {printf "%d %d %d %d\n", total, dup, n - distinct, back}'
}
has_data() { [ "$(q "bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic $1 --time latest" | cut -d: -f3)" -gt 3000 ]; }

step "Os três perfis: a segunda e a terceira configuração só diferem na idempotência"
profile acks1-sem false 1
profile acksall-com true all
profile acksall-sem false all

ROWS=""
declare -A DUPLICATES MISSING
for round in $(seq "$ROUNDS"); do
  step "Rodada $round: líder broker-$LEADER congelado por ${PAUSE_S}s, com $MESSAGES mensagens a 5.000/s por perfil"
  for p in $PROFILES; do
    q "bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $(topic "$p") --replica-assignment $LEADER:1:2" >/dev/null
    wait_until 20 "ISR completo de $p" isr_is "$(topic "$p")" 0 3
    [ "$round" = 1 ] && note "$(producer_cmd "$p")"
  done
  PIDS=""
  for p in $PROFILES; do q "$(producer_cmd "$p") 2>/dev/null | grep tool_data" & PIDS="$PIDS $!"; done
  for p in $PROFILES; do wait_until 30 "envio de $p em andamento" has_data "$(topic "$p")"; done
  docker pause "$(container "broker-$LEADER")" >/dev/null
  sleep "$PAUSE_S"   # a duração da pausa é a variável do experimento
  unpause
  wait $PIDS
  PIDS=""
  for p in $PROFILES; do summary "$(topic "$p")" > "$RESULTS/$p" & PIDS="$PIDS $!"; done
  wait $PIDS
  for p in $PROFILES; do
    check "o líder de $p não mudou" "$LEADER" "$(leader_of "$(topic "$p")" 0)"
    read -r total dup missing back < "$RESULTS/$p"
    # Leitura vazia contaria como "0 repetidas"
    check "o tópico de $p foi lido" sim "$([ "$total" -gt 0 ] && echo sim || echo nao)"
    DUPLICATES[$p]=$((${DUPLICATES[$p]:-0} + dup)); MISSING[$p]=$((${MISSING[$p]:-0} + missing))
    ROWS="$ROWS$round $p $total $dup $missing $back\n"
  done
done

step "Resumo"
printf "rodada perfil total repetidas faltando recuos\n$ROWS" | column -t
note "recuos: vezes em que o log traz um número menor que o anterior, ou seja, a ordem de envio quebrou"
check "repetidas com acks=all e idempotência" 0 "${DUPLICATES[acksall-com]}"
check "acks=all sem idempotência repetiu alguma" sim "$([ "${DUPLICATES[acksall-sem]}" -gt 0 ] && echo sim || echo nao)"
check "acks=1 sem idempotência repetiu alguma" sim "$([ "${DUPLICATES[acks1-sem]}" -gt 0 ] && echo sim || echo nao)"
for p in $PROFILES; do check "mensagens faltando em $p" 0 "${MISSING[$p]}"; done
finish
