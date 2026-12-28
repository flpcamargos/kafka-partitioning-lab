#!/usr/bin/env bash
# Ep. 6, falas 13 e 14: congela o líder durante o envio e conta as mensagens repetidas.
# Cada rodada envia para dois tópicos com o mesmo líder ao mesmo tempo, então os dois produtores sofrem a mesma pausa.
# O kafka-verifiable-producer grava retries=0, e só o arquivo de configuração muda isso: sem a linha retries, a
# receita do roteiro perde mensagens em vez de repetir (evidência em ep06/receita-original.txt).
# Uso: [ROUNDS=5] [MESSAGES=50000] [PAUSE_S=5] scripts/series/ep06-duplicatas.sh [nome da evidência]
. "$(dirname "$0")/lib.sh"
start_evidence ep06 "${1:-duplicatas}"
ROUNDS=${ROUNDS:-5}; MESSAGES=${MESSAGES:-50000}; PAUSE_S=${PAUSE_S:-5}
LEADER=${LEADER:-3}   # o broker-1 fica livre para rodar as ferramentas
TAG=$(date +%H%M%S)

step "Os dois arquivos só diferem na idempotência (e no acks que ela exige)"
run "printf 'enable.idempotence=false\nacks=1\nretries=2147483647\nrequest.timeout.ms=1000\n' | tee /tmp/sem-idempotencia.properties"
run "printf 'enable.idempotence=true\nacks=all\nretries=2147483647\nrequest.timeout.ms=1000\n' | tee /tmp/com-idempotencia.properties"

produce() { # <tópico> <args do verifiable producer>
  q "bin/kafka-verifiable-producer.sh --bootstrap-server localhost:9092 --topic $1 --max-messages $MESSAGES --throughput 5000 $2 2>/dev/null | grep tool_data"
}
values() { q "bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic $1 --from-beginning --timeout-ms 8000 2>/dev/null"; }
# total, repetidas, faltando e recuos (um valor menor que o anterior, na ordem do log)
summary() {
  values "$1" | tr -d '\r' | awk -v n="$MESSAGES" '
    {total++; if (seen[$1]++) dup++; else distinct++; if (NR > 1 && $1 + 0 < last) back++; last = $1 + 0}
    END {printf "%d %d %d %d", total, dup, n - distinct, back}'
}
has_data() { [ "$(q "bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic $1 --time latest" | cut -d: -f3)" -gt 5000 ]; }

ROWS=""; IDEMPOTENT_DUPLICATES=0; PLAIN_DUPLICATES=0
for round in $(seq "$ROUNDS"); do
  A="garantias-1-$TAG-$round"; B="garantias-2-$TAG-$round"
  step "Rodada $round: líder broker-$LEADER congelado por ${PAUSE_S}s, com $MESSAGES mensagens a 5.000/s"
  for t in "$A" "$B"; do
    q "bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $t --replica-assignment $LEADER:1:2" >/dev/null
  done
  wait_until 20 "ISR completo" isr_is "$B" 0 3
  if [ "$round" = 1 ]; then
    note "fala 13: bin/kafka-verifiable-producer.sh --bootstrap-server localhost:9092 --topic $A --max-messages $MESSAGES --throughput 5000 --acks 1 --command-config sem-idempotencia.properties"
    note "fala 14: bin/kafka-verifiable-producer.sh --bootstrap-server localhost:9092 --topic $B --max-messages $MESSAGES --throughput 5000 --command-config com-idempotencia.properties"
  fi
  produce "$A" "--acks 1 --command-config /tmp/sem-idempotencia.properties" & P1=$!
  produce "$B" "--command-config /tmp/com-idempotencia.properties" & P2=$!
  wait_until 20 "envio em andamento" has_data "$A"
  docker pause "$(container "broker-$LEADER")" >/dev/null
  sleep "$PAUSE_S"   # a duração da pausa é a variável do experimento
  docker unpause "$(container "broker-$LEADER")" >/dev/null
  wait $P1 $P2
  check "o líder não mudou" "$LEADER" "$(leader_of "$A" 0)"
  RA=$(summary "$A"); RB=$(summary "$B")
  echo "   acks=1 sem idempotência: $RA    com idempotência: $RB   (total repetidas faltando recuos)"
  ROWS="$ROWS$round sem-idempotencia $RA\n$round com-idempotencia $RB\n"
  PLAIN_DUPLICATES=$((PLAIN_DUPLICATES + $(echo "$RA" | cut -d' ' -f2)))
  IDEMPOTENT_DUPLICATES=$((IDEMPOTENT_DUPLICATES + $(echo "$RB" | cut -d' ' -f2)))
done

step "Resumo"
printf "rodada produtor total repetidas faltando recuos\n$ROWS" | column -t
note "recuos: vezes em que o log traz um número menor que o anterior, ou seja, a ordem de envio quebrou"
check "repetidas com idempotência em $ROUNDS rodadas" 0 "$IDEMPOTENT_DUPLICATES"
check "o produtor sem idempotência repetiu alguma" sim "$([ "$PLAIN_DUPLICATES" -gt 0 ] && echo sim || echo nao)"
finish
