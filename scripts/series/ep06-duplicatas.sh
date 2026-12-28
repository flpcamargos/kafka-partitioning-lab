#!/usr/bin/env bash
# Ep. 6, falas 13 e 14: congela o líder durante o envio e conta as mensagens repetidas.
# O kafka-verifiable-producer grava retries=0, e só o arquivo de configuração muda isso: sem a linha retries, a
# receita do roteiro perde mensagens em vez de repetir.
# Uso: [ROUNDS=5] [PAUSE_S=5] scripts/series/ep06-duplicatas.sh [corrigida | original]
#   corrigida  retries no arquivo; os dois produtores enviam juntos, para tópicos com o mesmo líder, e sofrem a mesma pausa
#   original   os passos 1 a 7 do roteiro como estão escritos: 200 mil mensagens, --producer.config, um produtor por vez
. "$(dirname "$0")/lib.sh"
RECIPE=${1:-corrigida}
ROUNDS=${ROUNDS:-5}; PAUSE_S=${PAUSE_S:-5}
LEADER=${LEADER:-3}   # o broker-1 fica livre para rodar as ferramentas
TAG=$(date +%H%M%S)
PLAIN=/tmp/sem-idempotencia.properties; IDEMPOTENT=/tmp/com-idempotencia.properties
case "$RECIPE" in
  corrigida)
    start_evidence ep06 duplicatas
    MESSAGES=${MESSAGES:-50000}
    PLAIN_ARGS="--acks 1 --command-config $PLAIN"; SECOND_ARGS="--command-config $IDEMPOTENT"; SECOND=com-idempotencia ;;
  original)
    start_evidence ep06 receita-original
    MESSAGES=${MESSAGES:-200000}
    PLAIN_ARGS="--acks 1 --producer.config $PLAIN"; SECOND_ARGS=""; SECOND=padroes-4.4 ;;
  *) echo "uso: $0 [corrigida | original]" >&2; exit 1 ;;
esac

unpause() { docker unpause "$(container "broker-$LEADER")" >/dev/null 2>&1; }
trap unpause EXIT   # interrompido no meio da pausa, o script não deixa o broker congelado
trap 'exit 130' INT TERM

if [ "$RECIPE" = original ]; then
  step "Receita do roteiro, passo 1"
  run "printf 'enable.idempotence=false\nacks=1\nrequest.timeout.ms=1000\n' | tee $PLAIN"
else
  step "Os dois arquivos só diferem na idempotência (e no acks que ela exige)"
  run "printf 'enable.idempotence=false\nacks=1\nretries=2147483647\nrequest.timeout.ms=1000\n' | tee $PLAIN"
  run "printf 'enable.idempotence=true\nacks=all\nretries=2147483647\nrequest.timeout.ms=1000\n' | tee $IDEMPOTENT"
fi

producer_cmd() { echo "bin/kafka-verifiable-producer.sh --bootstrap-server localhost:9092 --topic $1 --max-messages $MESSAGES --throughput 5000 $2"; }
produce() { q "$(producer_cmd "$1" "$2") 2>/dev/null | grep tool_data"; }
values() { q "bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic $1 --from-beginning --timeout-ms 8000 2>/dev/null"; }
# total, repetidas, faltando e recuos (um valor menor que o anterior, na ordem do log)
summary() {
  values "$1" | tr -d '\r' | awk -v n="$MESSAGES" '
    {total++; if (seen[$1]++) dup++; else distinct++; if (NR > 1 && $1 + 0 < last) back++; last = $1 + 0}
    END {printf "%d %d %d %d", total, dup, n - distinct, back}'
}
has_data() { [ "$(q "bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic $1 --time latest" | cut -d: -f3)" -gt 5000 ]; }
freeze_leader() { # <tópico que já precisa estar recebendo>
  wait_until 20 "envio em andamento" has_data "$1"
  docker pause "$(container "broker-$LEADER")" >/dev/null
  sleep "$PAUSE_S"   # a duração da pausa é a variável do experimento
  unpause
}

ROWS=""; PLAIN_DUPLICATES=0; PLAIN_MISSING=0; SECOND_DUPLICATES=0; SECOND_MISSING=0
for round in $(seq "$ROUNDS"); do
  A="garantias-1-$TAG-$round"; B="garantias-2-$TAG-$round"
  step "Rodada $round: líder broker-$LEADER congelado por ${PAUSE_S}s, com $MESSAGES mensagens a 5.000/s"
  for t in "$A" "$B"; do
    q "bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $t --replica-assignment $LEADER:1:2" >/dev/null
  done
  wait_until 20 "ISR completo" isr_is "$B" 0 3
  if [ "$round" = 1 ]; then
    note "fala 13: $(producer_cmd "$A" "$PLAIN_ARGS")"
    note "fala 14: $(producer_cmd "$B" "$SECOND_ARGS")"
  fi
  produce "$A" "$PLAIN_ARGS" & P1=$!
  if [ "$RECIPE" = original ]; then freeze_leader "$A"; wait $P1; fi
  produce "$B" "$SECOND_ARGS" & P2=$!
  if [ "$RECIPE" = original ]; then freeze_leader "$B"; else freeze_leader "$A"; fi
  wait $P1 $P2
  check "o líder não mudou" "$LEADER" "$(leader_of "$A" 0)"
  RA=$(summary "$A"); RB=$(summary "$B")
  # Leitura vazia contaria como "0 repetidas"
  check "os dois tópicos foram lidos" sim "$([ "${RA%% *}" -gt 0 ] && [ "${RB%% *}" -gt 0 ] && echo sim || echo nao)"
  echo "   sem-idempotencia: $RA    $SECOND: $RB   (total repetidas faltando recuos)"
  ROWS="$ROWS$round sem-idempotencia $RA\n$round $SECOND $RB\n"
  read -r _ dup missing _ <<< "$RA"; PLAIN_DUPLICATES=$((PLAIN_DUPLICATES + dup)); PLAIN_MISSING=$((PLAIN_MISSING + missing))
  read -r _ dup missing _ <<< "$RB"; SECOND_DUPLICATES=$((SECOND_DUPLICATES + dup)); SECOND_MISSING=$((SECOND_MISSING + missing))
done

step "Resumo"
printf "rodada produtor total repetidas faltando recuos\n$ROWS" | column -t
note "recuos: vezes em que o log traz um número menor que o anterior, ou seja, a ordem de envio quebrou"
check "repetidas do $SECOND em $ROUNDS rodadas" 0 "$SECOND_DUPLICATES"
if [ "$RECIPE" = original ]; then
  # O resultado registrado é o da receita que não funciona: nada se repete, e mensagens se perdem
  check "repetidas sem idempotência em $ROUNDS rodadas" 0 "$PLAIN_DUPLICATES"
  check "o produtor sem idempotência perdeu mensagens" sim "$([ "$PLAIN_MISSING" -gt 0 ] && echo sim || echo nao)"
  check "mensagens faltando do $SECOND" 0 "$SECOND_MISSING"
else
  check "o produtor sem idempotência repetiu alguma" sim "$([ "$PLAIN_DUPLICATES" -gt 0 ] && echo sim || echo nao)"
  check "mensagens faltando sem idempotência" 0 "$PLAIN_MISSING"
  check "mensagens faltando com idempotência" 0 "$SECOND_MISSING"
fi
finish
