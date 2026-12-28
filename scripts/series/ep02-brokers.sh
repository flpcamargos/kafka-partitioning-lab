#!/usr/bin/env bash
# Ep. 2, falas 5 a 19: líder, réplicas, ISR, queda e volta do líder, min.insync.replicas e eleição unclean.
# Precisa do cluster recém-criado (scripts/series/cluster.sh reset): derruba e religa brokers.
. "$(dirname "$0")/lib.sh"
start_evidence ep02 terminal

describe() { run "bin/kafka-topics.sh --describe --topic $1 --bootstrap-server localhost:9092"; }
start_broker() { host docker start "$(container "broker-$1")"; }
stop_broker() { host docker stop "$(container "broker-$1")"; }
produce() { # <tópico> <acks> <valor>: mostra o erro que o produtor recebe
  run "echo '$3' | bin/kafka-console-producer.sh --topic $1 --bootstrap-server localhost:9092 --command-property acks=$2 --command-property enable.idempotence=false --command-property request.timeout.ms=1500 --command-property delivery.timeout.ms=4000 --command-property linger.ms=0 2>&1 | grep -oE 'ERROR.*|[A-Za-z.]*Exception.*' | cut -c1-170 | sort | uniq -c"
}
consume() { q "bin/kafka-console-consumer.sh --topic $1 --from-beginning --timeout-ms 4000 --bootstrap-server localhost:9092 2>/dev/null"; }

step "Fala 11: três controllers, um deles ativo"
run "bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --replication | cut -f1,3,7"

step "Falas 13 e 14: 3 partições com fator de replicação 3"
dc ps --format 'table {{.Service}}\t{{.Status}}'
create_topic pagamentos 3 3
wait_until 20 "ISR completo" isr_is pagamentos 0 3
describe pagamentos
LEADERS=$(for p in 0 1 2; do leader_of pagamentos $p; done | sort -u | wc -l)
check "brokers diferentes liderando as 3 partições" 3 "$LEADERS"
check "réplicas no ISR da partição 0" 3 "$(isr_size pagamentos 0)"

step "Fala 15: derruba o líder da partição 0 com docker stop (parada graciosa)"
LEADER=$(leader_of pagamentos 0); PREFERRED=$LEADER; VIA=$(other_broker "$LEADER")
stop_broker "$LEADER" &   # em segundo plano, para medir a troca sem o tempo do docker stop
wait_until 30 "novo líder" leader_is_not pagamentos 0 "$LEADER"
note "o líder era o broker $LEADER, e agora é o $(leader_of pagamentos 0); a troca apareceu $WAITED_MS ms depois do docker stop"
wait
wait_until 40 "ISR com 2" isr_is pagamentos 0 2
describe pagamentos
check "réplicas no ISR da partição 0" 2 "$(isr_size pagamentos 0)"

step "Fala 16: o broker volta, alcança o líder e entra no ISR"
start_broker "$LEADER"
wait_until 90 "ISR com 3" isr_is pagamentos 0 3
note "voltou ao ISR $WAITED_MS ms depois do docker start"
describe pagamentos
check "o líder ainda não é a réplica preferida" sim "$([ "$(leader_of pagamentos 0)" != "$PREFERRED" ] && echo sim || echo nao)"
run "bin/kafka-leader-election.sh --bootstrap-server localhost:9092 --election-type preferred --all-topic-partitions | cut -c1-200"
wait_until 20 "líder preferido" leader_is pagamentos 0 "$PREFERRED"
describe pagamentos
check "a liderança voltou para a réplica preferida" "$PREFERRED" "$(leader_of pagamentos 0)"

step "Falas 15 e 16, de novo: mais 2 rodadas da parada graciosa"
for round in 2 3; do
  LEADER=$(leader_of pagamentos 0); VIA=$(other_broker "$LEADER")
  docker stop "$(container "broker-$LEADER")" >/dev/null &
  wait_until 30 "novo líder" leader_is_not pagamentos 0 "$LEADER"; ELECTION=$WAITED_MS
  wait $!
  docker start "$(container "broker-$LEADER")" >/dev/null
  wait_until 90 "ISR com 3" isr_is pagamentos 0 3
  note "rodada $round: líder $LEADER -> $(leader_of pagamentos 0) em $ELECTION ms; de volta ao ISR em $WAITED_MS ms"
done

step "Falas 7 e 15, variação: queda brusca com docker kill, 3 rodadas"
note "sem a parada graciosa, o controller espera o broker.session.timeout.ms (9 s) antes de trocar o líder"
for round in 1 2 3; do
  LEADER=$(leader_of pagamentos 0); VIA=$(other_broker "$LEADER")
  docker kill "$(container "broker-$LEADER")" >/dev/null
  wait_until 40 "novo líder" leader_is_not pagamentos 0 "$LEADER"; ELECTION=$WAITED_MS
  docker start "$(container "broker-$LEADER")" >/dev/null
  wait_until 90 "ISR com 3" isr_is pagamentos 0 3
  note "rodada $round: líder $LEADER -> $(leader_of pagamentos 0) em $ELECTION ms; de volta ao ISR em $WAITED_MS ms"
done

step "Fala 17: os padrões do broker"
VIA=broker-1
run "bin/kafka-configs.sh --bootstrap-server localhost:9092 --describe --entity-type brokers --entity-name 1 --all | grep -oE '^ +(default.replication.factor|min.insync.replicas|replica.lag.time.max.ms|leader.imbalance.check.interval.seconds|auto.leader.rebalance.enable|unclean.leader.election.enable|broker.session.timeout.ms)=[^ ]+'"

step "Fala 18: ISR abaixo do min.insync.replicas"
create_topic pedidos-min2 1 3 "--config min.insync.replicas=2"
create_topic pedidos-min1 1 3 "--config min.insync.replicas=1"
wait_until 20 "ISR completo" isr_is pedidos-min2 0 3
produce pedidos-min2 all antes
stop_broker 2; stop_broker 3
wait_until 40 "ISR com 1" isr_is pedidos-min2 0 1
describe pedidos-min2
note "acks=all com min.insync.replicas=2 e só uma réplica viva:"
ERR=$(produce pedidos-min2 all recusada); echo "$ERR"
check "o produtor recebe NotEnoughReplicas" sim "$(echo "$ERR" | grep -q NotEnoughReplicas && echo sim || echo nao)"
note "acks=all com min.insync.replicas=1 e só uma réplica viva (ep. 6, fala 17: o all virou uma):"
ERR=$(produce pedidos-min1 all uma-copia-so); echo "$ERR"
check "gravou com uma cópia só" "uma-copia-so" "$(consume pedidos-min1)"
note "acks=1 no tópico com min.insync.replicas=2: o mínimo não barra a escrita..."
ERR=$(produce pedidos-min2 1 com-acks-1); echo "$ERR"
run "bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic pedidos-min2 --time latest"
VISIBLE=$(consume pedidos-min2); echo "   o consumidor vê: $(echo "$VISIBLE" | paste -sd' ')"
note "...mas, com Eligible Leader Replicas ligado, o consumidor só vê a mensagem quando o ISR volta ao mínimo"
start_broker 2; start_broker 3
wait_until 90 "ISR com 3" isr_is pedidos-min2 0 3
AFTER=$(consume pedidos-min2); echo "   com o ISR de volta, o consumidor vê: $(echo "$AFTER" | paste -sd' ')"
check "a escrita com acks=1 ficou escondida enquanto o ISR estava abaixo do mínimo" "antes" "$VISIBLE"
check "e apareceu depois" "antes com-acks-1" "$(echo "$AFTER" | paste -sd' ')"

step "Fala 19: cai a última réplica do ISR, e só volta uma que está fora dele"
run "bin/kafka-topics.sh --create --topic contas --replica-assignment 2:3 --bootstrap-server localhost:9092"
wait_until 20 "ISR completo" isr_is contas 0 2
produce contas all saldo-1
stop_broker 3
wait_until 40 "ISR com 1" isr_is contas 0 1
produce contas all saldo-2-so-no-broker-2
stop_broker 2
wait_until 40 "sem líder" leader_is contas 0 none
start_broker 3
wait_until 60 "broker 3 registrado" isr_is pagamentos 0 2
describe contas
check "o Kafka prefere ficar sem líder a eleger a réplica atrasada" none "$(leader_of contas 0)"
start_broker 2
wait_until 60 "líder de volta" leader_is_not contas 0 none
wait_until 60 "ISR completo" isr_is contas 0 2
check "nenhuma mensagem confirmada se perdeu" "saldo-1 saldo-2-so-no-broker-2" "$(consume contas | paste -sd' ')"
finish
