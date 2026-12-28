#!/usr/bin/env bash
# Ep. 9, falas 2, 4, 5, 6 e 15: LAG no describe, métricas JMX do broker e do controller, lag de share group.
# Antes: ./gradlew :series-lab:classes
. "$(dirname "$0")/lib.sh"
start_evidence ep09 terminal
export TOPIC=pagamentos-ep9 GROUP_ID=extrato-ep9 PROCESSING_MS=200

jmx_cmd() { echo "bin/kafka-jmx.sh --jmx-url service:jmx:rmi:///jndi/rmi://localhost:9999/jmxrmi --one-time --object-name $1 --attributes Value"; }
# KAFKA_JMX_PORT é do broker; a ferramenta não pode abrir a mesma porta
jmx() { VIA=$1 q "env -u KAFKA_JMX_PORT -u JMX_PORT $(jmx_cmd "$2") 2>/dev/null" | tail -1 | awk -F, '{print $NF}'; }
URP=kafka.server:type=ReplicaManager,name=UnderReplicatedPartitions
UMI=kafka.server:type=ReplicaManager,name=UnderMinIsrPartitionCount
ACC=kafka.controller:type=KafkaController,name=ActiveControllerCount
broker_table() { # <brokers no ar>
  for b in "$@"; do printf '   %-9s UnderReplicatedPartitions=%-4s UnderMinIsrPartitionCount=%s\n' "$b" "$(jmx "$b" $URP)" "$(jmx "$b" $UMI)"; done
}
# Broker que não responde ao JMX devolve vazio, e isso não conta como zero
all_zero() { local m b; for m in "$@"; do for b in broker-1 broker-2 broker-3; do [ "$(jmx "$b" "$m")" = 0 ] || return 1; done; done; }
positive() { [ "$(jmx "$1" "$2")" -gt 0 ]; }
DESCRIBE="bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group $GROUP_ID"
rows() { q "$DESCRIBE 2>/dev/null" | awk -v g=$GROUP_ID '$1 == g'; }
has_lag() { [ "$(rows | awk '$4 != "-" && $6 > 0' | wc -l)" = 3 ]; }

step "Fala 2: LAG = LOG-END-OFFSET - CURRENT-OFFSET"
create_topic $TOPIC 3 3 "--config min.insync.replicas=2"
run "seq 1 300 | bin/kafka-console-producer.sh --topic $TOPIC --bootstrap-server localhost:9092 --command-property partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner"
dc --profile demo up -d --no-deps --force-recreate --scale consumidor=1 consumidor >/dev/null 2>&1
wait_until 40 "o grupo com offset e lag nas 3 partições" has_lag
OUT=$(q "$DESCRIBE"); printf '\n$ %s\n%s\n' "$DESCRIBE" "$OUT"
check "linhas em que LAG = LOG-END - CURRENT" 3 "$(echo "$OUT" | awk -v g=$GROUP_ID '$1 == g && $6 == $5 - $4' | wc -l)"
dc --profile demo rm -sfv consumidor >/dev/null 2>&1

step "Falas 4 e 5: cluster saudável, as duas métricas em zero"
wait_until 60 "ISR completo em todas as partições" all_zero $URP
printf '\n$ %s\n' "$(jmx_cmd $URP)"
broker_table broker-1 broker-2 broker-3
check "soma de UnderMinIsrPartitionCount em zero" sim "$(all_zero $UMI && echo sim || echo nao)"

step "Fala 6: ActiveControllerCount, só um nó com 1"
printf '\n$ %s\n' "$(jmx_cmd $ACC)"
ACTIVE=0
for c in controller-1 controller-2 controller-3; do v=$(jmx $c $ACC); echo "   $c ActiveControllerCount=$v"; ACTIVE=$((ACTIVE + v)); done
check "soma nos 3 controllers" 1 "$ACTIVE"

step "Fala 4: um broker cai, UnderReplicatedPartitions sai do zero"
host docker stop "$(container broker-3)"
wait_until 40 "UnderReplicatedPartitions > 0" positive broker-1 $URP
broker_table broker-1 broker-2
check "UnderMinIsr de $TOPIC com ISR 2 e mínimo 2: acks=all grava" sim "$(q "echo com-dois | bin/kafka-console-producer.sh --topic $TOPIC --bootstrap-server localhost:9092 --command-property acks=all 2>&1" | grep -q NOT_ENOUGH && echo nao || echo sim)"

step "Fala 5: cai o segundo, UnderMinIsrPartitionCount sai do zero e acks=all recebe erro"
host docker stop "$(container broker-2)"
wait_until 40 "UnderMinIsrPartitionCount > 0" positive broker-1 $UMI
broker_table broker-1
OUT=$(q "echo com-um | timeout 40 bin/kafka-console-producer.sh --topic $TOPIC --bootstrap-server localhost:9092 --command-property acks=all --command-property delivery.timeout.ms=6000 --command-property request.timeout.ms=3000 2>&1")
echo "$OUT" | cut -c1-230 | tail -4
check "o produtor com acks=all recebeu NOT_ENOUGH_REPLICAS" sim "$(echo "$OUT" | grep -qiE 'NOT_ENOUGH_REPLICAS|NotEnoughReplicas' && echo sim || echo nao)"
host docker start "$(container broker-2)" "$(container broker-3)"
wait_until 90 "as duas métricas de volta a zero" all_zero $URP $UMI
broker_table broker-1 broker-2 broker-3

step "Fala 15: lag de share group no describe"
create_topic entregas-ep9 1 3
run "bin/kafka-configs.sh --bootstrap-server localhost:9092 --alter --entity-type groups --entity-name entregadores --add-config share.auto.offset.reset=earliest"
run "seq 1 50 | bin/kafka-console-producer.sh --topic entregas-ep9 --bootstrap-server localhost:9092"
run "bin/kafka-console-share-consumer.sh --bootstrap-server localhost:9092 --topic entregas-ep9 --group entregadores --max-messages 20 2>&1 | tail -2"
SHARE="bin/kafka-share-groups.sh --bootstrap-server localhost:9092 --describe --group entregadores"
run "$SHARE"
check "a coluna LAG aparece no share group" sim "$(q "$SHARE 2>/dev/null" | grep -qw LAG && echo sim || echo nao)"
finish
