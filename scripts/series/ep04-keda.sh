#!/usr/bin/env bash
# Ep. 4, falas 10 a 16: KEDA 2.21.0 num k3s em container, escalando pela lag.
# Uso: scripts/series/ep04-keda.sh [nome da evidência]. Antes: ./gradlew :series-lab:classes
# Precisa do cluster da série no ar. O k3s fica no ar para o ep09-keda.sh.
. "$(dirname "$0")/lib.sh"
. "$(dirname "$0")/keda/lib.sh"
start_evidence ep04 "${1:-keda}"
members() { q "bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group extrato-keda --members 2>/dev/null" | awk '$1 == "extrato-keda" {print $NF}'; }
seconds() { echo $(( ($(now_ms) - T0) / 1000 )); }

step "Sobe o k3s e instala o KEDA $KEDA"
keda_up

step "Falas 12 e 13: 6 partições, lagThreshold 10, maxReplicaCount 10"
create_topic pagamentos-keda 6 3
apply consumidor.yaml
wait_until 60 "ScaledObject pronto" k wait --for=condition=Ready scaledobject/extrato --timeout=2s
note "sem lag: $(replicas extrato) réplicas"
check "réplicas sem lag" 0 "$(replicas extrato)"
run "seq 1 400 | bin/kafka-console-producer.sh --topic pagamentos-keda --bootstrap-server localhost:9092 --command-property partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner"
T0=$(now_ms); MAX=0; DRAINED=$T0
while [ "$(seconds)" -lt 150 ]; do
  r=$(replicas extrato); l=$(lag extrato-keda)
  printf '   t+%3ds  réplicas %s  lag %s\n' "$(seconds)" "$r" "$l"
  [ "$r" -gt "$MAX" ] && MAX=$r
  [ "$MAX" -ge 6 ] && [ "$l" = 0 ] && { DRAINED=$(now_ms); break; }
  sleep 4   # intervalo de amostragem
done
check "o KEDA para no número de partições" 6 "$MAX"
printf '\n$ kubectl get hpa\n'; k get hpa
wait_until 400 "volta a zero (cooldown de 15 s)" replicas_are extrato 0 && note "zero réplicas $(( ($(now_ms) - DRAINED) / 1000 )) s depois da primeira leitura com lag zero"

step "Fala 13: allowIdleConsumers=true deixa passar das partições"
k patch scaledobject extrato --type=json -p '[{"op":"replace","path":"/spec/triggers/0/metadata/allowIdleConsumers","value":"true"}]'
run "seq 1 1200 | bin/kafka-console-producer.sh --topic pagamentos-keda --bootstrap-server localhost:9092 --command-property partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner"
wait_until 120 "10 réplicas" replicas_are extrato 10
ten_members() { [ "$(members | wc -l)" = 10 ] && [ "$(members | awk '{s += $1} END {print s}')" = 6 ]; }
wait_until 60 "10 membros no grupo" ten_members
note "partições por membro: $(members | paste -sd' ')"
check "réplicas com allowIdleConsumers" 10 "$(replicas extrato)"
check "membros sem partição" 4 "$(members | grep -c '^0$')"
k delete scaledobject extrato >/dev/null; k delete deployment extrato >/dev/null
q "bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic pagamentos-keda" >/dev/null   # para poder rodar de novo no mesmo cluster
finish
