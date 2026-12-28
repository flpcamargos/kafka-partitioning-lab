#!/usr/bin/env bash
# Ep. 9, fala 14: excludePersistentLag com um grupo travado em 3 partições, KEDA 2.21.0.
. "$(dirname "$0")/lib.sh"
. "$(dirname "$0")/keda/lib.sh"
start_evidence ep09 keda
step "Sobe o k3s e instala o KEDA $KEDA"
keda_up

step "Um grupo com 40 mensagens de lag em cada partição, e o offset parado"
create_topic pedidos-travados 3 3
run "seq 1 150 | bin/kafka-console-producer.sh --topic pedidos-travados --bootstrap-server localhost:9092 --command-property partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner"
run "bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --reset-offsets --group travado --topic pedidos-travados --to-offset 10 --execute"
check "lag do grupo travado" 120 "$(lag travado)"

step "Fala 14: dois ScaledObjects iguais, só muda o excludePersistentLag"
apply persistente.yaml
wait_until 90 "conta-tudo com 3 réplicas" replicas_are conta-tudo 3
for i in 1 2 3 4 5 6; do
  printf '   conta-tudo %s  ignora-persistente %s\n' "$(replicas conta-tudo)" "$(replicas ignora-persistente)"
  sleep 6   # uma leitura do KEDA (5 s) entre amostras
done
printf '\n$ kubectl get hpa\n'; k get hpa
check "excludePersistentLag=false (padrão): uma réplica por partição travada" 3 "$(replicas conta-tudo)"
check "excludePersistentLag=true: a lag travada não escala, mas mantém 1 réplica ativa" 1 "$(replicas ignora-persistente)"
k delete scaledobject conta-tudo ignora-persistente >/dev/null; k delete deployment conta-tudo ignora-persistente >/dev/null
finish
