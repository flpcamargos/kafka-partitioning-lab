#!/usr/bin/env bash
# Ep. 1, falas 14 a 17 e 21: ler não apaga, um segundo consumidor relê tudo, a retenção padrão e a compactação.
. "$(dirname "$0")/lib.sh"
start_evidence ep01 terminal

count() { grep -c '^pix'; }
read_all() { q "bin/kafka-console-consumer.sh --topic pix-recebido --from-beginning --timeout-ms 5000 --bootstrap-server localhost:9092 $1 2>/dev/null"; }

step "Falas 16: cria o tópico e grava 5 eventos de Pix recebido"
create_topic pix-recebido 1 1
run "seq 1 5 | sed 's/^/pix recebido no. /' | bin/kafka-console-producer.sh --topic pix-recebido --bootstrap-server localhost:9092"

step "Fala 17: o primeiro consumidor lê"
note "bin/kafka-console-consumer.sh --topic pix-recebido --from-beginning --bootstrap-server localhost:9092"
FIRST=$(read_all ""); echo "$FIRST"
step "Fala 17: o segundo consumidor, aberto depois, lê os mesmos eventos"
SECOND=$(read_all ""); echo "$SECOND"
check "eventos lidos pelo primeiro" 5 "$(echo "$FIRST" | count)"
check "o segundo leu exatamente o mesmo" "$FIRST" "$SECOND"

step "Falas 14 e 15: as leituras não mexeram no log"
run "bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic pix-recebido --time earliest"
run "bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic pix-recebido --time latest"
check "primeiro offset disponível" "pix-recebido:0:0" "$(q "bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic pix-recebido --time earliest")"
check "fim do log" "pix-recebido:0:5" "$(q "bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic pix-recebido --time latest")"

step "Fala 15: um consumidor volta a um offset antigo (3) e processa de novo"
run "bin/kafka-console-consumer.sh --topic pix-recebido --partition 0 --offset 3 --timeout-ms 5000 --bootstrap-server localhost:9092 2>/dev/null"

step "Falas 14 e 21: padrões de retenção no broker 4.4"
CONFIGS=$(q "bin/kafka-configs.sh --bootstrap-server localhost:9092 --describe --entity-type brokers --entity-name 1 --all" | grep -oE "^ +(log.retention.hours|log.cleanup.policy)=[^ ]+" | tr -d ' ')
echo "$CONFIGS"
check "log.retention.hours" "log.retention.hours=168" "$(echo "$CONFIGS" | grep retention)"
check "log.cleanup.policy" "log.cleanup.policy=delete" "$(echo "$CONFIGS" | grep policy)"
finish
