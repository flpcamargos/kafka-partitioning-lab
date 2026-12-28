#!/usr/bin/env bash
# Ep. 3, falas 3 a 15: 30 eventos, dois grupos, describe, reset de offset e o grupo novo que não lê nada.
. "$(dirname "$0")/lib.sh"
start_evidence ep03 terminal
T=pagamentos-ep3   # o tópico pagamentos já existe desde o ep. 2

consume() { q "bin/kafka-console-consumer.sh --topic $T --group $1 ${2:-} --timeout-ms 6000 --bootstrap-server localhost:9092 2>/dev/null"; }
describe() { run "bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group $1"; }
offsets() { q "bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic $1 --time latest"; }
# Soma de uma coluna do describe (4 = CURRENT-OFFSET, 6 = LAG)
column() { q "bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group $1" | awk -v c="$2" '$1 == g {s += $c} END {print s + 0}' g="$1"; }

step "Fala 10: 3 partições e 30 eventos sem chave, com seq"
create_topic $T 3 3
run "seq 1 30 | bin/kafka-console-producer.sh --topic $T --bootstrap-server localhost:9092"
offsets $T
USED=$(offsets $T | awk -F: '$3 > 0' | wc -l)
note "partições que receberam algum evento: $USED de 3 (sem chave, o sticky manda o lote inteiro para uma partição)"

step "Fala 10, variação com chave: os mesmos 30 eventos espalhados por cliente"
run "seq 1 30 | awk '{print \"cliente-\" (\$1 % 10) \":\" \$1}' | bin/kafka-console-producer.sh --topic $T --reader-property parse.key=true --reader-property key.separator=: --bootstrap-server localhost:9092"
offsets $T
check "partições com evento" 3 "$(offsets $T | awk -F: '$3 > 0' | wc -l)"
check "total de eventos" 60 "$(offsets $T | awk -F: '{s += $3} END {print s}')"

step "Fala 3: cada chave fica numa partição só, em ordem"
KEYED=$(q "bin/kafka-console-consumer.sh --topic $T --from-beginning --timeout-ms 6000 --formatter-property print.key=true --formatter-property print.partition=true --formatter-property print.offset=true --bootstrap-server localhost:9092 2>/dev/null" | grep cliente-)
echo "$KEYED" | grep -P 'cliente-[2-4]\t'
check "chaves que aparecem em mais de uma partição" 0 "$(echo "$KEYED" | awk '{split($1,p,":"); k=""; for(i=1;i<=NF;i++) if($i ~ /^cliente-/) k=$i; print k, p[2]}' | sort -u | awk '{print $1}' | uniq -d | wc -l)"

step "Falas 8 e 11: dois grupos leem o mesmo tópico, cada um com o seu offset"
check "eventos lidos pelo grupo extrato" 60 "$(consume extrato --from-beginning | wc -l)"
check "eventos lidos pelo grupo notificacao" 60 "$(consume notificacao --from-beginning | wc -l)"

step "Fala 12: CURRENT-OFFSET, LOG-END-OFFSET e LAG"
run "seq 31 40 | bin/kafka-console-producer.sh --topic $T --bootstrap-server localhost:9092"
describe extrato
check "lag depois de 10 eventos novos" 10 "$(column extrato 6)"

step "Fala 13: o reset é recusado com o grupo ativo"
RESET="bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --reset-offsets --group extrato --topic $T --to-earliest"
q "timeout 15 bin/kafka-console-consumer.sh --topic $T --group extrato --bootstrap-server localhost:9092" >/dev/null 2>&1 &
has_member() { q "bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group extrato --members" | grep -q console-consumer; }
wait_until 14 "consumidor no grupo" has_member
ACTIVE=$(run "$RESET --execute 2>&1"); echo "$ACTIVE"
check "a ferramenta recusa" sim "$(echo "$ACTIVE" | grep -qiE 'inactive|not empty|current state' && echo sim || echo nao)"
wait

step "Fala 13: com o grupo parado, --dry-run só mostra e --execute aplica"
group_empty() { ! has_member; }
wait_until 60 "grupo vazio" group_empty
run "$RESET"
check "o dry-run não mudou nada" 70 "$(column extrato 4)"
run "$RESET --execute"
check "offset do extrato depois do reset" 0 "$(column extrato 4)"
check "o extrato relê tudo" 70 "$(consume extrato | wc -l)"
check "o offset do notificacao nem se mexeu" 60 "$(column notificacao 4)"

step "Fala 11: com offset guardado, o --from-beginning não relê"
check "eventos lidos de novo com --from-beginning" 0 "$(consume extrato --from-beginning | wc -l)"

step "Fala 15: um grupo novo, sem --from-beginning, num tópico com 70 eventos"
run "bin/kafka-console-consumer.sh --topic $T --group novo --timeout-ms 6000 --bootstrap-server localhost:9092 2>&1 | grep Processed"
check "eventos lidos pelo grupo novo" 0 "$(consume novo2 | wc -l)"
finish
