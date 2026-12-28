#!/usr/bin/env bash
# Ep. 8, falas 7, 9, 10, 13 e 16: Outbox com CDC, Debezium 3.0.0.Final e Postgres 17.
. "$(dirname "$0")/lib.sh"
start_evidence ep08 cdc
TOPIC=outbox.event.pedido   # nome padrão do Event Router: outbox.event.<aggregatetype>

sql() { printf '\nloja=# %s\n' "$1"; dc --profile cdc exec -T postgres psql -U demo -d loja -c "$1"; }
sql_value() { dc --profile cdc exec -T postgres psql -U demo -d loja -Atc "$1"; }
running() { [ "$(dc --profile cdc exec -T connect curl -s localhost:8083/connectors/outbox/status | grep -o '"state":"RUNNING"' | wc -l)" = 2 ]; }
end_of() { q "bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic $TOPIC" | awk -F: '{s += $3} END {print s + 0}'; }
end_is() { [ "$(end_of)" = "$1" ]; }
order() { # insere o pedido e o evento, e apaga o evento, tudo na mesma transação (fala 13)
  sql "BEGIN;
INSERT INTO pedidos VALUES ('$1', $2) ON CONFLICT (id) DO UPDATE SET valor = $2;
INSERT INTO outbox VALUES ('$3', 'pedido', '$1', '$4', '{\"pedido\": \"$1\", \"valor\": $2}');
DELETE FROM outbox WHERE id = '$3';
COMMIT;"
}

step "Sobe Postgres (wal_level=logical) e Kafka Connect com Debezium"
dc --profile cdc up -d --wait postgres connect >/dev/null 2>&1
check "wal_level" logical "$(sql_value 'SHOW wal_level')"
sql "CREATE TABLE pedidos (id text PRIMARY KEY, valor int);
CREATE TABLE outbox (id uuid PRIMARY KEY, aggregatetype text, aggregateid text, type text, payload text);"
create_topic $TOPIC 3 3

step "Fala 9: conector com o Outbox Event Router"
CONFIG='{"connector.class":"io.debezium.connector.postgresql.PostgresConnector","plugin.name":"pgoutput",
"database.hostname":"postgres","database.user":"demo","database.password":"demo","database.dbname":"loja",
"topic.prefix":"loja","table.include.list":"public.outbox","tombstones.on.delete":"false",
"key.converter":"org.apache.kafka.connect.storage.StringConverter","value.converter":"org.apache.kafka.connect.storage.StringConverter",
"transforms":"outbox","transforms.outbox.type":"io.debezium.transforms.outbox.EventRouter"}'
echo "$CONFIG"
dc --profile cdc exec -T connect curl -s -o /dev/null -w 'PUT /connectors/outbox/config: HTTP %{http_code}\n' -X PUT -H 'Content-Type: application/json' -d "$CONFIG" localhost:8083/connectors/outbox/config
wait_until 60 "conector e tarefa RUNNING" running

step "Falas 5 e 13: pedido e evento na mesma transação, com DELETE do evento"
order p-1 100 11111111-1111-1111-1111-111111111111 PedidoCriado
order p-2 250 22222222-2222-2222-2222-222222222222 PedidoCriado
order p-1 90 33333333-3333-3333-3333-333333333333 PedidoAlterado
wait_until 30 "3 eventos no tópico" end_is 3
sql "SELECT count(*) AS linhas_na_outbox FROM outbox;"
check "linhas na outbox" 0 "$(sql_value 'SELECT count(*) FROM outbox')"

step "Falas 9 e 10: aggregateid virou a chave, e o id foi para um header"
READ="bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic $TOPIC --from-beginning --timeout-ms 5000 --formatter-property print.partition=true --formatter-property print.headers=true --formatter-property print.key=true"
run "$READ 2>/dev/null"
OUT=$(q "$READ 2>/dev/null")
check "eventos com header id" 3 "$(echo "$OUT" | grep -c 'id:[1-3]\{8\}-')"
check "partições usadas pelo p-1" 1 "$(echo "$OUT" | awk '/\tp-1\t/ {print $1}' | sort -u | wc -l)"

step "Fala 16: o relay para, o pedido é gravado mesmo assim, e o evento sai quando ele volta"
for round in 1 2 3; do
  d=$((round + 3)); PEDIDO="p-$((round + 2))"
  host docker stop "$(container connect)"
  order "$PEDIDO" 50 "$(printf "%08d-%04d-%04d-%04d-%012d" 0 0 0 0 0 | tr 0 "$d")" PedidoCriado
  check "eventos no tópico com o relay parado" $((round + 2)) "$(end_of)"
  host docker start "$(container connect)"
  wait_until 90 "o evento do $PEDIDO" end_is $((round + 3))
  note "rodada $round: $PEDIDO publicado $((WAITED_MS / 1000)) s depois do start (inclui subir o Connect)"
done
run "$READ 2>/dev/null | grep -E 'p-[345]'"
dc --profile cdc rm -sfv postgres connect >/dev/null 2>&1
finish
