# Funções comuns às demos da série. Uso: . "$(dirname "$0")/lib.sh"; start_evidence ep02 nome
# Os tópicos das demos têm nome fixo: rode num cluster recém-criado (cluster.sh reset) para repetir uma demo.
set -u
export MSYS_NO_PATHCONV=1
ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && { pwd -W 2>/dev/null || pwd; })
FAILURES=0
VIA=${VIA:-broker-1}   # container onde os comandos bin/... rodam

dc() { docker compose -f "$ROOT/compose.cluster.yaml" "$@"; }

# Tudo o que a demo mostra vai também para um arquivo em series-lab/build. Só quando todas as conferências passam, o
# finish o copia para docs/experiments/evidence/<episódio>/<nome>.txt: uma demo que falha não apaga a evidência boa.
start_evidence() {
  EVIDENCE="docs/experiments/evidence/$1/$2.txt"
  DRAFT="series-lab/build/demo-evidence/$1/$2.txt"
  mkdir -p "$(dirname "$ROOT/$EVIDENCE")" "$(dirname "$ROOT/$DRAFT")"
  exec > >(tee "$ROOT/$DRAFT") 2>&1
  TEE=$!
  echo "# $1/$2, $(date '+%Y-%m-%d %H:%M:%S %z'), apache/kafka:4.4.0"
}

step() { printf '\n## %s\n' "$*"; }
note() { printf '   %s\n' "$*"; }

# Roda um comando do Kafka como ele aparece no roteiro (bin/kafka-...sh) dentro do broker $VIA, sem mostrar
q() { dc exec -T -w /opt/kafka "$VIA" bash -c "$1"; }

# O mesmo, mostrando o comando antes da saída
run() { printf '\n$ %s\n' "$1"; q "$1"; }

# Comando do host (docker stop, docker pause)
host() { printf '\n$ %s\n' "$*"; "$@"; }

now_ms() { date +%s%3N; }

# Espera uma condição: wait_until <segundos> <descrição> <função ou comando>. O tempo fica em WAITED_MS
wait_until() {
  local limit=$1 what=$2 start
  shift 2
  start=$(now_ms)
  until "$@" >/dev/null 2>&1; do
    if [ $(( $(now_ms) - start )) -ge $(( limit * 1000 )) ]; then
      echo "   TIMEOUT de ${limit}s esperando: $what"
      FAILURES=$((FAILURES + 1))
      return 1
    fi
    sleep 0.3
  done
  WAITED_MS=$(( $(now_ms) - start ))
}

# check <descrição> <esperado> <observado>
check() {
  if [ "$2" = "$3" ]; then
    echo "   OK      $1: $3"
  else
    echo "   FALHOU  $1: esperado '$2', observado '$3'"
    FAILURES=$((FAILURES + 1))
  fi
}

finish() {
  echo
  if [ "$FAILURES" -eq 0 ]; then
    echo "RESULTADO: todas as conferências passaram"
  else
    echo "RESULTADO: $FAILURES conferência(s) falharam"
    echo "Saída em $DRAFT; $EVIDENCE não foi alterado"
  fi
  exec >&- 2>&-   # fecha a saída para o tee terminar de gravar antes da cópia
  wait "$TEE"
  if [ "$FAILURES" -eq 0 ]; then cp "$ROOT/$DRAFT" "$ROOT/$EVIDENCE" || exit 1; fi
  exit "$FAILURES"
}

create_topic() { # <tópico> <partições> <fator> [args]
  run "bin/kafka-topics.sh --create --topic $1 --partitions $2 --replication-factor $3 ${4:-} --bootstrap-server localhost:9092"
}

# Campos do describe de uma partição
describe_line() { q "bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic $1" | grep -P "Partition: $2\t"; }
leader_of() { describe_line "$1" "$2" | sed -E 's/.*Leader: ([^[:space:]]+).*/\1/'; }
isr_of() { describe_line "$1" "$2" | sed -E 's/.*Isr: ([0-9,]*).*/\1/'; }
isr_size() { isr_of "$1" "$2" | tr ',' '\n' | grep -c .; }
isr_is() { [ "$(isr_size "$1" "$2")" = "$3" ]; }
leader_is() { [ "$(leader_of "$1" "$2")" = "$3" ]; }
leader_is_not() { local l; l=$(leader_of "$1" "$2"); [ -n "$l" ] && [ "$l" != "$3" ] && [ "$l" != none ]; }

# Um broker que não seja o de id $1
other_broker() { if [ "$1" = 1 ]; then echo broker-2; else echo broker-1; fi; }
container() { echo "kafka-series-$1-1"; }
