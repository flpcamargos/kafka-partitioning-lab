# Comum às demos de KEDA (ep04-keda.sh e ep09-keda.sh): k3s em container com o KEDA instalado.
# Precisa de internet (imagens e manifesto oficial do KEDA) e do cluster da série no ar. Remova com scripts/series/cluster.sh down.
KEDA=2.21.0
IMAGES="apache/kafka:4.4.0 ghcr.io/kedacore/keda:$KEDA ghcr.io/kedacore/keda-metrics-apiserver:$KEDA ghcr.io/kedacore/keda-admission-webhooks:$KEDA"
k() { dc --profile keda exec -T k3s kubectl "$@"; }
apply() { printf '\n$ kubectl apply -f scripts/series/keda/%s\n' "$1"; k apply -f - < "$ROOT/scripts/series/keda/$1"; }
replicas() { k get deployment "$1" -o 'jsonpath={.spec.replicas}'; }
replicas_are() { [ "$(replicas "$1")" = "$2" ]; }
lag() { q "bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group $1 2>/dev/null" | awk -v g="$1" '$1 == g && $6 != "-" {s += $6} END {print s + 0}'; }
# Os pods usam imagePullPolicy: Never, então as imagens precisam existir no Docker antes de ir para o k3s
import_images() {
  local image
  for image in $IMAGES; do
    docker image inspect "$image" >/dev/null 2>&1 || docker pull -q "$image" || return 1
  done
  ( set -o pipefail; docker save $IMAGES | docker exec -i "$(container k3s)" ctr images import - >/dev/null )
}
keda_up() {
  if k -n keda get deployment keda-operator >/dev/null 2>&1; then note "k3s com KEDA $KEDA já no ar"; return; fi
  dc --profile keda up -d --wait --no-deps k3s >/dev/null 2>&1
  if ! import_images; then
    check "imagens do KEDA no k3s" sim nao
    finish
  fi
  # O CoreDNS do k3s não enxerga o DNS do Docker: ensina os nomes dos brokers a ele
  HOSTS=$(for b in 1 2 3; do echo "      $(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$(container broker-$b)") broker-$b"; done)
  k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: ConfigMap
metadata: {name: coredns-custom, namespace: kube-system}
data:
  kafka.server: |
    broker-1:53 broker-2:53 broker-3:53 {
      hosts {
$HOSTS
      }
    }
YAML
  k -n kube-system rollout restart deployment coredns >/dev/null
  k apply --server-side -f "https://github.com/kedacore/keda/releases/download/v$KEDA/keda-$KEDA.yaml" >/dev/null
  for d in keda-operator keda-metrics-apiserver keda-admission; do k -n keda rollout status deployment $d --timeout=180s; done
  k -n keda get deployments -o custom-columns=NOME:.metadata.name,IMAGEM:.spec.template.spec.containers[0].image
}
