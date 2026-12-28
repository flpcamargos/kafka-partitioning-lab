#!/usr/bin/env bash
# Copia o que os testes do series-lab observaram para docs/experiments/evidence/<ep>/.
# Antes: ./gradlew :series-lab:testComponent, que começa com a pasta de evidência vazia: com --tests, copia só o que rodou.
# Se algum teste falhou, não copia nada.
cd "$(dirname "$0")/../.." || exit 1
[ -d series-lab/build/evidence ] || { echo "rode antes ./gradlew :series-lab:testComponent" >&2; exit 1; }
if grep -lE "<(failure|error)" series-lab/build/test-results/testComponent/*.xml; then
  echo "há teste com falha nos arquivos acima: nada foi copiado" >&2
  exit 1
fi
mkdir -p docs/experiments/evidence && cp -r series-lab/build/evidence/. docs/experiments/evidence/ && ls docs/experiments/evidence/*
