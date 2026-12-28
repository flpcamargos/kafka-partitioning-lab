#!/usr/bin/env bash
# Copia o que os testes do series-lab observaram para docs/experiments/evidence/<ep>/.
# Antes: ./gradlew :series-lab:testComponent
cd "$(dirname "$0")/../.." || exit 1
[ -d series-lab/build/evidence ] || { echo "rode antes ./gradlew :series-lab:testComponent" >&2; exit 1; }
mkdir -p docs/experiments/evidence && cp -r series-lab/build/evidence/. docs/experiments/evidence/ && ls docs/experiments/evidence/*
