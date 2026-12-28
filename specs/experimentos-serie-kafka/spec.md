# Experimentos da série Kafka

## Objetivo

Validar com Kafka real as demos e as afirmações técnicas dos 9 roteiros da série sobre Apache Kafka, e guardar a evidência de cada uma para a gravação. A matriz completa, com fala, hipótese e resultado, fica em `docs/experiments/matriz.md`.

Aprovação: spec aprovada por Felipe Camargos em 27 dez. 2026. A aprovação foi registrada neste arquivo em 28 dez. 2026, a pedido dele. Ela autoriza criar as branches, os commits, o código e a documentação. O push das branches foi autorizado depois. O merge depende de uma autorização à parte.

## Regras

- **R1.** O experimento de particionamento existente não muda: nem o código, nem o `compose.yaml`, nem os resultados em `docs/results/`. Uma repetição da POC grava em pasta nova.
- **R2.** Os experimentos da série usam o Kafka 4.4.0, a versão citada nos roteiros, com imagem e dependências de versão explícita.
- **R3.** Comportamento de broker, partição, offset, grupo e rebalance é testado com Kafka em container, sem mock.
- **R4.** Cada script e cada teste confere o resultado e falha se ele não for o registrado. Nenhum relatório traz número que não esteja num arquivo de evidência.
- **R5.** Esperas usam condição verificável com timeout. Pausa fixa só quando o tempo é a variável do experimento (por exemplo, o broker congelado por 5 s).
- **R6.** Medição sensível a tempo roda mais de uma vez. O relatório mostra todas as rodadas e diz que o número vale para esta máquina.
- **R7.** O que não rodou aparece como parcial ou bloqueado, com o motivo.

## Estrutura

- `compose.cluster.yaml`: 3 brokers e 3 controllers em KRaft, em portas que não colidem com as da POC.
- `scripts/series/`: um script por demo de terminal, com os comandos dos roteiros.
- `series-lab/`: módulo Gradle com os testes de componente (Testcontainers) e a app Spring do episódio 7.
- `docs/experiments/`: README, matriz, relatório por episódio, relatório final e `evidence/`.

## Dependências novas (só no `series-lab`)

- BOM do Spring Boot 4.2.1, que traz o Spring for Apache Kafka 4.2.1 citado no episódio 7.
- `kafka-clients` 4.4.0, a versão citada nos roteiros.
- Driver do PostgreSQL e o módulo do Testcontainers dele, para o Outbox do episódio 8.

## Critérios de aceitação

- CA1. `./gradlew check` continua passando, com as suítes que já existiam.
- CA2. Toda demo explícita dos roteiros tem um script ou teste que a executa, ou um registro do motivo de não ter rodado.
- CA3. Cada episódio tem um relatório com: conceito e trecho do roteiro, objetivo e hipótese, topologia, pré-requisitos e comandos, configuração e dados, esperado e observado, evidências, explicação, sequência de gravação, ajustes sugeridos, e limitações e limpeza.
- CA4. As divergências entre roteiro e observação estão listadas, com sugestão de texto.
- CA5. Uma demo ou um teste que falha não substitui a evidência versionada.
- CA6. O `README.md`, o `README.en.md` e o `CODING_STANDARDS.md` descrevem o módulo novo.

## Fora de escopo

- Mudar os roteiros no Google Drive.
- Merge na `main` e publicação dos vídeos.
- Benchmark absoluto de Kafka.
