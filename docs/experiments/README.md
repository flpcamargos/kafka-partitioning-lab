# Experimentos da série Kafka

Validação, com Kafka real, das demos e das afirmações técnicas dos 9 roteiros da série (revisão de 27 dez. 2026). Tudo rodou em 28 dez. 2026, numa máquina só (Windows 11, Docker Desktop, 16 CPUs e 31 GB para o Docker).

- [Matriz de rastreabilidade](matriz.md): cada fala, a hipótese, o experimento e a situação.
- [Relatório final](relatorio-final.md): o que está pronto para gravar, divergências e ajustes sugeridos nos roteiros.
- `evidence/<ep>/`: a saída bruta dos scripts e dos testes. Todo número dos relatórios sai daqui ou de `docs/results/`.

| Ep. | Relatório | Demo de terminal | Testes (`series-lab`) |
|---|---|---|---|
| 1 | [Por que mensageria](ep01.md) | `ep01-log.sh` | `Ep01EventLogTest` |
| 2 | [Brokers e cluster](ep02.md) | `ep02-brokers.sh` | |
| 3 | [Offsets e consumer groups](ep03.md) | `ep03-grupos.sh` | `Ep03ConsumerGroupTest` |
| 4 | [Partições e escala, com KEDA](ep04.md) | `ep04-escala.sh`, `ep04-keda.sh` | `Ep04ScalingTest` |
| 5 | [Particionamento e ordem](ep05.md) | benchmark da POC | `Ep05PartitioningTest` |
| 6 | [Garantias de entrega](ep06.md) | `ep06-duplicatas.sh`, `ep06-duplicatas.sh original`, `ep06-tres-perfis.sh` | `Ep06DeliveryGuaranteesTest` |
| 7 | [Retry topics e DLQ](ep07.md) | `ep07-retry.sh` | `Ep07RetryTest` |
| 8 | [Outbox com Kafka](ep08.md) | `ep08-cdc.sh` | `Ep08OutboxTest` |
| 9 | [Observabilidade e lag](ep09.md) | `ep09-metricas.sh`, `ep09-keda.sh` | `Ep09LagTest` |

## Versões

| Peça | Versão |
|---|---|
| Kafka da série (cluster, testes e clientes) | 4.4.0, `apache/kafka:4.4.0` |
| Spring Boot / Spring for Apache Kafka | 4.2.1 / 4.2.1 |
| Postgres | `postgres:17` |
| Debezium | `debezium/connect:3.0.0.Final` |
| KEDA / Kubernetes | 2.21.0 / `rancher/k3s:v1.34.1-k3s1` |
| Kafka da POC (benchmarks dos ep. 3, 5 e 9) | 4.1.0, o `compose.yaml` que já existia |

## Como rodar

Pré-requisitos: Docker Desktop no ar, JDK 25 e Git Bash. Na raiz do projeto:

```bash
./gradlew :series-lab:installDist              # classes do consumidor lento e a app do ep. 7
scripts/series/cluster.sh up                   # 3 brokers e 3 controllers
scripts/series/ep02-brokers.sh                 # uma demo
scripts/series/cluster.sh reset                # antes de repetir uma demo: os tópicos têm nome fixo
scripts/series/cluster.sh down                 # remove containers e dados da série
```

Testes, sem precisar do cluster (cada classe sobe o próprio Kafka com Testcontainers):

```bash
./gradlew :series-lab:testComponent            # todos
./gradlew :series-lab:testComponent --tests '*Ep07*'
scripts/series/collect-evidence.sh             # copia o observado para docs/experiments/evidence
```

Para digitar os comandos do roteiro à mão, entre num broker. Lá dentro, `localhost:9092` e `bin/...` funcionam como nos roteiros:

```bash
docker compose -f compose.cluster.yaml exec -w /opt/kafka broker-1 bash
```

## Como o cluster é montado

`compose.cluster.yaml` sobe 3 brokers (ids 1 a 3) e 3 controllers (ids 101 a 103). Os controllers são separados para dar para derrubar 2 brokers sem perder o quórum de metadados. O projeto se chama `kafka-series` e usa as portas 29092 a 29094, só em `127.0.0.1`, porque não há autenticação. Não conflita com a POC, que usa a 9092.

Diferenças em relação aos padrões do Kafka: `group.initial.rebalance.delay.ms=0`, para o grupo formar na hora, e fator 3 nos tópicos internos. Os padrões que os roteiros citam não foram mexidos.

## Regras seguidas

- Cada script e cada teste confere o resultado e sai com erro se ele não for o registrado. Uma demo que falha não substitui a evidência guardada: a saída fica em `series-lab/build/demo-evidence/`. O `collect-evidence.sh` também recusa uma execução de testes com falha. A pasta de evidência dos testes é esvaziada a cada execução, então ele nunca copia sobra de outra.
- Medição de tempo roda pelo menos três vezes; a demo do KEDA, os drenos e o benchmark da POC, duas. As tabelas mostram todas as rodadas.
- Esperas usam condição com timeout. Pausa fixa só quando o tempo é a variável, como o broker congelado por 5 s.
- Tempo medido aqui vale para comparar cenários nesta máquina, não como desempenho do Kafka.
- Teste funcional (`series-lab`) e benchmark (`scripts/run-scenario.sh`) ficam separados.

## Se der erro no Windows

- `Unable to establish loopback connection` ao rodar o Gradle pelo Git Bash: aponte o socket do Java para uma pasta curta, com `export JAVA_TOOL_OPTIONS=-Djdk.net.unixdomain.tmpdir=C:/Windows/Temp`. Foi preciso nesta máquina e não tem a ver com o projeto.
- `address already in use` ao religar um broker: não mude as portas para cima de 32768. É a faixa efêmera do Linux do Docker, e um cliente pode ocupar a porta enquanto o broker está parado. Aconteceu aqui com a 39092.
