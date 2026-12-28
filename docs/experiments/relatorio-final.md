# Relatório final

Execução de 28 dez. 2026. A [matriz](matriz.md) tem 55 itens: 45 confirmaram o roteiro e 10 pedem algum ajuste. Nenhum ficou bloqueado. O que não foi executado está no fim deste documento.

## Pronto para gravar

| Ep. | Demo do roteiro | Situação |
|---|---|---|
| 1 | dois consumidores lendo os mesmos eventos | pronta, sem mudança |
| 2 | derrubar o líder com 3 brokers | pronta; o compose que faltava agora existe |
| 3 | dois grupos, describe e reset | pronta, **com a fala 10 trocada para eventos com chave** |
| 4 | 1, 3, 6 e 8 instâncias | pronta; trocar a chave do exemplo da fala 8 |
| 4 | KEDA (opcional) | pronta; rodou de ponta a ponta |
| 5 | números da POC | prontos; há uma segunda rodada parecida |
| 6 | duplicatas com o líder congelado | pronta, **só com a receita corrigida** |
| 7 | retry bloqueante e `@RetryableTopic` | pronta; o código do roteiro compilou e rodou |
| 8 | Outbox (era animação) | pronta como demo real, com Debezium |
| 9 | dashboard, describe e JMX | pronta |

## Ajustes sugeridos nos roteiros

Em ordem de importância. Os documentos do Drive não foram alterados.

1. **Ep. 6, receita das falas 13 e 14. Do jeito que está, a demo não funciona.** O `kafka-verifiable-producer.sh` fixa `retries=0`: em 5 rodadas saíram 0 repetidas e de 89 a 100 mensagens perdidas em cada. Acrescente `retries=2147483647` no arquivo, use `--command-config` no lugar de `--producer.config` e rode a fala 14 também com arquivo. Corrigida, deu de 60 a 65 repetidas sem idempotência e 0 com ela, em 5 de 5.
2. **Ep. 3, fala 10.** O `seq 1 30` sem chave põe os 30 eventos numa partição só. Use a versão com chave.
3. **Ep. 4, fala 8.** De 6 para 12 partições, a `cliente-42` não muda (fica na 5). A `cliente-1` muda, da 1 para a 7.
4. **Ep. 7, fala 16.** Um cluster 4.4 novo já vem com `share.version=2`. Só um cluster atualizado precisa conferir. E a DLQ precisa ser configurada no grupo.
5. **Ep. 6, fala 6.** `acks=1` desliga a idempotência sem erro, só com uma linha de log em INFO. Mais de 5 requisições em voo dá erro na criação do produtor.
6. **Ep. 2, fala 18.** Com ELR, abaixo do mínimo a escrita com `acks=1` é aceita, mas fica invisível para o consumidor até o ISR voltar.
7. **Ep. 9, fala 14.** `excludePersistentLag` impede subir réplicas, mas mantém uma no ar.
8. **Ep. 2, fala 7.** Os 30 s valem para réplica viva e lenta. Broker que cai sai pela sessão, de 9 s.
9. **Ep. 3, fala 3, Na tela.** Com 3 partições, a `cliente-42` cai na 2, não na 1.
10. **Ep. 5, fala 18.** O KAFKA-9965 não "segue sem correção": foi encerrado como duplicado em ago. 2025. A correção saiu na 3.9.2 e na 4.0, pelo KAFKA-17632. No 4.4, a divisão foi exata em 9 combinações.
11. **Ep. 7, topo do doc.** As 9 tentativas do `DefaultErrorHandler` sem argumento não têm espera configurada, mas aparecem a cada 0,5 s num tópico parado, por causa do `fetch.max.wait.ms` do consumidor.

São 11 ajustes para 10 itens ⚠️ da matriz: o nono é só um rótulo na tela, e o item da matriz a que ele pertence (3.1) confirmou a fala.

Reforços opcionais: a perda de evento no polling (ep. 8, fala 8) e o fim das 30 tentativas, em que a mensagem é pulada (ep. 7, fala 9).

## Branches e commits

O trabalho foi feito em quatro branches, uma em cima da outra, a partir de `main`. Elas entraram na `main` pelo [PR 1](https://github.com/flpcamargos/kafka-partitioning-lab/pull/1), no commit `15be8ec`, em 28 dez. 2026, e depois foram apagadas.

| Branch | Conteúdo |
|---|---|
| `experiments/serie-kafka-base` | spec, cluster e módulo `series-lab` |
| `experiments/ep01-ep04-fundamentos-e-escala` | ep. 1 a 4 e KEDA |
| `experiments/ep05-ep06-ordem-e-garantias` | ep. 5 e 6 |
| `experiments/ep07-ep09-erros-outbox-lag` | ep. 7 a 9, evidências e toda a documentação |

A última continha tudo. `git log --oneline e5b0e69..aee30af` lista os commits.

## Arquivos

Já existiam e mudaram: `settings.gradle.kts` (inclui o módulo), `README.md` e `README.en.md` (link para esta pasta e estrutura) e `CODING_STANDARDS.md` (o módulo novo e os desvios dele). O resto é novo: `compose.cluster.yaml`, `scripts/series/`, `series-lab/`, `docs/experiments/`, `specs/experimentos-serie-kafka/` e as pastas `docs/results/serie-kafka-*`. O código, o `compose.yaml` e os resultados publicados da POC não foram tocados.

## Testes

`./gradlew check --rerun-tasks`, numa execução só: **115 testes, 0 falhas**.

| Módulo | Testes |
|---|---|
| consumer | 47 |
| load-producer | 31 |
| event-contract | 4 |
| series-lab (novo) | 33 |

`scenario-functions-test.sh` e `comparativo-test.sh` também passaram. As 10 demos de terminal terminaram sem conferência falha. Elas foram refeitas depois da revisão do PR, num cluster limpo. A receita original do ep. 6 roda à parte e confere o resultado ruim que ela dá: nenhuma repetida, e mensagens perdidas.

## Reproduzir

```bash
./gradlew check
./gradlew :series-lab:installDist
scripts/series/cluster.sh reset
scripts/series/ep02-brokers.sh
scripts/series/cluster.sh reset
for d in ep01-log ep03-grupos ep04-escala ep07-retry ep08-cdc ep09-metricas ep06-duplicatas; do scripts/series/$d.sh || echo "$d falhou"; done
scripts/series/ep06-duplicatas.sh original
scripts/series/ep04-keda.sh && scripts/series/ep04-keda.sh keda-2 && scripts/series/ep09-keda.sh
scripts/series/cluster.sh down
```

Benchmarks da POC: comandos no [ep. 3](ep03.md) e no [ep. 5](ep05.md).

## Falhas durante o trabalho

- **Porta ocupada.** Um broker não voltou porque a porta 39092 tinha sido tomada por um cliente. As portas passaram para 29092 a 29094, e as demos dos ep. 2 e 6 foram refeitas.
- **Teste instável do ep. 5.** A inversão de ordem falhou uma vez, porque um consumidor leu as três partições sozinho. Cada thread agora tem uma partição fixa.
- **Teste instável do ep. 9.** A comparação de 2 ms com 40 ms por mensagem falhou em 1 de 6 execuções na revisão do PR: o `sleep` de 2 ms chegou a durar 15 ms em média ([registro](evidence/ep09/observacao-sleep-2ms.txt)). Os tempos passaram para 20 e 200 ms, com três rodadas.
- **Lote preso.** Um produtor idempotente perdeu 102 registros num tópico recém-criado, uma vez. Está no [ep. 6](ep06.md) como observação, não como conclusão.

## Pendente

- **Não executado, por escolha:** réplica viva e lenta por 30 s (ep. 2), preferência por broker rápido (ep. 5), inversão por retry isolada (ep. 5, fala 16), DLQ do Connect e do Streams (ep. 7) e o KIP-939 (ep. 8). O motivo de cada um está na [matriz](matriz.md).
- **Com ressalva:** a rodada nova do benchmark de 10 min dividiu a máquina com outros testes. Sirva-se dela como repetição; os números publicados continuam sendo a referência.
- **Fora do alcance de teste:** números históricos e citações de terceiros (LinkedIn, Uber, Fortune 100) não foram conferidos aqui.
- **Depende de você:** aprovar os ajustes nos roteiros.
