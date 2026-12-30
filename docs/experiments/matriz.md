# Matriz de rastreabilidade: roteiro → experimento → evidência

Cada linha liga um trecho dos roteiros (revisão de 27 dez. 2026) a um experimento executado. O resultado está no relatório do episódio, e a saída bruta em `evidence/<ep>/`.

**Prioridade.** Alta: a demo está no roteiro ou a fala afirma um comportamento que dá para medir. Média: reforça uma fala ou o bloco "para quem já usa". Baixa: apoio.

**Situação.** ✅ confirmado como o roteiro diz. ⚠️ executado, e o observado pede ajuste no roteiro ou na demo. ➖ não executado, com o motivo.

Testes: `series-lab/src/test-component/java/com/partitioninglab/series/`. Demos de terminal: `scripts/series/`.

| ID | Ep. / fala | Trecho do roteiro | Conceito | Hipótese | Experimento | Métricas | Evidência | Prior. | Situação |
|---|---|---|---|---|---|---|---|---|---|
| 1.1 | 1 / 12 | "o produtor nunca precisa esperar o consumidor" | Desacoplamento | A vazão do produtor não muda com um consumidor lento | `Ep01EventLogTest`: o consumidor lento lê durante o envio, comparado com o produtor sozinho | tempo de cada um, lag | ep01 | Alta | ✅ |
| 1.2 | 1 / 14, 17 | "ler não apaga nada" | Log e retenção | Dois consumidores leem os mesmos eventos | `ep01-log.sh` | eventos lidos por consumidor, offsets | ep01/terminal | Alta | ✅ |
| 1.3 | 1 / 14 | "Por padrão, o broker guarda por 168 horas" | Retenção padrão | `log.retention.hours=168` | `ep01-log.sh`: `kafka-configs --all` | valor da configuração | ep01/terminal | Alta | ✅ |
| 1.4 | 1 / 15 | "quem apaga o evento é a retenção" | Retenção por tempo | Com `retention.ms` curto, o início do log avança sem ninguém ler | `Ep01EventLogTest` | tempo até apagar, offset inicial | ep01 | Alta | ✅ |
| 1.5 | 1 / 21 | "guarda pelo menos o último valor de cada chave" | Compactação | Sobra ao menos o último valor por chave, com o offset original | `Ep01EventLogTest` | registros antes e depois | ep01 | Média | ✅ |
| 2.1 | 2 / 13, 14 | "os líderes ficaram em brokers diferentes" | Líder e réplicas | 3 partições, 3 líderes, ISR 3 | `ep02-brokers.sh` | Leader, Replicas, Isr | ep02/terminal | Alta | ✅ |
| 2.2 | 2 / 15 | "o líder passou para outra réplica e o ISR encolheu" | Failover | Novo líder e ISR 2 | `ep02-brokers.sh`: `docker stop`, e `docker kill` em 3 rodadas | tempo até o novo líder | ep02/terminal | Alta | ✅ |
| 2.3 | 2 / 16 | "o cluster tenta devolver a liderança" | Réplica preferida | Volta ao ISR sem retomar a liderança; a eleição manual devolve | `ep02-brokers.sh` | tempo até o ISR, líder antes e depois | ep02/terminal | Alta | ✅ |
| 2.4 | 2 / 7 | "30 segundos sem alcançar o líder sai do ISR" | ISR | Um broker morto sai do ISR em 30 s | `ep02-brokers.sh` | tempo de saída | ep02/terminal | Média | ⚠️ |
| 2.5 | 2 / 17 | "vêm com 1 por padrão" | Padrões do broker | RF 1 e mínimo 1 | `ep02-brokers.sh` | valores | ep02/terminal | Alta | ✅ |
| 2.6 | 2 / 18; 6 / 17 | "o produtor recebe um erro em vez da confirmação" | min.insync.replicas | ISR 1 e mínimo 2: erro; mínimo 1: grava com uma cópia | `ep02-brokers.sh` | exceção, mensagens lidas | ep02/terminal | Alta | ✅ |
| 2.7 | 2 / 18, 20 | "só entra em jogo quando o produtor usa acks igual a all" | ELR e mínimo | `acks=1` abaixo do mínimo grava e fica visível | `ep02-brokers.sh` | offsets, mensagens visíveis | ep02/terminal | Média | ⚠️ |
| 2.8 | 2 / 19 | "Desde a versão 0.11 o padrão é esperar" | Eleição unclean | Fica sem líder até a réplica em dia voltar, sem perda | `ep02-brokers.sh` | Leader, mensagens confirmadas | ep02/terminal | Média | ✅ |
| 3.1 | 3 / 3, 4 | "a garantia de ordem é por partição" | Ordem | Ordem dentro da partição, não no tópico | `Ep03ConsumerGroupTest` | sequência lida | ep03 | Alta | ✅ |
| 3.2 | 3 / 10 | "mando 30 eventos com o console producer" | Distribuição | Os 30 eventos se espalham nas 3 partições | `ep03-grupos.sh` com o comando do roteiro | eventos por partição | ep03/terminal | Alta | ⚠️ |
| 3.3 | 3 / 11 a 13 | "ele relê tudo, e o grupo notificacao nem percebe" | Offset por grupo e reset | Reset só com o grupo parado, e só naquele grupo | `ep03-grupos.sh` | CURRENT-OFFSET, LAG, eventos relidos | ep03/terminal | Alta | ✅ |
| 3.4 | 3 / 9 | "mais de 5 minutos sem chamar o poll" | max.poll.interval | Partição passa para outro, e o commit do primeiro falha | `Ep03ConsumerGroupTest`, limite de 6 s | tempo até a reentrega, exceção | ep03 | Média | ✅ |
| 3.5 | 3 / 15 | "um grupo novo [...] começa do fim do tópico" | auto.offset.reset | Grupo novo não recebe o que já estava lá | `ep03-grupos.sh` | eventos lidos | ep03/terminal | Alta | ✅ |
| 3.6 | 3 / 14 a 17 | padrões do consumidor | Padrões do 4.4 | Os valores citados são os do cliente 4.4 | `Ep03ConsumerGroupTest` | valores | ep03 | Média | ✅ |
| 3.7 | 3 / 17 | "No clássico levou 12,4 segundos [...] 27,1 [...] e 16,8" | KIP-848 | A ordem dos três tempos se repete | drenos da POC, rodadas novas | segundos até zerar a lag | `docs/results/serie-kafka-dreno-*` | Alta | ✅ |
| 4.1 | 4 / 3, 4, 15 | "com 8, duas ficam com zero partições" | Teto de consumidores | A vazão cresce até 6 e para | `ep04-escala.sh` | mensagens/s, `#PARTITIONS` | ep04/terminal | Alta | ✅ |
| 4.2 | 4 / 6 | "no máximo duas mensagens por segundo" | Capacidade | 500 ms por mensagem dão no máximo 2/s | `ep04-escala.sh` | mensagens/s com 1 instância | ep04/terminal | Alta | ✅ |
| 4.3 | 4 / 8 | "o mapeamento de chave para partição muda" | Aumento de partições | Parte das chaves muda, e o dado antigo fica | `Ep04ScalingTest` | chaves movidas | ep04 | Alta | ⚠️ |
| 4.4 | 4 / 10 a 14, 16 | "o KEDA não sobe mais réplicas do que o número de partições" | KEDA | 0 → 6 → 0 com máximo 10; com `allowIdleConsumers`, 10 | `ep04-keda.sh` | réplicas, lag | ep04/keda | Média | ✅ |
| 4.5 | 4 / 17, 18 | "o número de consumidores pode passar o de partições" | Share groups | 5 consumidores em 2 partições, todos recebem; offsets maiores terminam antes da reentrega | `Ep04ScalingTest` | registros por consumidor, ordem | ep04 | Média | ✅ |
| 5.1 | 5 / 3 a 5, 11 | sticky, round robin e batch de 1 KB | Particionadores | RR uniforme; sticky em rajadas, que encolhem com o lote | `Ep05PartitioningTest` | partições usadas, fator máx/média, maior sequência | ep05 | Alta | ✅ |
| 5.2 | 5 / 9 a 13 | P99 509 ms, 128 s, 9,7 s e 1.228,8 s | Cauda | A ordem e a grandeza se repetem | benchmark da POC, rodada nova de 10 min | P50, P95, P99, fila, tempo de cauda | [comparativo](../results/serie-kafka-repeticao-continuo/100-uniform/comparativo.md) | Alta | ✅ |
| 5.3 | 5 / 14, 15 | "a conclusão pode ser processada antes da abertura" | Ordem por entidade | Sem chave inverte; com a chave do pedido, não | `Ep05PartitioningTest` | pedidos com DONE antes de OPEN | ep05 | Alta | ✅ |
| 5.4 | 5 / 17 | "removidas no Kafka 4.0" | Classes removidas | Não existem no cliente 4.4 | `Ep05PartitioningTest` | classe ausente | ep05 | Baixa | ✅ |
| 5.5 | 5 / 18 | KAFKA-9965 "segue sem correção" | RoundRobinPartitioner | Tenta reproduzir no 4.4 | `Ep05PartitioningTest`, 9 combinações | fator máx/média, métodos do `Partitioner` | ep05 | Média | ⚠️ não reproduziu; o JIRA foi encerrado em 2025 |
| 6.1 | 6 / 13 e receita | "conto quantas mensagens chegaram repetidas" | Duplicata no retry | A receita gera duplicatas | `ep06-duplicatas.sh original`, 5 rodadas | repetidas, faltantes | ep06/receita-original, ep06/duplicatas | Alta | ⚠️ |
| 6.2 | 6 / 14 | "a contagem deve dar zero" | Idempotência | Zero repetidas no mesmo teste, e elas voltam com `acks=all` sem idempotência | `ep06-duplicatas.sh` e `ep06-tres-perfis.sh`, 5 rodadas cada | repetidas | ep06/duplicatas, ep06/tres-perfis | Alta | ✅ com a receita corrigida |
| 6.3 | 6 / 6 | "ela é desligada" | Idempotência implícita | Configuração em conflito desliga sem erro, com log em INFO | `Ep06DeliveryGuaranteesTest` | configuração efetiva, log, exceção | ep06 | Alta | ⚠️ |
| 6.4 | 6 / 8, 11, 16 | "ele lê até mensagem de transação abortada" | Transações | `read_committed` esconde a abortada; leitura parcial é possível | `Ep06DeliveryGuaranteesTest` | mensagens por isolamento | ep06 | Alta | ✅ |
| 6.5 | 6 / 9, 10 | "ele é recusado" | Zumbis e offsets na transação | O produtor de época menor recebe erro | `Ep06DeliveryGuaranteesTest` | exceção, mensagens visíveis | ep06 | Média | ✅ |
| 6.6 | 6 / 12 | "salva a posição e depois processa" | Semântica do consumidor | A ordem decide entre perder e repetir | `Ep06DeliveryGuaranteesTest` | mensagens processadas | ep06 | Alta | ✅ |
| 7.1 | 7 / 2, 9 | "olha a lag da partição subindo" | Retry bloqueante | O offset para, e a lag cresce atrás do erro | `Ep07RetryTest`, `ep07-retry.sh` | CURRENT-OFFSET, LAG | ep07 | Alta | ✅ |
| 7.2 | 7 / 6, 7, 10 | "a ruim desce pelos tópicos de retry e chega no dlt" | @RetryableTopic | Cria os 4 tópicos, e as boas passam | os mesmos | tópicos, mensagens por tópico | ep07 | Alta | ✅ |
| 7.3 | 7 / 8, 13 | "o atraso é um mínimo" | Espera entre níveis | Ninguém processa antes do horário do header | `Ep07RetryTest` | ms depois do horário marcado | ep07 | Média | ✅ |
| 7.4 | 7 / 14 | "quais exceções não devem ter retry" | Erro permanente | `exclude` manda direto para a DLT | os mesmos | mensagens nos tópicos de retry | ep07 | Alta | ✅ |
| 7.5 | 7, topo do doc | "9 tentativas sem espera" | DefaultErrorHandler | 9 novas tentativas, sem espera | `Ep07RetryTest`, com o handler de verdade | entregas, tempo entre a primeira e a última | ep07 | Média | ⚠️ |
| 7.6 | 7 / 16 | "precisa ligar a versão 2 dos share groups" | DLQ de share group | Registro rejeitado vai para a DLQ | `Ep07RetryTest` | mensagens na DLQ, headers, `share.version` | ep07 | Média | ⚠️ |
| 8.1 | 8 / 3 | "o evento se perde [...] algo que não aconteceu" | Dual write | Banco e Kafka discordam nos dois cenários | `Ep08OutboxTest` | linhas e mensagens | ep08 | Alta | ✅ |
| 8.2 | 8 / 5, 6, 16 | "o relay publica quando o Kafka volta" | Outbox | O evento espera na tabela e sai depois | `Ep08OutboxTest`, Kafka pausado | pendentes, mensagens | ep08 | Alta | ✅ |
| 8.3 | 8 / 10, 11, 16 | "o consumidor descarta a repetida pelo id" | Idempotência no consumidor | Duas no log, um efeito | `Ep08OutboxTest` | mensagens, saldo | ep08 | Alta | ✅ |
| 8.4 | 8 / 8 | "a ordem da tabela pode não bater com a ordem do commit" | Polling | A consulta vê B antes de A | `Ep08OutboxTest` | ordem por consulta | ep08 | Média | ✅ |
| 8.5 | 8 / 7, 9, 10, 13 | Outbox Event Router | CDC | Chave = aggregateid, id no header, tabela vazia | `ep08-cdc.sh` | chave, header, linhas | ep08/cdc | Alta | ✅ |
| 8.6 | 8 / 17, 18 | LSN como marca d'água; `pg_logical_emit_message` | Outbox sem tabela | Evento no WAL, e repetidas descartadas pela LSN | `Ep08OutboxTest` | LSN, aplicados | ep08 | Baixa | ✅ |
| 9.1 | 9 / 2, 3 | "é o LOG-END-OFFSET menos o CURRENT-OFFSET" | Lag | A conta fecha, e bate com `records-lag-max` | `ep09-metricas.sh`, `Ep09LagTest` | LAG, records-lag-max | ep09 | Alta | ✅ |
| 9.2 | 9 / 4 a 6 | "o normal é zero" | Métricas do broker | Zero saudável, sobe com broker fora; um controller com 1 | `ep09-metricas.sh` | três MBeans | ep09/terminal | Alta | ✅ |
| 9.3 | 9 / 7, 8 | "alta e estável", "cresce sem parar", "concentrada" | Leitura da lag | Os três desenhos aparecem | `Ep09LagTest` | lag por partição por segundo | ep09 | Alta | ✅ |
| 9.4 | 9 / 9 a 12 | 2.972, 5 mil, 400, 27 mil, 1 s e 1.439 s | Lag na POC | A grandeza se repete | benchmark da POC, rodada nova | fila, tempo para zerar | comparativo do 5.2 | Alta | ✅ |
| 9.5 | 9 / 13 | "não diz quanto tempo de atraso isso representa" | Lag × tempo | Mesma lag, tempos bem diferentes | `Ep09LagTest` | ms para zerar | ep09 | Média | ✅ |
| 9.6 | 9 / 14 | "ignora a lag das partições cujo offset não andou" | excludePersistentLag | Grupo travado não segura réplica | `ep09-keda.sh` | réplicas | ep09/keda | Média | ⚠️ |
| 9.7 | 9 / 15 | "métricas de lag para as share partitions" | Lag de share group | A lag aparece no describe | `ep09-metricas.sh` | coluna LAG | ep09/terminal | Média | ✅ |

## Não executado

| Ep. / fala | Trecho | Motivo |
|---|---|---|
| 2 / 7 | réplica viva, mas lenta, por 30 s | Precisaria estrangular a rede ou o disco de um broker. O que foi medido é a saída por queda (2.4) |
| 5 / 4 | "tenta mandar mais dados para os brokers mais rápidos" | Mesmo motivo; os testes usam um broker |
| 5 / 16 | "um retry pode inverter a ordem" | Sem asserção própria: o contador de recuos do ep. 6 mostra o efeito de reenvio, não uma inversão isolada |
| 7 / 15 e parte da 16 | DLQ do Connect e do Streams | O roteiro só cita a existência; ficou fora por prioridade |
| 8 / 14, 15 | KIP-939 | Não dá para demonstrar o que o Kafka 4.4 ainda não oferece |
