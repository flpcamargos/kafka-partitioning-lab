# Comparativo: 100-uniform

| | round-robin | by-type-status | kafka-default | kafka-default-small-batch |
|---|---|---|---|---|
| Partições usadas | 100/100 | 29/100 | 100/100 | 100/100 |
| Fator máx/média | 1,00 | 6,79 | 1,91 | 1,32 |
| Eventos por thread (mín–máx) | 600–600 | 0–4.073 | 148–1.146 | 470–793 |
| Maior fila numa partição | 3 | 2.929 | 480 | 75 |
| Latência P50 | 507 ms | 212,0 s | 28,5 s | 2,4 s |
| Latência P95 | 519 ms | 423,9 s | 85,0 s | 7,0 s |
| Latência P99 | 535 ms | 1.228,8 s | 132,1 s | 11,5 s |
| Latência máxima | 2,1 s | 1.444,8 s | 200,2 s | 28,9 s |
| Tempo para zerar o lag depois da produção | 2 s | 1.447 s | 129 s | 11 s |

Latência: do timestamp do registro no Kafka ao fim do processamento, em todas as mensagens desde o start do braço. Maior fila: o maior lag que uma única partição teve na rodada.

![Lag total por braço ao longo da rodada](comparativo.gif)
