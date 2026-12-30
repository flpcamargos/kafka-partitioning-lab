# Tasks: experimentos da série Kafka

Spec: [spec.md](spec.md). Cada grupo é uma branch, em cima da anterior.

- [x] T1. Cluster de 3 brokers e 3 controllers e módulo `series-lab` (CA1, CA2; R2, R3), em `experiments/serie-kafka-base`.
- [x] T2. Ep. 1 a 4 e KEDA (CA2; R3 a R6), em `experiments/ep01-ep04-fundamentos-e-escala`.
- [x] T3. Ep. 5 e 6 (CA2; R3 a R6), em `experiments/ep05-ep06-ordem-e-garantias`.
- [x] T4. Ep. 7 a 9 (CA2; R3 a R6), em `experiments/ep07-ep09-erros-outbox-lag`.
- [x] T5. Repetição do benchmark e dos drenos da POC em pastas novas (CA2; R1, R6).
- [x] T6. `./gradlew check` completo sem falhas (CA1): 115 testes.
- [x] T7. Matriz, relatórios e relatório final (CA2 a CA4; R7).
- [x] T8. Push das branches, autorizado.
- [x] T9. Merge na `main`, autorizado: [PR 1](https://github.com/flpcamargos/kafka-partitioning-lab/pull/1), commit `15be8ec`, em 28 dez. 2026.

## Ajustes da revisão do PR 1 (28 dez. 2026)

- [x] T10. Testes que passavam sem provar, ou que falhavam pelo relógio: ep. 4, 5, 6, 7 e 9 (CA1; R4).
- [x] T11. Medições de tempo com uma rodada só passam a ter três; a demo do KEDA, duas (CA2; R6).
- [x] T12. Scripts: evidência protegida de execução com falha, receita literal do ep. 6, imagens do KEDA, portas só em `127.0.0.1` (CA2, CA5; R4).
- [x] T13. Todas as demos executadas de novo num cluster limpo (CA2).
- [x] T14. Relatórios, matriz e relatório final alinhados às evidências novas (CA3, CA4).
- [x] T15. `README.md`, `README.en.md` e `CODING_STANDARDS.md` com o módulo novo (CA6).
- [x] T16. `./gradlew check` completo sem falhas depois dos ajustes (CA1).

## Ajustes da segunda revisão do PR 1 (28 dez. 2026)

- [x] T17. Ep. 1: o consumidor lento lê durante o envio, e o produtor é comparado com ele mesmo sozinho (CA2; R4).
- [x] T18. Scripts: leitura vazia não passa na demo do ep. 6, a espera do ep. 9 confere as duas métricas nos três brokers, a evidência dos testes é esvaziada a cada execução, e as demos não deixam volumes para trás (CA2, CA5; R4).
- [x] T19. Ep. 7: três rodadas do `DefaultErrorHandler` sem argumento (CA2; R6).
- [x] T20. Ep. 5, fala 18: versões em que o bug foi corrigido, conferidas no JIRA (CA4).
- [x] T21. `./gradlew check` completo sem falhas depois dos ajustes (CA1).

## Ajuste da revisão dos roteiros (30 dez. 2026)

- [x] T22. Ep. 6: um terceiro perfil, `acks=all` sem idempotência, separa o efeito da idempotência do efeito do `acks` (CA2, CA3; R4, R6).
