# LAB 09 — Camada Gold e indicadores de negócio

O laboratório transforma a partição Silver verificada no LAB 08 em fatos de operação e dimensões. A unidade de publicação é uma execução isolada que referencia uma única execução Silver.

```mermaid
flowchart LR
    S[Silver Parquet verificado] --> G[Glue · Agregações Spark SQL]
    G --> F[Fatos de veículo e rota]
    G --> D[Dimensões observadas]
    F --> C[Glue Data Catalog]
    D --> C
    C --> A[Athena · desempenho por rota]
```

## Modelo e critérios de aceitação

- `fleet_daily_kpi` tem uma linha por dia UTC, operador e veículo. `route_activity_daily` tem uma linha por dia UTC, operador, veículo e rota, incluindo o grupo de rota nula. `dim_operator`, `dim_vehicle` e `dim_route` são dimensões do cadastro representado no lote Silver. As chaves naturais são `operator_id`, `(operator_id, vehicle_id)` e `(operator_id, route_id)`, respectivamente. Variações de atributos dentro de uma chave interrompem a publicação.
- Contagem, velocidade média e ocupação medem amostras. A velocidade média é a soma das velocidades dividida pelo número de amostras. A ocupação média divide a soma das razões entre passageiros e capacidade pelo número de amostras com medição. A visão `v_route_performance` pondera pelos denominadores e apresenta as rotas identificadas.
- Distância e consumo somam deltas dos contadores entre amostras consecutivas do mesmo veículo, no mesmo dia UTC, com timestamps únicos e intervalo positivo de até 30 segundos. A amostra de bancada usa cadência de dez segundos. Um decréscimo em qualquer contador observado ou nas horas de operação invalida o intervalo. A série da bancada vem de uma única execução do simulador por veículo. Sem identificação confiável da época dos contadores em uma fonte futura, a ausência de queda por si só é insuficiente para confirmar continuidade.
- A atribuição à rota exige que rota e viagem sejam iguais e preenchidas nas duas pontas do intervalo. Medições ausentes deixam o total daquele indicador nulo quando não há intervalo elegível. A eficiência elétrica em kWh/km combina apenas energia e distância dos mesmos intervalos com distância positiva.
- Para o lote aprovado, confirme 6 amostras, 2 linhas de veículo/dia e 2 de rota/veículo/dia. Confirme 0,2000 km e 0,0840 L no ônibus diesel e 0,1322 km e 0,1785 kWh no elétrico. Teste amostras fora de ordem, empates de timestamp, lacunas, quedas, mudança de rota e ausência de medições.
- Disponibilidade e MTBF exigem intervalos de operação e falha. Quantidade de falhas exige eventos de falha. MTTR exige abertura e recuperação. Custo/km exige custos atribuíveis e saúde de bateria exige SoH medido. Estes indicadores ficam fora da publicação da bancada.

Os fatos são publicados em Parquet Snappy particionado por dia UTC do evento. As dimensões representam apenas chaves presentes na Silver. A visão e as consultas de reconciliação são definidas em SQL no Athena. Os produtos representam o período observado da amostra.

## Execução

Na raiz, use Python 3.10+, Java 11 ou 17, GNU Make e AWS CLI v2. O código de transformação fica em `pipelines/gold/`, o SQL em `sql/analytics/lab09/`, a operação AWS em `infra/glue/` e os testes pytest em `tests/test_lab09.py`.

```bash
set -euo pipefail
umask 077
make lab09-setup
make lab09-test
: "${LAB08_STATE:?Informe o diretório privado da execução validada do LAB 08}"
lab09_id=gold09demo
lab09_state=".certificates/lab09/$lab09_id"
lab09_args=(--silver-state "$LAB08_STATE" --state "$lab09_state" --run-id "$lab09_id")
export PYTHONPATH=simulator/src

.venv/bin/python -m infra.glue.lab09 "${lab09_args[@]}" plan
.venv/bin/python -m infra.glue.lab09 "${lab09_args[@]}" provision --execute
.venv/bin/python -m infra.glue.lab09 "${lab09_args[@]}" start --execute
.venv/bin/python -m infra.glue.lab09 "${lab09_args[@]}" verify --execute
```

O plano usa o catálogo, inventário, relatório e estado de execução do LAB 08. Os comandos conferem a conta e a região, as proteções do bucket e o ETag, tamanho e SSE-S3 de cada arquivo de entrada. O Glue lê os caminhos Parquet exatos e compara as contagens e os IDs de execução da Silver. O job tem dois workers G.1X, timeout de cinco minutos e zero retries automáticos. A função do Glue lê os arquivos Silver aprovados e grava nos prefixos Gold e temporários do run. O EMRFS também consulta metadados dos diretórios no bucket. O operador precisa das permissões para provisionar e passar a função dedicada, operar o Glue Data Catalog e o workgroup e consultar os resultados. [Runtime do Glue](https://docs.aws.amazon.com/glue/latest/dg/release-notes.html) · [Configuração do workgroup](https://docs.aws.amazon.com/athena/latest/APIReference/API_WorkGroupConfiguration.html)

Após `SUCCEEDED`, a verificação confere os arquivos Parquet, registra as cinco tabelas e suas partições e executa quatro instruções no Athena com tokens determinísticos. O workgroup impõe destino S3 com SSE-S3 e limite de 10 MiB por consulta. O relatório registra bytes lidos e duração. A visão usa chaves de operador e rota para obter os nomes e agrega os numeradores e denominadores dos veículos. [CREATE VIEW no Athena](https://docs.aws.amazon.com/athena/latest/ug/create-view.html)

## Diagnóstico, custos e limpeza

Se o pedido de início ficar inconclusivo, use `verify` para consultar a execução existente. Para uma falha, confira `job-run.json` e os logs do grupo da execução. Para uma divergência no Athena, consulte as evidências de cada instrução. Repetir `verify` com o mesmo plano recupera os IDs das consultas. Um novo job precisa de um `run_id` distinto para manter a saída anterior disponível ao diagnóstico.

O cenário usa Glue 5.0 Standard em Ohio, com até US$ 0,0733 de computação por tentativa que consuma cinco minutos. A estimativa de até 12 consultas Athena pequenas fica abaixo de US$ 0,01. S3, catálogo e CloudWatch acrescentam cobrança conforme o consumo e as franquias. Use o inventário privado para uma limpeza autorizada de job, função, banco, tabelas, visão, workgroup e respectivos objetos. Preserve os recursos e objetos Silver. [Estimativa do LAB 09](../AWS_COST_SECURITY.md#estimativa-lab-09)

## Perguntas de revisão

1. Por que uma média por veículo precisa do denominador ao agregar vários veículos?
2. Como uma queda de contador, um timestamp repetido e uma mudança de viagem afetam a atribuição da distância?
3. Quais medições adicionais permitiriam publicar disponibilidade, MTTR e saúde de bateria?
