# LAB 07 — Amazon Athena

## Objetivo e contrato

Consultar a camada Bronze registrada no Glue, conferir os resultados com o manifesto e comparar a leitura de JSON/GZIP e Parquet na mesma amostra. O laboratório cria um workgroup Athena SQL engine v3 e um banco Glue de exercício. O workgroup impõe SSE-S3, titularidade esperada para o destino de resultados e limite de 10 MiB por consulta. Resultados e dados CTAS ficam no prefixo `athena-results/lab07/<run_id>/` do bucket existente.

```mermaid
flowchart LR
    G[Glue Bronze] --> A[Athena Lab 07]
    B[S3 Bronze] --> A
    A --> R[Resultados SSE-S3]
    A --> P[CTAS Parquet]
    P --> A
```

A tabela de exercício `telemetry_json` referencia os mesmos objetos NDJSON/GZIP da telemetria Bronze. As chaves `arrival_date` e `hour` são strings e as partições são registradas nas localizações verificadas no LAB 06. A tabela `telemetry_parquet` guarda as colunas `event_id` e `speed_kmh` selecionadas no CTAS. A comparação usa a mesma projeção nas duas consultas de agregação. O relatório analítico usa o catálogo por contrato, relaciona operadores, veículos e rotas no lote do manifesto e conserva o primeiro recebimento de cada `event_id` com uma função de janela.

## Critérios de aceitação

- O workgroup está habilitado, com configuração imposta, limite de 10 MiB e destino de resultados sob o prefixo exclusivo. A tabela externa de exercício e suas partições apontam para as origens Bronze do manifesto.
- As consultas confirmam 7 entregas, 6 eventos únicos e 1 duplicata para a amostra do LAB 04. Os grupos do relatório analítico e os resultados das agregações seguem os dados de origem. O plano de consulta usa as chaves de partição e uma data ausente retorna zero linhas de origem.
- O CTAS grava uma tabela Parquet com os mesmos registros e os mesmos resultados de agregação da projeção JSON. Guarde os bytes lidos e o tempo de execução de cada consulta. A amostra tem uma única partição, o que limita a comparação de desempenho.
- Registre resultados, metadados e consumo em evidência privada. O workgroup aplica o destino de resultados também para a geração da tabela CTAS, que omite `external_location`. [Configuração do workgroup](https://docs.aws.amazon.com/athena/latest/APIReference/API_WorkGroupConfiguration.html) · [CTAS](https://docs.aws.amazon.com/athena/latest/ug/create-table-as.html)

## Execução

Na raiz do repositório, use AWS CLI v2, Python 3.10+ e GNU Make. Informe os inventários privados e as evidências dos laboratórios anteriores. Escolha um identificador de 6 a 20 letras minúsculas ou dígitos.

```bash
set -euo pipefail
make lab07-setup
make lab07-test
: "${LAB04_PLAN:?Informe o plan.json privado do LAB 04}"
: "${LAB04_EVIDENCE:?Informe o diretório de verificação do LAB 04}"
: "${LAB05_MANIFEST:?Informe o manifest.json privado do LAB 05}"
: "${LAB06_PLAN:?Informe o plan.json privado aprovado do LAB 06}"
lab07_run=athena07demo
lab07_args=(--inventory "$LAB04_PLAN" --manifest "$LAB05_MANIFEST" --catalog "$LAB06_PLAN"
            --telemetry-evidence "$LAB04_EVIDENCE"
            --state ".certificates/lab07/$lab07_run" --run-id "$lab07_run")

.venv/bin/python -m infra.athena.lab07 "${lab07_args[@]}" plan
.venv/bin/python -m infra.athena.lab07 "${lab07_args[@]}" provision --execute
.venv/bin/python -m infra.athena.lab07 "${lab07_args[@]}" run --execute
```

`plan` valida os hashes e calcula os resultados esperados a partir da telemetria e dos cadastros. Os comandos AWS conferem a conta via STS com perfil `mobility-lab` em `us-east-2`, os controles do bucket, o manifesto publicado e os metadados do Glue. O operador precisa criar e consultar o workgroup e o banco do laboratório, executar e consultar as operações Athena, ler os objetos Bronze e escrever e ler apenas no prefixo de resultados. As consultas DDL também precisam escrever os metadados de tabela e partição no banco do LAB 07. [Permissões no Athena](https://docs.aws.amazon.com/athena/latest/ug/security-iam-authentication-access-control.html) · [Permissões no Data Catalog](https://docs.aws.amazon.com/athena/latest/ug/fine-grained-access-to-glue-resources.html)

`run` usa `StartQueryExecution`, acompanha `GetQueryExecution` e lê os resultados com `GetQueryResults`. Cada consulta tem um token determinístico. Se um pedido ou a espera ficar inconclusivo, repita `run` com o mesmo plano para recuperar os mesmos IDs. A comparação usa execuções sem reutilização de resultados. A CLI reconcilia o catálogo gerado e os arquivos Parquet no S3 e guarda a evidência em `.certificates/lab07/`. [Execução idempotente](https://docs.aws.amazon.com/athena/latest/APIReference/API_StartQueryExecution.html) · [Estatísticas](https://docs.aws.amazon.com/athena/latest/APIReference/API_QueryExecutionStatistics.html)

## Custos, diagnóstico e limpeza

O cenário prevê menos de US$ 0,01 para até 12 consultas pequenas e poucos arquivos de resultado. A execução padrão tem oito instruções. O mínimo de cobrança por consulta que lê dados e o limite configurado no workgroup são valores distintos. Compare os bytes e tempos apresentados pelo Athena e registre o custo efetivo quando a cobrança estiver disponível. [Estimativa LAB 07](../AWS_COST_SECURITY.md#estimativa-lab-07)

O `EXPLAIN` mostra as chaves de partição. A consulta com uma data ausente verifica a exclusão de dados ao observar zero linhas de origem e zero bytes lidos. A comparação JSON/GZIP e Parquet usa poucas linhas, portanto os metadados do arquivo e o custo de iniciar a consulta podem dominar a medição. [EXPLAIN no Athena](https://docs.aws.amazon.com/athena/latest/ug/athena-explain-statement.html)

Em caso de cancelamento, falha de consulta ou divergência de metadados, consulte a evidência de execução, a razão de mudança de estado e o manifesto CTAS indicado em `DataManifestLocation`, quando disponível. O workgroup fixa o local de resultados e o Athena rejeita um CTAS com `external_location` nesse modo. A checagem de titularidade do resultado não cobre por si só a escrita de CTAS. O planejamento e a verificação também conferem a localização do bucket e dos objetos CTAS. [Local de resultados](https://docs.aws.amazon.com/athena/latest/ug/query-results-specify-location-workgroup.html) · [Limitações do CTAS](https://docs.aws.amazon.com/athena/latest/ug/ctas-considerations-limitations.html)

Para a limpeza autorizada, identifique as tabelas e o banco do LAB 07 no inventário, confira as chaves do prefixo exclusivo e trate eventuais resíduos de CTAS com base no manifesto da consulta. Preserve o catálogo Bronze, os objetos de origem e as configurações do bucket. A remoção das tabelas externas é uma alteração no catálogo. A remoção dos arquivos requer uma operação separada.

## Perguntas de revisão

1. Como um filtro nas chaves de partição reduz os bytes lidos pelo Athena?
2. Por que os tempos de uma amostra pequena podem oscilar mesmo com o mesmo SQL?
3. Como o limite do workgroup interage com o mínimo faturável por consulta?
