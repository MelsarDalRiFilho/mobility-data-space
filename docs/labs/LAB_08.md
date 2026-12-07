# LAB 08 — AWS Glue ETL e camada Silver

## Objetivo e contrato

Transformar a telemetria Bronze de um manifesto do LAB 05 em Parquet Silver. Usar DataFrames para joins, janelas e escrita e demonstrar a ida e volta entre DataFrame e DynamicFrame no Glue. Fixar Glue 5.0, Spark 3.5.4, Python 3.11 e Java 17 na AWS.

```mermaid
flowchart LR
    M[Manifesto e objetos Bronze] --> V[Verificação SHA-256 e contrato]
    V --> S[PySpark · joins e janela]
    S --> P[Silver · Parquet Snappy por data UTC]
    S --> Q[Quarentena · JSON]
    S --> R[Relatório de reconciliação]
    R --> C[Glue Data Catalog]
```

A unidade de processamento é um manifesto imutável e um `run_id` exclusivo por tentativa. O job valida o envelope e o schema de telemetria v1 antes da normalização, preserva o tempo do evento e tipa os timestamps em UTC. Faz joins com os cadastros do mesmo lote por operador, veículo e rota. Um cadastro inválido ou com chaves duplicadas interrompe o lote para evitar multiplicação de linhas. Atraso entre evento e ingestão é uma medida. O lote aceita eventos atrasados independentemente da data de chegada.

O DataFrame do Spark atribui um tipo a cada coluna. Um DynamicFrame do Glue pode representar um campo com tipos diferentes entre registros e resolver a ambiguidade com `resolveChoice`. Neste laboratório a validação já produz colunas tipadas. O job converte o DataFrame normalizado por `DynamicFrame.fromDF`, recupera o DataFrame com `toDF` e compara o Parquet relido com o resultado original. [DynamicFrame no AWS Glue](https://docs.aws.amazon.com/glue/latest/dg/aws-glue-api-crawler-pyspark-extensions-dynamic-frame.html)

A deduplicação agrupa entregas válidas por `event_id` antes do enriquecimento. Para payloads iguais, vence o menor `ingestion_time`, depois a chave do objeto e o número de linha. Quando o conteúdo diverge, todas as entregas válidas desse ID vão para a quarentena. O registro vencedor passa pelas verificações cadastrais. O saldo deve satisfazer `input = silver + duplicates + quarantine`. O catálogo só é publicado após a verificação dos arquivos e desse saldo.

## Critérios de aceitação

- O lote dos LABs 04 e 05 deve resultar em 7 entradas, 6 registros Silver, 1 duplicata e 0 registros em quarentena. A partição Silver deve ser `event_date=2026-12-06`, correspondente à data UTC do evento.
- Uma amostra sintética deve exercitar JSON inválido, envelope divergente, tipo inválido, ID em conflito, cadastro ausente e excesso de capacidade. Releia o Parquet e a quarentena, verifique os valores resultantes e reconcilie todas as entradas.
- O job roda sob demanda, com dois workers G.1X e timeout de cinco minutos, sem retry automático. O relatório registra a saída Silver, a quarentena, o número de duplicatas, as datas das partições e a reconciliação. O catálogo declara schema e partições explicitamente. A execução registra duração e inventário em evidência privada.
- O job e o catálogo têm nomes exclusivos e as saídas ficam em prefixos do LAB 08. Para limpeza autorizada, use o inventário da execução para identificar job, função, banco e tabelas, artefatos, logs e arquivos de saída. Preserve os manifestos e dados Bronze.

[Runtime Glue](https://docs.aws.amazon.com/glue/latest/dg/release-notes.html) · [Configuração de jobs](https://docs.aws.amazon.com/glue/latest/dg/add-job.html)

## Execução

Na raiz do repositório, use Python 3.10+, Java 11 ou 17 para PySpark local, GNU Make e AWS CLI v2. Os testes pytest ficam em `tests/test_lab08.py`. O job e as transformações ficam em `pipelines/silver/`. O plano, a publicação de artefatos e a verificação ficam em `infra/glue/`. Os testes Spark usam sockets de loopback para conectar Python e JVM.

```bash
set -euo pipefail
umask 077
make lab08-setup
make lab08-test
: "${LAB04_PLAN:?Informe o plan.json privado do LAB 04}"
: "${LAB05_MANIFEST:?Informe o manifest.json privado do LAB 05}"
lab08_run=silver08demo
lab08_state=".certificates/lab08/$lab08_run"
lab08_wheels=".certificates/lab08/glue-wheels"
.venv/bin/python -m pip download --only-binary=:all: --platform manylinux2014_x86_64 \
  --python-version 311 --dest "$lab08_wheels" -r pipelines/silver/requirements-glue.txt
export PYTHONPATH=simulator/src
lab08_args=(--inventory "$LAB04_PLAN" --manifest "$LAB05_MANIFEST" --run-id "$lab08_run"
            --state "$lab08_state" --wheels "$lab08_wheels")
.venv/bin/python -m infra.glue.lab08 "${lab08_args[@]}" plan
.venv/bin/python -m infra.glue.lab08 "${lab08_args[@]}" provision --execute
.venv/bin/python -m infra.glue.lab08 "${lab08_args[@]}" start --execute
.venv/bin/python -m infra.glue.lab08 "${lab08_args[@]}" verify --execute
```

O job baixa os bytes limitados pelo manifesto com boto3 e roda as transformações com Spark. O operador executa as alterações via AWS CLI, com `iam:PassRole` limitado à função do job, permissões de provisionamento de IAM e Glue e acesso aos prefixos de script e saída no bucket. A função do job lê os objetos do manifesto e os artefatos e escreve nos prefixos da execução. Para o EMRFS confirmar diretórios no commit, a política cobre também a listagem sem prefixo no bucket do laboratório, as sondagens dos prefixos ancestrais do Silver e a leitura das respectivas chaves de diretório. O plano guarda cópias locais dos artefatos e verifica seus hashes em cada etapa. As dependências são instaladas dos wheels empacotados no S3. [Dependências do Glue](https://docs.aws.amazon.com/glue/latest/dg/aws-glue-programming-python-libraries.html)

Em caso de resposta inconclusiva ao iniciar, execute `verify` para consultar a única execução esperada. Se a execução falhar, preserve o inventário e examine `job-run.json` e os grupos CloudWatch do run. Use outro `run_id` para uma nova tentativa após diagnóstico. O limite da bancada é de cinco minutos por job. Em caso de erro EMRFS no commit, inspecione os marcadores de diretório com sufixo `_$folder$` e inventarie o Parquet parcial. Registre a execução e os acessos S3, logs e catálogo. [Estimativa](../AWS_COST_SECURITY.md#estimativa-lab-08)

O Glue registrou `SystemExit: 0` como falha em uma execução que já havia gravado o Parquet e o relatório. O ponto de entrada atual retorna normalmente em caso de sucesso. A publicação do catálogo exige que o job esteja em `SUCCEEDED` e que os arquivos reconciliados sejam verificados.

## Perguntas de revisão

1. Qual é a diferença entre ingestão, timestamp do evento e data de partição?
2. Por que uma janela ordenada dá um vencedor estável para retransmissões?
3. Como o relatório de reconciliação permite detectar perda de registros e multiplicação em joins?
4. Quando faz sentido adaptar a quantidade de arquivos por partição?
