# LAB 05 — Data Lake Bronze

## Objetivo e contrato

Concentrar no bucket do LAB 01 a telemetria bruta entregue pelo Firehose, os cadastros CSV de operadores, veículos e rotas e um feed sintético GTFS Schedule em ZIP. Preservar os bytes e demonstrar uma releitura verificável para o LAB 06 e para pipelines futuros.

```mermaid
flowchart LR
    FH[Firehose LAB 04] -->|NDJSON GZIP| S3[S3 Bronze]
    ARQ[Cadastros CSV e GTFS ZIP] -->|Gravação condicional| S3
    S3 -->|Chaves e SHA-256| M[Manifesto versionado]
    M --> V[Releitura e verificação]
```

A telemetria usa `bronze/telemetry/arrival_date=YYYY-MM-DD/hour=HH/` em UTC. O produtor fornece `payload.event_time`, o IoT Rules Engine fornece `ingestion_time` em milissegundos Unix e o Firehose usa a chegada do registro mais antigo para montar o prefixo. Os arquivos em lote usam a data UTC de preparação da ingestão e um identificador de lote. A hora real de gravação pode ser consultada no S3. Datas de serviço GTFS seguem o fuso definido em `agency.txt`.

| Dataset | Chave de objeto |
| --- | --- |
| Cadastros | `bronze/registry/<dataset>/ingestion_date=YYYY-MM-DD/batch_id=<id>/<dataset>.csv` |
| GTFS Schedule | `bronze/gtfs/feed_id=mobility-demo/ingestion_date=YYYY-MM-DD/batch_id=<id>/feed.zip` |
| Manifesto | `reference/bronze-manifests/<id>.json` |
| Artefatos descartáveis | `lab-tests/05/` |

O manifesto v1 identifica bucket, lote, data de ingestão e entradas com dataset, origem, chave, tamanho e SHA-256. As chaves da telemetria vêm da reconciliação do LAB 04. O manifesto fica disponível após a verificação de todos os objetos. A releitura usa as chaves do manifesto e compara tamanho e hash antes de interpretar os dados. O feed contém agências, paradas, rotas, viagens, horários e datas de serviço. Os checks locais cobrem o exemplo e suas referências, com a especificação GTFS como referência. [GTFS Schedule](https://gtfs.org/documentation/schedule/reference/)

## Critérios de aceitação

- Upload de três CSVs e um ZIP íntegros, seguido por um manifesto reconciliado. Uma repetição só aceita objetos existentes com os mesmos bytes e proteção SSE-S3.
- Releitura da telemetria do LAB 04 com todas as amostras e duplicatas e preservação dos timestamps. Arquivos corrompidos, chaves fora do contrato e colisões com conteúdo diferente interrompem a execução.
- S3 Standard para dados de bancada. Registrar uma regra de expiração de 30 dias em estado desativado, limitada ao prefixo descartável. Guardar configuração anterior e comprovar a configuração resultante. O bucket e os dados Bronze históricos continuam disponíveis para reprocessamento.

## Execução

Use AWS CLI v2, Python 3.10+ e GNU Make na raiz do repositório. `LAB04_PLAN` aponta para o inventário privado da execução do LAB 04. `LAB04_EVIDENCE` aponta para o diretório privado que contém `reconciliation.json` e os objetos GZIP daquele ensaio. Escolha um lote novo com 6 a 24 letras minúsculas ou dígitos.

```bash
set -euo pipefail
make lab05-setup
make lab05-test
: "${LAB04_PLAN:?Informe o plan.json privado do LAB 04}"
: "${LAB04_EVIDENCE:?Informe o diretório de verificação do LAB 04}"
lab05_batch=bronze05demo
lab05_state=".certificates/lab05/$lab05_batch"
lab05_args=(--lab04-plan "$LAB04_PLAN" --state "$lab05_state")

.venv/bin/python -m pipelines.bronze.lab05 "${lab05_args[@]}" prepare \
  --batch "$lab05_batch" --lab04-evidence "$LAB04_EVIDENCE"
.venv/bin/python -m pipelines.bronze.lab05 "${lab05_args[@]}" publish --execute
.venv/bin/python -m pipelines.bronze.lab05 "${lab05_args[@]}" replay
.venv/bin/python -m pipelines.bronze.lab05 "${lab05_args[@]}" lifecycle --execute
```

`prepare` funciona localmente e cria um diretório novo com os candidatos e o manifesto. Por padrão, usa `data/samples/lab05/`; use `prepare --inputs <diretório>` para fornecer `operators.csv`, `vehicles.csv`, `routes.csv` e `feed.zip` com a estrutura do exemplo. O validador do laboratório cobre a estrutura e os vínculos da amostra GTFS. Os arquivos originais seguem intactos ao S3.

`publish` e `lifecycle` exigem autorização e `--execute`. A CLI confere o perfil `mobility-lab`, a região `us-east-2`, a conta completa e o papel temporário via STS. Confere titularidade, Block Public Access, propriedade dos objetos e SSE-S3 por TLS. Restrinja os acessos S3 às operações de leitura dos controles do bucket, GET nos objetos de origem e GET/PUT nos objetos novos. Conceda `s3:PutLifecycleConfiguration` separadamente para o bucket. [Permissões do S3](https://docs.aws.amazon.com/service-authorization/latest/reference/list_amazons3.html) · [Segurança do S3](https://docs.aws.amazon.com/AmazonS3/latest/userguide/security-best-practices.html)

`publish` usa SHA-256 no PUT, `If-None-Match: *` para gravar somente chaves novas e GET condicionado ao ETag observado. Se um PUT retornar precondição falha, a releitura confirma os bytes e SSE-S3 antes de prosseguir. Após falha parcial ou de transporte, repita `publish` com o mesmo diretório e manifesto. A saída da releitura registra contagens por dataset. Em `replay`, a cópia privada do manifesto serve de referência para verificar a cópia publicada. [PutObject](https://docs.aws.amazon.com/cli/latest/reference/s3api/put-object.html) · [GetObject](https://docs.aws.amazon.com/cli/latest/reference/s3api/get-object.html)

## Lifecycle, custos e limpeza

O ensaio estima menos de US$ 0,01 com até 5 MiB em S3 Standard por 30 dias, 50 operações PUT/LIST e 50 GET/HEAD. Os valores de referência para Ohio e as premissas estão no [guia de custo e segurança](../AWS_COST_SECURITY.md#estimativa-lab-05).

O bucket compartilha uma configuração de lifecycle. A CLI registra o estado anterior, monta a configuração completa, relê para detectar mudanças e verifica o resultado. Execute em janela exclusiva de alterações do bucket, pois a API de lifecycle não oferece uma precondição para evitar concorrência entre a última leitura e o PUT. A regra desativada cobre somente `lab-tests/05/`. Os dados integrantes do manifesto ficam fora desse prefixo. Medição contínua pode usar logs de acesso, eventos de dados do CloudTrail e métricas CloudWatch, com custos próprios se forem habilitados. [Configuração de lifecycle](https://docs.aws.amazon.com/cli/latest/reference/s3api/put-bucket-lifecycle-configuration.html) · [Monitoramento S3](https://docs.aws.amazon.com/AmazonS3/latest/userguide/monitoring-overview.html)

O diretório privado de evidências guarda o manifesto e os snapshots de lifecycle. Se a resposta do PUT de lifecycle for ambígua, consulte a configuração antes de repetir. Para limpeza autorizada, confira as chaves do lote e a configuração atual, retire a regra do LAB 05 preservando as demais e trate cada objeto do lote após confirmar que os próximos laboratórios já dispensam os dados. As chaves de telemetria seguem sob o LAB 04. O roteiro não automatiza exclusões.

## Perguntas de revisão

1. Por que um evento atrasado pode estar em uma partição de chegada de outro dia?
2. O que o SHA-256 do manifesto comprova em uma operação de replay?
3. Que risco existe ao atualizar o lifecycle de um bucket compartilhado?
