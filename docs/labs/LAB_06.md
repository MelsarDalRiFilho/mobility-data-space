# LAB 06 — AWS Glue Data Catalog e Crawlers

## Objetivo e contrato

Catalogar os objetos Bronze do LAB 05 e comparar a inferência do crawler com um schema declarado. Cada execução usa um identificador próprio para os dois bancos e para o crawler. O banco de descoberta recebe apenas telemetria. O banco por contrato recebe quatro tabelas externas, referenciando S3 sem mover os arquivos.

```mermaid
flowchart LR
    M[Manifesto Bronze] --> P[Partições declaradas]
    S[S3 Bronze] --> C[Crawler sob demanda]
    C --> I[Banco de descoberta]
    P --> T[Banco por contrato]
    I --> D[Comparação de metadados]
    T --> D
```

| Tabela declarada | Formato | Partições na ordem do catálogo |
| --- | --- | --- |
| `telemetry` | NDJSON/GZIP, `payload` como struct | `arrival_date`, `hour` |
| `operators`, `vehicles`, `routes` | CSV UTF-8 com cabeçalho | `ingestion_date`, `batch_id` |

As partições são strings para preservar os segmentos das chaves, inclusive horas com zero à esquerda. O envelope declara `ingestion_time` como `bigint` em milissegundos e `payload.event_time` como string UTC. As colunas seguem o contrato v1. O ZIP GTFS contém seis arquivos e continua disponível como fonte bruta. O classificador do Glue aceita ZIP com um único arquivo. [Contratos](../DATA_CONTRACTS.md) · [Classificadores do Glue](https://docs.aws.amazon.com/glue/latest/dg/add-classifier.html)

## Critérios de aceitação

- O plano local usa o inventário da conta e o manifesto do LAB 05 para definir localizações e partições. A política do crawler permite leitura na telemetria, escrita no banco de descoberta e logs do crawler.
- Uma execução sob demanda termina com sucesso. A tabela inferida tem localização, colunas e partições verificadas. O relato inclui campos ausentes, adicionais ou com tipos diferentes, inclusive dentro de `payload`.
- O banco por contrato contém exatamente as quatro tabelas e as partições do manifesto. Os metadados representam a versão do contrato, o domínio do dataset e a origem. A validação usa o Glue Data Catalog. Consultas Athena entram no LAB 07.
- Guardar o plano, o histórico da execução, o consumo reportado e a comparação em evidência privada. A execução usa os objetos Bronze existentes.

## Execução

Na raiz do repositório, use AWS CLI v2, GNU Make e Python 3.10+. `LAB04_PLAN` aponta para o inventário privado que identifica a conta e o bucket. `LAB05_MANIFEST` aponta para o manifesto com publicação validada no LAB 05. Escolha um identificador de 6 a 20 letras minúsculas ou dígitos.

```bash
set -euo pipefail
make lab06-setup
make lab06-test
: "${LAB04_PLAN:?Informe o plan.json privado do LAB 04}"
: "${LAB05_MANIFEST:?Informe o manifest.json privado do LAB 05}"
lab06_run=bronze06demo
lab06_state=".certificates/lab06/$lab06_run"
lab06_args=(--inventory "$LAB04_PLAN" --manifest "$LAB05_MANIFEST"
            --state "$lab06_state" --run-id "$lab06_run")

.venv/bin/python -m infra.glue.lab06 "${lab06_args[@]}" plan
.venv/bin/python -m infra.glue.lab06 "${lab06_args[@]}" provision --execute
.venv/bin/python -m infra.glue.lab06 "${lab06_args[@]}" start --execute
.venv/bin/python -m infra.glue.lab06 "${lab06_args[@]}" verify
```

`plan` é local e grava as configurações em diretório novo. Os comandos AWS conferem a conta completa e a sessão temporária via STS com perfil `mobility-lab` e região `us-east-2`. Antes do provisionamento, a CLI confere titularidade, controles do bucket e SHA-256 do manifesto publicado. Na AWS, `create-database` cria os bancos, `create-table` grava o schema explícito e `batch-create-partition` recebe os valores e descritores S3 do manifesto. `create-crawler` define o alvo e a política `LOG` para alterações ou remoções. O alvo do crawler é `bronze/telemetry/` e o agrupamento combina schemas compatíveis nesse caminho. A configuração desabilita a criação de índices e limita a descoberta a uma tabela. [Agrupamento de schemas](https://docs.aws.amazon.com/glue/latest/dg/crawler-grouping-policy.html) · [Índices de partição](https://docs.aws.amazon.com/glue/latest/dg/crawler-configure-partition-indexes.html) · [Limiar de tabelas](https://docs.aws.amazon.com/glue/latest/dg/crawler-maximum-number-of-tables.html)

O operador precisa ler os controles S3 e o manifesto, criar e consultar bancos, tabelas e partições, criar e consultar a função IAM, configurar a política inline e provisionar e acompanhar o crawler. Limite `iam:PassRole` à função gerada e ao serviço `glue.amazonaws.com`. A função de serviço tem leitura na telemetria, acesso de catálogo restrito ao banco de descoberta e permissões para os logs do crawler. A confiança compara a conta e o ARN de origem quando o contexto é fornecido pelo serviço. [Permissões do crawler](https://docs.aws.amazon.com/glue/latest/dg/crawler-prereqs.html) · [ARNs no catálogo](https://docs.aws.amazon.com/glue/latest/dg/glue-specifying-resource-arns.html) · [Chaves de condição IAM](https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_condition-keys.html)

`start` registra a intenção antes da chamada e impede uma segunda execução para o mesmo plano. `verify` acompanha `list-crawls`, registra o histórico e usa `get-tables` e `get-partitions` para comparar o catálogo. Se a resposta de início for inconclusiva, consulte o histórico com o mesmo identificador. Se a verificação atingir o limite de espera, execute `verify` novamente. [Histórico do crawler](https://docs.aws.amazon.com/cli/latest/reference/glue/list-crawls.html)

## Evolução, diagnóstico e limpeza

Um campo opcional novo pode faltar na amostra inferida. Uma mudança de tipo pode afetar consultas existentes mesmo se a leitura de uma amostra funcionar. Atualize a definição explícita e sua versão após verificar o contrato e a compatibilidade dos consumidores. Use `comparison.json` para localizar divergências por campo, inclusive dentro de `payload`.

Em falha de IAM, confira o ARN da função, `iam:PassRole`, as permissões no banco alvo e as mensagens da execução. Caso a conta delegue o catálogo ao Lake Formation, revise as permissões aplicáveis antes de executar outra coleta. Se o schema ou a contagem de tabelas divergir, examine o histórico, os logs em `/aws-glue/crawlers` e os caminhos de destino antes de ajustar a configuração. O provisionamento repete de forma limitada o erro explícito de propagação do papel IAM, confere recursos já existentes com o mesmo nome e o plano privado preserva a identidade da execução. [Integração com Lake Formation](https://docs.aws.amazon.com/glue/latest/dg/crawler-lf-integ.html)

O cenário estima US$ 0,15 para uma execução com 2 DPUs e o mínimo de 10 minutos. Consulte o [guia de custo e segurança](../AWS_COST_SECURITY.md#estimativa-lab-06) e registre o DPU-hora informado pelo Glue após a execução.

Guarde o banco por contrato para o LAB 07. Quando houver autorização de limpeza, confirme que o crawler está ocioso e remova os recursos de catálogo e IAM pelo inventário do LAB 06. Preserve os objetos Bronze, o bucket, as configurações dos laboratórios anteriores e logs compartilhados.

## Perguntas de revisão

1. Por que o crawler pode inferir `int` onde o contrato declara `bigint`?
2. Por que manter as chaves de partição como strings no catálogo?
3. Em que situações a evolução de schema exige uma nova versão do contrato?
