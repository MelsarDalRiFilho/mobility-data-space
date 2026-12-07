# LAB 12 — Produção, observabilidade e Infrastructure as Code

## Especificação

Reexecutar o contrato incremental em Ohio com recursos e prefixos próprios. O ensaio reutiliza a amostra reconciliada e a falha antes da promoção do Lab 10. A publicação continua condicionada ao ETag do checkpoint.

```mermaid
flowchart LR
    E[EventBridge] --> S[Step Functions]
    S --> G[Glue · recomputação]
    S --> L[Lambda · publicar checkpoint]
    G --> B[S3 · partições e relatórios]
    L --> B
    L --> M[CloudWatch Logs · EMF]
    S --> A[CloudWatch · métricas e alarmes]
    M --> A
    T[Terraform · observabilidade] --> A
    T --> M
    C[GitHub Actions · validação e deploy manual] --> T
```

### Contrato de observabilidade v1

| Signal | Meaning |
| --- | --- |
| `AWS/States:ExecutionsFailed` | Failed workflow executions. Alarm on sum ≥ 1 in a 60-second period. |
| `AWS/States:ExecutionTime` | Workflow time in milliseconds. Alarm on maximum above 300,000 ms in a 60-second period. |
| `MobilityDataSpace/Lab12:PromotionTime` | Controller time spent validating and committing a successful checkpoint promotion, in milliseconds. |
| `MobilityDataSpace/Lab12:QuarantinedRecords` | Quarantined rows in the dates affected by one successful promotion. Alarm on maximum ≥ 1 in a 60-second period. |

The Step Functions dimension is `StateMachineArn`. The custom dimension is `RunId`. Structured logs carry `schema_version`, `request_id`, `attempt`, `operation` and `outcome`. Payloads, credentials and data rows stay outside the log event. Missing alarm data is treated as not breaching for the finite bench. Logs have seven days of retention.

### Critérios de aceitação

- Executar carga inicial, manifesto repetido, falha antes de promover e retomada. Reconciliar sete linhas Silver na data afetada e uma na data preservada. Confirmar duas computações Glue, o ETag preservado na falha e a publicação única na retomada.
- Correlacionar os logs de falha e retomada com o histórico do Step Functions, observar as duas métricas customizadas e confirmar no histórico do CloudWatch uma transição real para `ALARM` causada pela falha.
- Importar um workgroup existente do Lab 11 em estado privado com configuração equivalente. Exigir zero mudanças no plano após a importação e preservar a configuração do workgroup.
- Validar a configuração de observabilidade no Terraform. O CI executa testes e validação Terraform. O workflow manual usa uma identidade temporária do GitHub OIDC restrita ao repositório, à branch principal e aos recursos de observabilidade da bancada.
- Guardar evidências privadas de métricas, latência, uso, logs e plano. Produzir inventário de limpeza com limites de escopo e ordem de dependências para revisão humana.

## Execução e recuperação

Na raiz, use Ubuntu, Python 3.10+, Java 11 ou 17, AWS CLI v2, GNU Make e Terraform 1.13.5 com o provider AWS fixado nos arquivos de lock. Prepare a venv e rode os testes locais. A validação Terraform usa o backend desativado. O perfil `mobility-lab` deve estar autenticado com sessão temporária em `us-east-2`.

```bash
set -euo pipefail
umask 077
make lab12-setup
make lab12-test
terraform fmt -check -recursive infra/terraform
for stack in monitoring athena; do
  terraform -chdir="infra/terraform/$stack" init -backend=false -input=false -lockfile=readonly
  terraform -chdir="infra/terraform/$stack" validate
done
: "${LAB08_STATE:?Informe a execução privada validada do Lab 08}"
: "${LAB05_MANIFEST:?Informe o manifesto Bronze verificado}"
: "${LAB04_TELEMETRY:?Informe o objeto Bronze reconciliado}"
: "${LAB12_WHEELS:?Informe os wheels Glue do Lab 08}"
: "${LAB11_STATE:?Informe a execução privada validada do Lab 11}"
: "${LAB12_REPOSITORY:?Informe owner/name do repositório GitHub}"
export PYTHONPATH=simulator/src
lab12_state=.certificates/lab12/example12
.venv/bin/python -m infra.observability.lab12 --state "$lab12_state" plan \
  --run-id example12 --repository "$LAB12_REPOSITORY" --silver-state "$LAB08_STATE" \
  --bronze-manifest "$LAB05_MANIFEST" --telemetry "$LAB04_TELEMETRY" \
  --wheels "$LAB12_WHEELS" --lab11-state "$LAB11_STATE" \
  --oidc-subject-prefix "${LAB12_OIDC_PREFIX:-}"
.venv/bin/python -m infra.observability.lab12 --state "$lab12_state" provision --execute
.venv/bin/python -m infra.observability.lab12 --state "$lab12_state" verify --execute
.venv/bin/python -m infra.observability.lab12 --state "$lab12_state" cleanup-plan
```

`provision` valida STS e os controles do bucket, aplica o plano revisado de observabilidade e usa a AWS CLI para provisionar o fluxo. A importação usa `terraform import` e verifica `terraform plan` com estado local privado. O estado de observabilidade fica no prefixo da bancada, com SSE-S3, lockfile no S3 e cópia privada após cada aplicação. Mantenha as cópias sob os mesmos controles da evidência operacional. [Backend S3](https://developer.hashicorp.com/terraform/language/backend/s3) · [Importar workgroup](https://registry.terraform.io/providers/hashicorp/aws/6.5.0/docs/resources/athena_workgroup#import)

Após uma interrupção, retome `provision` ou `verify` com o mesmo diretório. Consulte os recibos EventBridge, o histórico Step Functions, o relatório do job Glue e os marcadores do checkpoint. A confirmação CloudWatch usa `describe-alarm-history`, `get-metric-statistics` e `filter-log-events`. O volume lido pelo Athena no Lab 11 mede a bancada analítica. Neste ensaio, compare duração fim a fim, duração da promoção e DPU-segundos para a amostra incremental. Os números descrevem a bancada sintética.

Exemplo de diagnóstico no Logs Insights para o grupo do controlador.

```text
fields @timestamp, request_id, attempt, operation, outcome, PromotionTime, QuarantinedRecords
| filter event = "incremental_control"
| sort @timestamp asc
```

## GitHub Actions

O CI executa pytest e valida ambos os módulos Terraform. O workflow manual de `main` usa OIDC para obter uma sessão temporária e aplicar o plano de observabilidade verificado. Configure no repositório as variáveis `LAB12_ACCOUNT`, `LAB12_BUCKET`, `LAB12_RUN_ID` e `LAB12_ROLE_ARN` com os valores privados do inventário. A revisão AWS do papel cobre a confiança no repositório e na branch, ações sobre os alarmes e grupos desta execução e acesso ao objeto do estado e seu lock. [GitHub OIDC na AWS](https://docs.github.com/en/actions/how-tos/secure-your-work/security-harden-deployments/oidc-in-aws)

Para um repositório que usa o subject imutável padrão, consulte `gh api "repos/$LAB12_REPOSITORY/actions/oidc/customization/sub"` e passe o valor de `sub_claim_prefix` em `LAB12_OIDC_PREFIX`. O IAM exige esse prefixo com os IDs do proprietário e do repositório, seguido de `:ref:refs/heads/main`. Para atualizar uma relação de confiança legada já provisionada nesta bancada, use `configure-deploy --oidc-subject-prefix "$LAB12_OIDC_PREFIX" --execute` no mesmo estado. [Subjects OIDC imutáveis](https://docs.github.com/en/actions/reference/security/oidc#immutable-subject-claims)

## Custos e limpeza

Use o inventário privado de `cleanup-plan` para revisar a ordem de dependências. A limpeza autorizada começa pelo disparo EventBridge e pelas execuções em andamento. Preserve a evidência antes de revisar os alarmes e logs, workflow, funções, job, fila, tópico, papéis e objetos no prefixo dedicado. O workgroup adotado, o provedor OIDC de conta e o bucket compartilhado ficam fora da limpeza. [Estimativa LAB 12](../AWS_COST_SECURITY.md#estimativa-lab-12)

## Perguntas de revisão

1. Por que a duração de uma execução Step Functions é diferente da duração da promoção?
2. Como o teste de recuperação distingue reprocessamento de uma nova tentativa de publicar?
3. O que um plano Terraform vazio após importar um recurso comprova?
