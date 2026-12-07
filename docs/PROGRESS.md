# Progresso

**Registro de 6 de dezembro de 2026.** LAB 01 concluído. O ambiente local foi validado e o bucket protegido em `us-east-2` passou no teste de escrita, leitura e integridade.

| Laboratório | Estado |
| --- | --- |
| 01 · Ambiente e infraestrutura | Concluído. Provisionado e validado em `us-east-2` |
| 02 · Simulador de veículos | Planejado |
| 03 · AWS IoT Core | Planejado |
| 04 · Amazon Data Firehose | Planejado |
| 05 · Data Lake Bronze | Planejado |
| 06 · Glue Data Catalog e Crawlers | Planejado |
| 07 · Amazon Athena | Planejado |
| 08 · Glue ETL e Silver | Planejado |
| 09 · Gold e indicadores | Planejado |
| 10 · Incremental e orquestração | Planejado |
| 11 · Governança, Iceberg e Data Space | Planejado |
| 12 · Produção, observabilidade e IaC | Planejado |

Estados usados para acompanhar a execução são **planejado**, **implementado localmente**, **testado localmente**, **provisionado na AWS**, **validado na AWS** e **concluído**.

## Inspeção local

| Verificação | Evidência |
| --- | --- |
| Repositório | `git status --short --branch` mostrou `main` sem commits, com `AGENTS.md` e `.gitignore` existentes. O diretório local `_aux_dev/` já era ignorado. |
| Sistema e editor | `/etc/os-release` informou Ubuntu 22.04.5 LTS (Jammy). `code --version` informou VS Code 1.149.0. |
| Ferramentas | AWS CLI 2.43.3, Python 3.10.12, pip 22.0.2, Git 2.34.1, Bash 5.1.16, Make 4.3, jq 1.6, gh 2.4.0 e Java 11.0.33.1. Terraform e ShellCheck não foram encontrados no PATH. |
| Ambiente Python | `make lab01-setup` criou `.venv` no repositório. `make lab01-check` confirmou o interpretador isolado e que o `pip check` passou. |
| Configuração AWS | O perfil `mobility-lab` foi criado por login em `us-east-1`. A pedido do operador, `aws configure set region us-east-2 --profile mobility-lab` alterou a região local. `aws configure get region --profile mobility-lab` confirmou `us-east-2`. |
| Identidade | `aws sts get-caller-identity` via `us-east-2` confirmou a mesma conta, final `8952`, com sessão não root. |

## Validação da preparação

A comparação com a especificação confirmou os objetivos e critérios dos 12 laboratórios e os 23 prefixos S3. Foram verificados 18 links locais e a sintaxe dos três blocos Bash. Os diagramas Mermaid foram inspecionados como texto. O modelo local da AWS CLI confirmou os parâmetros de 10 operações S3 do plano e a ajuda local confirmou os parâmetros de `get-object`. O `.gitignore` foi verificado com exemplos de ambiente local, credenciais, certificados e venv.

## Divergências e decisões

- O plano sugere Ubuntu 24.04 LTS, e o ambiente inspecionado é 22.04.5. O LAB 01 propõe validar os dois ambientes conforme disponibilidade e manter os pré-requisitos explícitos. A versão de Python e Java exigida pelos laboratórios de Spark será verificada com o runtime Glue selecionado.
- O operador escolheu `us-east-2` como região do projeto. O perfil `mobility-lab` e o modelo de configuração agora apontam para Ohio.
- Bronze recebe registros com identidade observada no tópico e distingue o tempo de chegada do Firehose do tempo do evento. A preservação de bytes está pendente de decisão no LAB 04.
- Os caminhos por família Bronze precisam de roteamento explícito. A proposta começa com telemetria e amplia conforme os datasets entram no fluxo.
- O Makefile, o script AWS CLI do LAB 01 e os testes com respostas AWS simuladas foram adicionados após aprovação. O laboratório usa a biblioteca padrão do Python. Os schemas e as dependências dos demais laboratórios continuam planejados.

## Inventário e custos

| Recurso | Identificador ou configuração |
| --- | --- |
| Conta e perfil | Final `8952`, perfil `mobility-lab` |
| Bucket | `mobility-data-space-lab-us-east-2-426e8ed4` em `us-east-2` |
| ARN | `arn:aws:s3:::mobility-data-space-lab-us-east-2-426e8ed4` |
| Proteções verificadas | Quatro controles de Block Public Access ativos, criptografia padrão SSE-S3 (`AES256`) e ACLs desabilitadas (`BucketOwnerEnforced`) |
| Tags verificadas | `project=mobility-data-space`, `environment=lab`, `managed-by=aws-cli`, `lab=01` |
| Objeto sintético | `lab-tests/01/tmp.3QTELp6Zqd.txt` |
| SHA-256 de origem e retorno | `9b80c4b59615544baea34504b0e4440462a1ed0b70defdb7e99c69f7134611f9` |

O bucket e o objeto continuam disponíveis. A estimativa do teste em Ohio é inferior a US$ 0,01. A cobrança efetiva ainda não foi medida. [Premissas e tarifas](AWS_COST_SECURITY.md)

## Evidências da execução

- `make lab01-test` passou nos nove testes com AWS simulada, incluindo conta divergente, identidade root, bucket preexistente, erro 403, criação incerta, falha nas proteções e divergência de conteúdo.
- A tentativa anterior em `us-east-1` foi negada por `p-stx4mznp`. O inventário e `HeadBucket` confirmaram que o bucket `mobility-data-space-lab-us-east-1-df91392a` não foi criado. O perfil também não tinha permissão para ler a política.
- Em `us-east-2`, `bash infra/cli/lab01.sh plan` confirmou a conta esperada e a disponibilidade do nome proposto.
- Após autorização específica, `bash infra/cli/lab01.sh provision --execute` criou o bucket, confirmou a região e o proprietário, gravou e conferiu as proteções e tags, e testou o PUT e o GET com metadados SSE-S3. A comparação dos hashes passou e o comando terminou com código 0.

## Pendências

Registrar a cobrança efetiva quando estiver disponível. Qualquer limpeza do objeto ou do bucket depende de autorização específica. O LAB 02 aguarda aprovação.
