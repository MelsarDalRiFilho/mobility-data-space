# Progresso

**Registro de 6 de dezembro de 2026.** LABs 01 a 03 concluídos. O bucket do LAB 01 e o broker do LAB 03 foram validados em `us-east-2`. O simulador do LAB 02 foi executado localmente com 100 veículos.

| Laboratório | Estado |
| --- | --- |
| 01 · Ambiente e infraestrutura | Concluído. Provisionado e validado em `us-east-2` |
| 02 · Simulador de veículos | Concluído. Implementado e validado localmente |
| 03 · AWS IoT Core | Concluído. Provisionado e validado em `us-east-2` |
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
- O LAB 01 usa a biblioteca padrão do Python e simula respostas AWS nos testes. O LAB 02 usa JSON Schema Draft 2020-12 para validar payloads e pytest para testar o simulador e a CLI.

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

## Evidências do LAB 02

- `make lab02-setup` instalou as dependências na venv e o `pip check` passou. `make lab02-test` passou em 23 casos. Os nove testes do LAB 01 passaram novamente.
- Duas execuções de `python -m mobility_simulator`, com `PYTHONPATH=simulator/src` e a configuração de exemplo, produziram arquivos idênticos byte a byte com SHA-256 `980d6bf4b464014f9774cf42f6d3b1b642178694b312c5625c9d2315db375ac4`.
- Foram observadas 1.200 amostras originais de telemetria e 22 eventos originais de falha, além de 56 duplicatas, totalizando 1.278 entregas. Dessas, 1.238 passaram na validação e 40 continham violações de contrato. Foram confirmadas 177 mensagens originais atrasadas e entregas fora da ordem de ocorrência.
- O simulador operou localmente, com custo de serviços AWS de US$ 0. Os arquivos usados para comparar as execuções ficam fora do repositório. [Configuração de referência](../simulator/config/lab02.json) · [Roteiro do LAB 02](labs/LAB_02.md)

## Pendências

Registrar a cobrança efetiva dos LABs 01 e 03 quando estiver disponível. A limpeza dos recursos e a abertura do LAB 04 dependem de autorizações específicas.

## Evidências do LAB 03

| Estado | Evidência |
| --- | --- |
| Planejado | Escopo, contrato MQTT, critérios, custo e limpeza definidos no [roteiro do LAB 03](labs/LAB_03.md). Implementação local aprovada. |
| Implementado localmente | Publicador e assinante em MQTT 5 com TLS mútuo e QoS 1, cenário de dois veículos, verificação do Shadow, políticas de menor privilégio e roteiro AWS CLI com inventário local protegido. |
| Testado localmente | `make lab03-setup` e `pip check` concluídos. `make lab03-test` aprovou 15 casos, incluindo reconciliação, negativas MQTT, limite de 2.048 caracteres por política, proteção de chaves, conta divergente e interrupção após criação de certificado incerta. Os 9 testes do LAB 01 e os 23 do LAB 02 passaram. |
| Provisionado na AWS | Após autorização específica, o STS confirmou a conta esperada, final `8952`, com perfil `mobility-lab` em `us-east-2`. Foram conferidos um grupo com dois Things, três políticas IoT anexadas, três certificados ativos e as duas associações exclusivas dos veículos. |
| Validado na AWS | O assinante reconciliou 12 entregas QoS 1 com IDs únicos, seis de telemetria e seis de eventos. O broker recusou com `0x87` quatro operações fora da política. A consulta ao Shadow nomeado confirmou o estado gravado, na versão 1. |
| Concluído | `provision` e `verify` terminaram com código 0. Os recursos permanecem na conta e o inventário e os logs da execução estão no diretório privado ignorado `.certificates/lab03/`. |

Um teste adicional em loopback, com CA de teste e um serviço MQTT de bancada, confirmou troca mTLS, MQTT 5, recebimento QoS 1 e interpretação de `PUBACK 0x87`. A primeira tentativa na AWS falhou na resolução DNS do endpoint ATS antes de qualquer sessão MQTT. Depois de confirmar que o nome resolvia, a segunda tentativa foi bem-sucedida com os mesmos recursos.

O custo local foi US$ 0. A estimativa em Ohio foi confirmada pelo catálogo regional, com subtotal de US$ 0,000637 nas premissas de bancada. A cobrança efetiva continua pendente de conferência. [Custos e segurança](AWS_COST_SECURITY.md#estimativa-lab-03)
