# Progresso

**Registro de 7 de dezembro de 2026.** Os 12 laboratórios foram concluídos. Em `us-east-2`, foram validados a entrega de telemetria pelo Firehose, a releitura Bronze com manifesto SHA-256, o catálogo no Glue, as consultas no Athena, os pipelines Bronze → Silver e Silver → Gold, o reprocessamento incremental, o compartilhamento governado de produtos Iceberg e a recuperação monitorada pelo CloudWatch. O GitHub Actions validou o código e implantou a observabilidade via OIDC. O simulador do LAB 02 foi executado localmente com 100 veículos.

| Laboratório | Estado |
| --- | --- |
| 01 · Ambiente e infraestrutura | Concluído. Provisionado e validado em `us-east-2` |
| 02 · Simulador de veículos | Concluído. Implementado e validado localmente |
| 03 · AWS IoT Core | Concluído. Provisionado e validado em `us-east-2` |
| 04 · Amazon Data Firehose | Concluído. Provisionado e validado em `us-east-2` |
| 05 · Data Lake Bronze | Concluído. Provisionado e validado em `us-east-2` |
| 06 · Glue Data Catalog e Crawlers | Concluído. Provisionado e validado em `us-east-2` |
| 07 · Amazon Athena | Concluído. Provisionado e validado em `us-east-2` |
| 08 · Glue ETL e Silver | Concluído. Provisionado e validado em `us-east-2` |
| 09 · Gold e indicadores | Concluído. Provisionado e validado em `us-east-2` |
| 10 · Incremental e orquestração | Concluído. Provisionado e validado em `us-east-2` |
| 11 · Governança, Iceberg e Data Space | Concluído. Provisionado e validado em `us-east-2` |
| 12 · Produção, observabilidade e IaC | Concluído. Validado em `us-east-2` e no GitHub Actions |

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
- Bronze recebe registros com identidade observada no tópico e distingue o tempo de chegada do Firehose do tempo do evento. O LAB 04 confirmou a preservação semântica dos campos do payload. A serialização pode mudar durante o processamento.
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

Registrar a cobrança efetiva dos LABs 01, 03, 04, 05, 06, 07, 08, 09, 10, 11 e 12 quando estiver disponível. A remoção de recursos depende de autorização específica.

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

## Evidências do LAB 04

| Estado | Evidência |
| --- | --- |
| Planejado | Escopo, contrato Bronze, critérios, custos e limpeza definidos no [roteiro do LAB 04](labs/LAB_04.md). Implementação local e alterações do laboratório na AWS aprovadas. |
| Implementado localmente | Plano AWS CLI, dois papéis IAM, stream Direct PUT, regra IoT, GZIP, ação de erro, observabilidade e reconciliação por `event_id`. |
| Testado localmente | `make lab04-test lab01-test lab02-test lab03-test` aprovou 57 casos, incluindo dez do LAB 04. `pip check` e as verificações de whitespace passaram. |
| Provisionado na AWS | O STS confirmou a conta esperada com sessão temporária. Foram conferidos o bucket protegido, o endpoint ATS e os dois certificados ativos do LAB 03. O stream Direct PUT ficou `ACTIVE` com GZIP e buffering de 1 MiB/60 s. A regra IoT foi criada desativada, com delimitador LF e ação de erro. |
| Validado na AWS | O broker confirmou oito publicações. O S3 recebeu sete registros de telemetria em um objeto GZIP de 736 bytes com SSE-S3. Seis IDs únicos e uma duplicata intencional foram reconciliados por conteúdo e tópico, sem registros faltantes ou adicionais. A mensagem em `events` ficou fora do objeto. A latência observada entre publicação e gravação ficou entre 58,3 e 60,4 segundos. O CloudWatch registrou sete entradas e uma entrega bem-sucedida ao S3. |
| Concluído | `provision` e `verify` retornaram código 0. A desativação da regra foi confirmada. Os recursos dos LABs 01 e 03 foram preservados. As evidências ficam em `.certificates/lab04/`, fora do Git. |

A consulta de `DestinationDelivery` retornou zero eventos e os dois prefixos de erro estavam vazios. A configuração da ação de erro foi conferida sem induzir falha no ensaio. O custo estimado é inferior a US$ 0,01. A cobrança efetiva ainda está pendente. [Premissas de custo](AWS_COST_SECURITY.md#estimativa-lab-04)

A primeira checagem de colisão recebeu `UnauthorizedException` de `GetTopicRule` ao consultar o nome planejado. `ListTopicRules` confirmou que o nome estava disponível e a configuração da regra foi lida após a criação.

## Evidências do LAB 05

| Estado | Evidência |
| --- | --- |
| Planejado | Escopo, contrato v1, retenção e critérios aprovados. [Roteiro do LAB 05](labs/LAB_05.md) · [ADR 0003](decisions/0003-bronze-batch-and-replay.md) |
| Implementado localmente | Preparação de lote com três cadastros CSV e feed sintético GTFS Schedule, manifesto SHA-256, gravação condicional, verificação e releitura de objetos S3 e configuração de lifecycle com comparação antes e depois. |
| Testado localmente | `make lab05-setup` e `pip check` concluídos. O teste com o inventário do LAB 04 preparou cinco entradas, com sete registros brutos de telemetria. Os sete testes locais do LAB 05 e os 57 dos laboratórios anteriores passaram. |
| Provisionado na AWS | O STS confirmou a conta esperada com sessão temporária. Quatro arquivos e um manifesto, somando 3.467 bytes, foram gravados com SSE-S3 no bucket do LAB 01. O bucket recebeu uma regra de expiração de 30 dias desativada para `lab-tests/05/`. A consulta anterior retornou ausência de configuração. |
| Validado na AWS | A releitura verificou tamanho e SHA-256 do manifesto e dos cinco objetos referenciados. Foram conferidas duas linhas de cada cadastro, duas viagens GTFS e sete registros de telemetria com seis IDs únicos e uma duplicata. O retry da publicação passou e a releitura de lifecycle confirmou uma única regra desativada. |
| Concluído | Os comandos `publish`, `replay` e `lifecycle` retornaram código 0. O manifesto, os resultados e os snapshots de lifecycle ficam em `.certificates/lab05/`, fora do Git. |

No objeto de telemetria, o tempo dos eventos está entre 6 de dezembro de 2026 às 12:00:00 UTC e 12:00:20 UTC. O IoT Rules Engine registrou a ingestão entre 7 de dezembro às 02:44:47 UTC e 02:44:49 UTC. O prefixo de chegada do Firehose foi `arrival_date=2026-12-07/hour=02/`. O custo local foi US$ 0 e o custo AWS estimado ficou abaixo de US$ 0,01. A cobrança efetiva está pendente. [Estimativa](AWS_COST_SECURITY.md#estimativa-lab-05)

## Evidências do LAB 06

| Estado | Evidência |
| --- | --- |
| Planejado | Escopo e execução AWS aprovados. [Roteiro do LAB 06](labs/LAB_06.md) · [ADR 0004](decisions/0004-bronze-catalog-contract.md) |
| Implementado localmente | Geração de duas definições de banco, quatro tabelas externas, partições a partir do manifesto e política IAM do crawler. A CLI compara o catálogo por contrato com a descoberta de telemetria. |
| Testado localmente | `make lab06-setup` e `pip check` concluídos. Sete testes do LAB 06 e 64 dos laboratórios anteriores passaram. O manifesto do LAB 05 produziu quatro partições no plano local. |
| Provisionado na AWS | STS confirmou a conta esperada com sessão temporária. Foram criados dois bancos, quatro tabelas por contrato com quatro partições, uma função IAM dedicada e um crawler sob demanda. |
| Validado na AWS | Uma coleta terminou em cerca de 36 segundos. O catálogo confirmou uma tabela e uma partição descobertas, além das quatro tabelas e quatro partições declaradas. A comparação preservou todos os campos e identificou duas diferenças de tipo em `payload`. |
| Concluído | `provision`, `start` e `verify` retornaram código 0. O plano, o histórico, os metadados e a comparação ficam em `.certificates/lab06/`, fora do Git. O banco por contrato fica disponível para o LAB 07. |

As tentativas de criação retornaram um erro de propagação do papel IAM e rejeitaram a configuração explícita de nível 2 do alvo. O plano passou a usar um alvo para o prefixo da telemetria, com agrupamento de schemas compatíveis. Nenhuma dessas tentativas iniciou uma coleta.

O crawler inferiu `int` para `payload.passenger_count` e `payload.speed_kmh`. O contrato declara `bigint` e `double`, respectivamente. A execução reportou 0,107833 DPU-hora no histórico do Glue. A estimativa prévia foi de US$ 0,15 considerando 2 DPUs e a duração mínima faturável. A cobrança efetiva está pendente. [Estimativa](AWS_COST_SECURITY.md#estimativa-lab-06)

O Glue devolveu o nome da função em `get-crawler` e o estado `COMPLETED` em `list-crawls`. A CLI passou a aceitar essas representações e conferiu a coleta existente sem iniciá-la novamente. [Histórico do Glue](https://docs.aws.amazon.com/cli/latest/reference/glue/list-crawls.html)

## Evidências do LAB 07

| Estado | Evidência |
| --- | --- |
| Planejado | Escopo, critérios, custo e execução AWS aprovados. [Roteiro do LAB 07](labs/LAB_07.md) · [ADR 0005](decisions/0005-athena-bronze-experiment.md) |
| Implementado localmente | Workgroup e banco Glue de exercício, geração das partições a partir do manifesto, oito instruções SQL idempotentes, validação de resultados, (EXPLAIN), CTAS Parquet e captura de métricas. |
| Testado localmente | `make lab07-setup` e `pip check` concluídos. Os cinco testes do LAB 07 e os 71 anteriores passaram. O manifesto real foi reconciliado com sete registros, seis IDs e uma duplicata. |
| Provisionado na AWS | STS confirmou a conta esperada com sessão temporária. O workgroup ficou habilitado em Athena engine v3, com limite de 10 MiB e destino obrigatório SSE-S3. O Glue registrou a tabela externa de exercício com uma partição e a tabela Parquet. |
| Validado na AWS | As oito instruções da suíte retornaram sucesso. As consultas JSON/GZIP e Parquet retornaram as mesmas contagens e a mesma soma de velocidades. A análise por rota retornou três eventos únicos por operador, com médias de 36,000 e 22,667 km/h. O filtro por partição ausente retornou zero com zero bytes lidos. |
| Concluído | O código conferiu o catálogo e a criptografia do arquivo CTAS. Os IDs de execução, planos e resultados ficam em `.certificates/lab07/`, fora do Git. |

| Consulta | Bytes lidos | Tempo no engine | Tempo total |
| --- | ---: | ---: | ---: |
| Agregação JSON/GZIP | 736 | 680 ms | 826 ms |
| Agregação Parquet | 350 | 566 ms | 712 ms |
| CTAS Parquet | 736 | 873 ms | 989 ms |
| Atividade por rota | 1.064 | 1.285 ms | 1.439 ms |
| Filtro de partição ausente | 0 | 473 ms | 611 ms |

O primeiro `EXPLAIN` omitiu as chaves no plano porque a projeção incluía apenas `event_id`. Projetar as chaves exibiu `arrival_date=2026-12-07` e `hour=02` como chaves de partição. A retomada confirmou os mesmos quatro IDs das instruções já validadas. O custo AWS estimado ficou abaixo de US$ 0,01 e a cobrança efetiva está pendente. Os tempos observados correspondem a um único ensaio de bancada. [Estimativa](AWS_COST_SECURITY.md#estimativa-lab-07)

## Evidências do LAB 08

| Estado | Evidência |
| --- | --- |
| Planejado | Escopo, contrato, critérios, custo e execução na AWS aprovados. [Roteiro](labs/LAB_08.md) · [ADR 0006](decisions/0006-silver-manifest-batch.md) |
| Implementado localmente | Validação do lote por SHA-256, normalização UTC, enriquecimento por cadastro, deduplicação e quarentena, escrita e releitura Parquet, CLI de provisionamento, execução e publicação explícita do catálogo. |
| Testado localmente | `make lab08-setup` e `pip check` passaram, assim como três testes do LAB 08 e 76 dos laboratórios anteriores. A amostra sintética reconciliou 12 entradas em 3 registros Silver, 1 duplicata e 8 registros em quarentena, com 2 partições UTC. A releitura local do manifesto real reconciliou 7 entradas em 6 registros Silver e 1 duplicata. |
| Provisionado na AWS | STS confirmou a conta esperada em Ohio com sessão temporária. Três artefatos foram gravados e conferidos com SSE-S3. A função dedicada e o job Glue 5.0 foram conferidos antes do início da execução. |
| Validado na AWS | A execução final terminou em `SUCCEEDED` após 113 segundos e informou 226 DPU-segundos. O job releu o Parquet e conferiu 7 entradas, 6 registros Silver, 1 duplicata e 0 rejeições. O S3 tinha um Parquet Snappy com SSE-S3 de 10.747 bytes na partição `event_date=2026-12-06`. A tabela externa `vehicle_telemetry` e a partição foram verificadas no Glue Data Catalog. |
| Concluído | `provision`, `start` e `verify` retornaram código 0 na execução final. Os planos, logs, inventários e a reconciliação estão em `.certificates/lab08/`, fora do Git. |

A primeira tentativa chegou ao commit do Parquet e falhou com `AccessDenied` durante a listagem do marcador EMRFS. Foi inventariado um arquivo parcial de 10.747 bytes. O Glue informou 78 segundos de execução e 157 DPU-segundos. A segunda tentativa permitiu o marcador do próprio run e encontrou o mesmo erro no commit. O Glue informou 97 segundos e 194 DPU-segundos, com um arquivo parcial de 10.747 bytes. O plano seguinte inclui as sondagens dos diretórios ancestrais e da raiz do bucket usadas pelo EMRFS.

A terceira tentativa confirmou a gravação e a releitura de seis registros, os totais da reconciliação e a criptografia do relatório no S3. O Glue marcou a execução como falha ao capturar `SystemExit: 0` do script. Foram informados 104 segundos e 208 DPU-segundos. O ponto de entrada passou a retornar normalmente em caso de sucesso e a propagar falhas.

As quatro execuções registraram 785 DPU-segundos ao todo, equivalentes a cerca de US$ 0,096 em computação Glue pela tarifa regional. A cobrança efetiva e eventuais custos de S3 e CloudWatch ainda não foram medidos. Os prefixos das três tentativas anteriores constam do inventário privado para a limpeza autorizada. [Estimativa](AWS_COST_SECURITY.md#estimativa-lab-08)

## Evidências do LAB 09

| Estado | Evidência |
| --- | --- |
| Planejado | Escopo, fórmulas, granularidade, cobertura e operação AWS aprovados. [Roteiro](labs/LAB_09.md) · [ADR 0007](decisions/0007-gold-observed-metrics.md) |
| Implementado localmente | Spark SQL para seleção de intervalos, PySpark para dois fatos e três dimensões, escrita Parquet Snappy, catálogo explícito e visão de desempenho no Athena. |
| Testado localmente | `make lab09-setup` e `pip check` passaram. Os três testes do LAB 09 e os 79 anteriores passaram. Os testes do LAB 09 cobriram releitura Parquet, lacunas, virada UTC, timestamps repetidos, quedas de contador, mudança de rota, medições ausentes e atributos dimensionais conflitantes. A releitura local do Parquet Silver confirmado pelo ETag reproduziu as seis amostras em duas linhas de cada fato. |
| Provisionado na AWS | STS confirmou conta, sessão temporária e perfil em Ohio. O job e os artefatos do LAB 09 foram provisionados. A política IAM inicial excedeu o limite de 10.240 bytes por função e foi compactada antes do início do job, mantendo a escrita no run. |
| Validado na AWS | O Glue terminou em `SUCCEEDED` em 76 segundos e reportou 153 DPU-segundos. Foram conferidos cinco arquivos Parquet com SSE-S3, cinco tabelas externas, duas partições UTC e uma visão. As quatro instruções Athena passaram e reconciliaram seis amostras Silver em cada fato, com duas chaves em cada dimensão. |
| Concluído | `provision`, `start` e `verify` terminaram com código 0. Plano, resultados, catálogo e inventário ficam em `.certificates/lab09/`, fora do Git. |

O Athena reportou 588 bytes lidos na consulta de veículos, 841 bytes na visão por rota e 112 bytes na reconciliação. A criação da visão reportou zero bytes. O diesel somou 0,2000 km e 0,0840 L. O elétrico somou 0,1322 km e 0,1785 kWh, com eficiência de consumo de 1,3502 kWh/km na amostra.

O consumo registrado de Glue e a cobrança mínima das três consultas de leitura equivalem a cerca de US$ 0,019, antes de custos adicionais de S3, catálogo e CloudWatch. A cobrança efetiva está pendente. [Estimativa](AWS_COST_SECURITY.md#estimativa-lab-09)

## Evidências do LAB 10

| Estado | Evidência |
| --- | --- |
| Planejado | Contrato incremental, critérios de recuperação e comparação de ingestão aprovados. [Roteiro](labs/LAB_10.md) · [ADR 0008](decisions/0008-incremental-snapshot.md) |
| Implementado localmente | Manifestos e checkpoint condicionais no S3, recomputação Silver e Gold por data, retomada de tentativa, orquestração e ensaio Firehose/Kinesis. |
| Testado localmente | `make lab10-setup`, `pip check` e a suíte completa de 88 testes passou, incluindo seis testes do LAB 10. A fixture tardia reconciliou sete linhas Silver e duas duplicatas na primeira data. O fato diesel foi recalculado para 31,5 km/h e 0,2000 km. |
| Provisionado na AWS | Perfil e conta validados em Ohio. Foram criados os recursos dedicados do fluxo e o primeiro evento disparou o job Glue. Os dois Firehose ficaram ativos e o consumidor Lambda do shard Kinesis foi habilitado. |
| Validado na AWS | Quatro eventos EventBridge produziram duas computações Glue em `SUCCEEDED` (86 e 115 segundos). A repetição foi tratada sem job. A falha simulada notificou SNS/SQS e preservou o ETag. A retomada promoveu a mesma tentativa: sete linhas na primeira data e uma na segunda, com as mesmas referências físicas da segunda data. O fato diesel passou de 36 para 31,5 km/h na primeira data e manteve 0,2000 km de distância observada. |
| Concluído | As duas entregas Firehose em SSE-S3, o replay de Kinesis e o consumidor Lambda reconciliaram os mesmos dez envelopes. O ensaio registrou 6.811 bytes de payload por caminho. Os recibos, checkpoints, consultas e arquivos de evidência ficam em `.certificates/lab10/`, fora do Git. |

| Caminho | Registros | Bytes no S3 (GZIP) | Tempo do envio ao objeto S3 |
| --- | ---: | ---: | ---: |
| Firehose Direct PUT | 10 | 853 | 61,211 s |
| Kinesis → Firehose | 10 | 839 | 62,117 s |

A medição usa o horário de submissão no produtor e a criação do objeto S3, com resolução do timestamp do S3 em segundos. Os números descrevem um lote com buffer de 60 segundos.

O provisionamento recuperou de uma montagem incorreta de expressões JSONPath, da propagação IAM do Firehose e da confiança necessária ao mapeamento Lambda. O verificador passou a aceitar um objeto com delimitadores entre registros e sem LF final, reconciliando os arquivos já gravados.

O Glue reportou 403 DPU-segundos, cerca de US$ 0,049 de computação. A ingestão Firehose somou dez unidades de 5 KB por caminho. O Kinesis acrescentou dez unidades PUT de até 25 KB e o shard ativo a US$ 0,015/h. A cobrança efetiva dos serviços permanece pendente. [Estimativa](AWS_COST_SECURITY.md#estimativa-lab-10)

## Evidências do LAB 11

| Estado | Evidência |
| --- | --- |
| Planejado | Contrato v1, matriz de acesso e critérios de consulta em uma conta aprovados. [Roteiro](labs/LAB_11.md) · [ADR 0009](decisions/0009-governed-iceberg-products.md) |
| Implementado localmente | Preparação da amostra Gold, aplicação AWS retomável, verificação de Iceberg e provas por sessão de consumidor. |
| Testado localmente | `make lab11-setup`, `make lab11-test` e a suíte completa passaram. A suíte tem 98 testes, incluindo 10 específicos do LAB 11. |
| Provisionado na AWS | STS confirmou a conta esperada em Ohio. O Glue confirmou o registro das duas tabelas no Lake Formation. O laboratório provisionou um local S3 dedicado, sete filtros de células e oito workgroups Athena. |
| Validado na AWS | O `MERGE` atualizou uma chave, inseriu outra e preservou o resultado ao repetir o lote. A versão atual retornou 31,5 km/h e o snapshot original retornou 36 km/h para a mesma chave. O Athena leu a nova coluna como nula para a linha existente. |
| Concluído | Sete sessões temporárias consultaram somente os produtos concedidos. Os dois operadores obtiveram zero linhas ao consultar a chave do outro. Cinco sessões tiveram a nova coluna bloqueada, sete tiveram o produto sem concessão ocultado e todas tiveram acesso direto ao objeto S3 negado. Inventário e evidências ficam em `.certificates/lab11/lab11a/`, fora do Git. |

O Athena registrou 33 execuções e 6.018 bytes lidos. Houve 21 execuções bem-sucedidas e 12 falhas esperadas de autorização. A execução retomou o provisionamento após normalizar a ordem de colunas retornada pelo Lake Formation. A verificação confirmou cada tabela no Glue antes de classificar a resposta `TABLE_NOT_FOUND` da sessão sem concessão como ocultação. As configurações padrão do Lake Formation foram conferidas ao final. A cobrança efetiva permanece pendente. [Estimativa](AWS_COST_SECURITY.md#estimativa-lab-11)

## Evidências do LAB 12

| Estado | Evidência |
| --- | --- |
| Planejado | Contrato de sinais e critérios de recuperação, adoção Terraform e CI/CD aprovados. [Roteiro](labs/LAB_12.md) · [ADR 0010](decisions/0010-observability-and-terraform-state.md) |
| Implementado localmente | Observabilidade EMF do controlador, fluxo isolado, módulos Terraform, workflows GitHub e inventário de limpeza. |
| Testado localmente | A suíte completa passou em 107 testes, incluindo 9 do LAB 12. `terraform fmt -check`, `terraform validate` nos dois módulos e `actionlint` nos dois workflows passaram. |
| Provisionado na AWS | STS confirmou a conta esperada em Ohio. O pipeline incremental, três alarmes e três grupos de logs foram provisionados. O Terraform importou o workgroup publicador do LAB 11 com plano de zero alterações. O papel de deploy OIDC foi provisionado. |
| Validado na AWS | Quatro execuções Step Functions, duas computações Glue, oito registros Silver e um alarme que transitou de `OK` para `ALARM` após a falha controlada. A falha preservou o ETag do checkpoint. A retomada promoveu a mesma tentativa e preservou a partição da segunda data. Sete eventos estruturados e quatro séries CloudWatch foram reconciliados. |
| Concluído | O CI validou a suíte e os módulos Terraform. O workflow manual assumiu o papel temporário via OIDC e aplicou o plano de observabilidade. A relação de confiança usa o subject imutável do repositório com o ref exato de `main`. [CI](https://github.com/MelsarDalRiFilho/mobility-data-space/actions/runs/47881358826) · [Deploy OIDC](https://github.com/MelsarDalRiFilho/mobility-data-space/actions/runs/47881397569) |

A carga inicial levou 113,163 s, o manifesto repetido 0,319 s, a falha controlada 129,450 s e a retomada 0,883 s. O controlador mediu promoções de 400 ms e 327 ms, com zero registros em quarentena. O Glue reportou 327 DPU-segundos, aproximadamente US$ 0,04 em computação. A cobrança efetiva permanece pendente. A simulação IAM com contexto de Ohio permitiu a operação no alarme da bancada e a exclusão do lockfile, com acesso negado ao alarme alheio e à exclusão do estado. As evidências e o inventário de limpeza estão em `.certificates/lab12/lab12a/`, fora do Git. [Estimativa](AWS_COST_SECURITY.md#estimativa-lab-12)

## Pausa operacional em 7 de dezembro de 2026

Após autorização, as regras EventBridge dos LABs 10 e 12 e o mapeamento Kinesis → Lambda foram desativados em Ohio. A regra IoT do LAB 04 já estava desativada. As execuções Step Functions e Glue estavam ociosas. Os três alarmes CloudWatch do LAB 12 foram excluídos e suas definições foram preservadas nas evidências privadas.

O Kinesis provisionado do LAB 10 foi excluído após reconciliar os dez registros retidos com a entrega verificada no S3 e conferir que a métrica `IncomingRecords` registrou dez entradas no período desde a criação do stream. Os três streams Firehose permaneceram configurados. Dados, catálogo, configurações ociosas e estado Terraform foram preservados. O armazenamento S3 e os logs retidos podem continuar gerando cobrança. A aplicação manual do Terraform de monitoramento recria os alarmes. As evidências da pausa ficam em `.certificates/shutdown/20261207/`, fora do Git.
