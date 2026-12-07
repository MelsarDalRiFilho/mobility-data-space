# Mobility Data Space

Plataforma de engenharia de dados para transporte coletivo e veículos conectados. Os 12 laboratórios acompanham a telemetria de ônibus e trens desde o simulador até produtos analíticos e compartilhamento governado na AWS.

## Arquitetura - visão geral

Garantir a conectividade de veículos conectados por meio de uma arquitetura em nuvem escalável e resiliente, capaz de suportar altos volumes de dados e mensagens em tempo real. A solução assegura segurança, confiabilidade na entrega das mensagens e roteamento imediato para monitoramento contínuo e alertas operacionais, além de estruturar um data lake em camadas (bronze, silver e gold) para evoluir os dados brutos até regras de negócio e consumo pelos usuários finais.

![Diagrama de arquitetura](./docs/mobily_data_space.png)

### Responsabilidade de cada componente

| Serviço |	Responsabilidade |
| --- | --- |
| AWS IoT Core	| Conectividade, autenticação e comunicação MQTT| 
| IoT Rules Engine	| Seleção e roteamento das mensagens| 
| Kinesis Data Streams	| Barramento de streaming, retenção e distribuição| 
| AWS Lambda	| Processamento de eventos individuais ou pequenos lotes| 
| Amazon Managed Service for Apache Flink	| Processamento contínuo, janelas temporais e agregações com estado| 
| Amazon Data Firehose | 	Entrega gerenciada dos dados ao Data Lake| 
| Amazon S3	| Armazenamento persistente dos dados| 
| AWS Glue	| Processamento ETL, limpeza e transformação| 
| Glue Data Catalog	| Catálogo de tabelas, schemas e partições| 
| Amazon Athena	| Consultas SQL sobre o Data Lake| 
| DynamoDB	| Estado operacional dos veículos| 
| Amazon SNS	| Notificações e alertas| 
| CloudWatch	| Monitoramento e observabilidade| 
| Lake Formation	| Governança e controle de acesso ao Data Lake| 

## Como começar

O LAB 01 tem implementação local e testes sem acesso à AWS. A partir da raiz do repositório, execute:

```bash
make lab01-setup
make lab01-check
make lab01-test
```

A região do projeto é **US East (Ohio), `us-east-2`**, com o perfil `mobility-lab`. O [modelo de configuração](.env.example) contém os valores padrão. O [LAB 01](docs/labs/LAB_01.md) foi concluído com o bucket protegido e o teste de escrita e leitura validado em Ohio. O [registro de progresso](docs/PROGRESS.md) contém o inventário e as evidências.

## Simulador local

O LAB 02 gera telemetria e falhas sintéticas com seed configurável. Na raiz do repositório:

```bash
make lab02-setup
make lab02-test
PYTHONPATH=simulator/src .venv/bin/python -m mobility_simulator \
  --config simulator/config/lab02.json --output /tmp/mobility-lab02.ndjson
```

A saída NDJSON inclui entregas atrasadas, duplicatas e payloads inválidos sinalizados pelo validador. Escolha um arquivo novo para cada execução. Consulte o [LAB 02](docs/labs/LAB_02.md) para ajustar os parâmetros.

## MQTT e AWS IoT Core

O LAB 03 usa o simulador para publicar telemetria e falhas via MQTT 5 com TLS mútuo. Os comandos abaixo instalam as dependências e testam a configuração e o transporte simulado. Execute na raiz do repositório com Python 3.10+, Bash, GNU Make, `jq` e OpenSSL.

```bash
make lab03-setup
make lab03-test
MOBILITY_AWS_ACCOUNT_ID=123456789012 bash infra/cli/lab03.sh plan teste03
```

O plano usa uma conta fictícia e roda inteiramente local. O código está em `simulator/src/mobility_simulator/iot_*.py`, o cenário em `simulator/config/lab03.json` e os testes pytest em `tests/test_lab03_mqtt.py` e `tests/test_lab03.py`. Consulte o [roteiro do LAB 03](docs/labs/LAB_03.md) para a execução AWS após autorização.

## Telemetria no S3 com Firehose

O LAB 04 entrega telemetria do AWS IoT Core ao S3 em NDJSON/GZIP. Execute `make lab04-setup` e `make lab04-test` na raiz com Python 3.10+ e GNU Make. O [roteiro do LAB 04](docs/labs/LAB_04.md) lista os parâmetros e comandos de planejamento local, provisionamento e verificação com AWS CLI v2.

## Data Lake Bronze

O LAB 05 reúne telemetria bruta, cadastros CSV e GTFS Schedule no S3 e usa um manifesto SHA-256 para reprocessamento. Execute `make lab05-setup` e `make lab05-test` na raiz com Python 3.10+ e GNU Make. O código está em `pipelines/bronze/`, as amostras em `data/samples/lab05/` e os testes pytest em `tests/test_lab05.py`. O roteiro lista os comandos de preparação local, publicação e releitura com AWS CLI v2. [Roteiro do LAB 05](docs/labs/LAB_05.md)

## Catálogo Bronze com AWS Glue

O LAB 06 usa o manifesto Bronze para registrar quatro tabelas externas no Glue e compara a telemetria declarada com a versão descoberta por um crawler. Execute `make lab06-setup` e `make lab06-test` na raiz com Python 3.10+ e GNU Make. O código está em `infra/glue/` e os testes pytest em `tests/test_lab06.py`. [Roteiro do LAB 06](docs/labs/LAB_06.md)

## Consultas Bronze no Amazon Athena

O LAB 07 usa o catálogo explícito do Glue para consultar Bronze, verificar filtros de partição e comparar JSON/GZIP e Parquet. Execute `make lab07-setup` e `make lab07-test` na raiz com Python 3.10+ e GNU Make. A execução está em `infra/athena/`, as consultas em `sql/analytics/lab07/` e os testes pytest em `tests/test_lab07.py`. [Roteiro do LAB 07](docs/labs/LAB_07.md)

## Glue ETL e camada Silver

Na raiz, execute `make lab08-setup` para instalar as dependências locais e `make lab08-test` para testar o PySpark com Java 11 ou 17. O pipeline está em `pipelines/silver/`, os comandos da AWS em `infra/glue/`, as amostras cadastrais em `data/samples/lab05/` e os testes em `tests/test_lab08.py`. O roteiro inclui os comandos de planejamento, provisionamento e verificação. [Roteiro do LAB 08](docs/labs/LAB_08.md)

## Camada Gold e indicadores de negócio

O LAB 09 inclui fatos por dia de evento, dimensões e a visão de desempenho por rota no Athena. Na raiz, use `make lab09-setup` e `make lab09-test`. As transformações estão em `pipelines/gold/`, o SQL em `sql/analytics/lab09/`, a operação AWS em `infra/glue/` e os testes em `tests/test_lab09.py`. [Roteiro do LAB 09](docs/labs/LAB_09.md)

## Processamento incremental e streaming

No LAB 10, execute `make lab10-setup` e `make lab10-test` na raiz. O código está em `pipelines/incremental/`, a definição Step Functions e os comandos AWS em `infra/orchestration/`, e os testes em `tests/test_lab10.py`. [Roteiro do LAB 10](docs/labs/LAB_10.md)

## Governança e Apache Iceberg

Na raiz, execute `make lab11-setup` e `make lab11-test` com Python 3.10+ e GNU Make. A amostra e a matriz de acesso estão em `infra/lakeformation/lab11_plan.py`, a operação AWS em `infra/lakeformation/lab11.py` e os testes pytest em `tests/test_lab11.py`. O roteiro inclui os comandos AWS CLI v2 para planejamento, aplicação e verificação. [Roteiro do LAB 11](docs/labs/LAB_11.md)

## Observabilidade e Terraform

Na raiz, execute `make lab12-setup` e `make lab12-test` com Python 3.10+, Java 11 ou 17 e GNU Make. A operação AWS está em `infra/observability/`, os módulos Terraform em `infra/terraform/`, os testes em `tests/test_lab12.py` e os workflows em `.github/workflows/`. [Roteiro do LAB 12](docs/labs/LAB_12.md)

## Documentação

| Documento | Conteúdo |
| --- | --- |
| [Plano mestre](docs/MASTER_PLAN.md) | Escopo, metodologia e mapa do repositório |
| [Arquitetura](docs/ARCHITECTURE.md) | Fluxo Mermaid, camadas e evolução com Kinesis |
| [Contratos de dados](docs/DATA_CONTRACTS.md) | Campos, unidades, validação e catálogo previsto |
| [Roadmap](docs/ROADMAP.md) | Escopo integral e critérios dos 12 laboratórios |
| [Custos e segurança](docs/AWS_COST_SECURITY.md) | Controles, orçamento e estimativa inicial |
| [Progresso](docs/PROGRESS.md) | Estado e evidências |
| [Instruções para agentes](AGENTS.md) | Regras permanentes do repositório |
