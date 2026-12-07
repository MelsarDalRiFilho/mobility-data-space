# Plano mestre

O Mobility Data Space simula operadores de transporte, frotas de ônibus diesel e elétricos e trens. Fabricantes, manutenção, prefeituras, pesquisadores e fornecedores de energia consomem produtos de dados conforme seu papel. A plataforma cobre telemetria, operação e segurança de frotas, falhas, manutenção preventiva e preditiva, ocupação, eficiência energética, bateria, desempenho de linhas, planejamento municipal e compartilhamento entre organizações.

O objetivo técnico é criar uma plataforma funcional na AWS. O objetivo educacional é entender os fundamentos, as decisões, os comandos, as integrações e os resultados observados em cada laboratório.

## Escopo

- Núcleo obrigatório com AWS CLI v2, AWS IAM, AWS IoT Core, MQTT/TLS com X.509, Amazon Data Firehose, Amazon S3, Glue Data Catalog, Glue Crawlers, Glue ETL, Athena, Data Lake Medallion, Python, Apache Spark/PySpark, SQL, JSON e Parquet.
- Evolução orientada pelo caso de uso com Kinesis Data Streams, Lambda, CloudWatch, EventBridge, Step Functions, SNS, Lake Formation, Glue Data Quality, Iceberg, AWS Budgets, AWS KMS, GTFS e GTFS-Realtime, REST, Terraform, GitHub Actions, pytest, JSON Schema, Pydantic e Docker quando justificável. O [roadmap](ROADMAP.md) detalha os 12 laboratórios e seus critérios.
- Ambiente de referência em Ubuntu 24.04 LTS, VS Code, OpenAI Codex, Git/GitHub, Python, PySpark, SQL e Bash, com provisionamento inicial pela AWS CLI v2. A região AWS do projeto é `us-east-2` (Ohio), com o perfil `mobility-lab`. O [progresso](PROGRESS.md) registra a diferença em relação ao ambiente efetivamente inspecionado.
- Cenário de referência com 3 operadores, 60 ônibus diesel, 30 elétricos, 10 trens, 20 linhas, 18 horas de operação por dia e uma amostra base a cada 10 segundos por veículo. A referência gera 10 amostras/s e 648 mil amostras base/dia, antes de eventos adicionais, duplicatas e testes. Os testes AWS iniciarão com poucos veículos e duração curta.

## Método de trabalho e aprendizado

1. Leia a especificação e verifique repositório, dependências e ambiente. Apresente plano, riscos e estimativa de custos e aguarde aprovação do laboratório.
2. Documente objetivos de aprendizado, fundamentação, serviços, arquitetura e diagramas, plano, dependências e permissões, estimativa, comandos AWS CLI e seus parâmetros.
3. Após aprovação, implemente código-fonte, execução, resultados esperados, testes automatizados e manuais, troubleshooting, critérios de aceitação, limpeza, perguntas de entrevista e resumo dos conhecimentos. Solicite autorização específica antes de qualquer alteração de recursos AWS.
4. Registre evidências verificáveis, decisões e custos. Atualize o progresso e aguarde autorização para passar ao laboratório seguinte.

Aplique Spec-Driven Development, modularidade, type hints, validação versionada, logs estruturados, retries e provisionamento idempotente quando possível. A documentação educacional usa português. Código, comentários técnicos, identificadores e contratos usam inglês.

## Estrutura

| Local | Finalidade |
| --- | --- |
| `docs/`, `docs/architecture/`, `docs/decisions/`, `docs/labs/` | Especificações, diagramas, ADRs e laboratórios |
| `infra/{cli,iam,iot,firehose,kinesis,glue,athena,lakeformation,terraform}/` | Provisionamento e permissões por serviço |
| `simulator/{src,config,tests}/` | Simulador, configuração e testes |
| `pipelines/{bronze,silver,gold}/`, `schemas/` | Pipelines por camada e schemas versionados |
| `sql/{ddl,analytics,quality}/`, `data/{samples,reference}/` | SQL e dados sintéticos de exemplo/referência |
| `scripts/`, `tests/` | Operação e testes transversais |

Diretórios futuros foram preparados localmente. O Git passa a registrar cada diretório quando receber seu primeiro arquivo. O Makefile define os comandos dos laboratórios implementados e o `requirements.txt` lista as dependências do simulador e dos testes do LAB 02.
