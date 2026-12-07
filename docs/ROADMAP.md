# Roadmap de implementação

Execute um laboratório por vez, após aprovação do plano. Qualquer mudança em recursos AWS exige autorização específica. Cada laboratório termina com evidências e atualização do [progresso](PROGRESS.md).

Laboratórios com documentação de execução: [LAB 01](labs/LAB_01.md), [LAB 02](labs/LAB_02.md), [LAB 03](labs/LAB_03.md), [LAB 04](labs/LAB_04.md), [LAB 05](labs/LAB_05.md), [LAB 06](labs/LAB_06.md), [LAB 07](labs/LAB_07.md), [LAB 08](labs/LAB_08.md), [LAB 09](labs/LAB_09.md), [LAB 10](labs/LAB_10.md), [LAB 11](labs/LAB_11.md) e [LAB 12](labs/LAB_12.md). Os objetivos e critérios abaixo definem o escopo completo.

## LAB 01 — Ambiente e infraestrutura

Objetivos:

- Validar AWS CLI, Python, Git e dependências.
- Verificar autenticação e perfil AWS.
- Identificar conta e região.
- Configurar ambiente virtual Python.
- Criar estrutura do repositório.
- Estabelecer convenções de nomenclatura e tags.
- Configurar segurança e controle de custos.
- Provisionar bucket S3 do Data Lake mediante autorização.
- Configurar criptografia e bloqueio de acesso público.
- Realizar upload e leitura de arquivo de teste.

Critério de aceitação: ambiente validado, bucket protegido e operações de leitura e escrita comprovadas.

## LAB 02 — Simulador de veículos

Objetivos:

- Desenvolver simulador Python modular.
- Criar contratos JSON e validação com Pydantic ou JSON Schema.
- Simular ônibus elétricos, ônibus a diesel e trens.
- Gerar telemetria e eventos de falha.
- Simular duplicidades, atrasos e dados inválidos.
- Implementar configurações externas.
- Implementar testes automatizados com pytest.
- Permitir execução local sem conexão com a AWS.

Critério de aceitação: geração reproduzível de eventos válidos e inválidos, com testes automatizados.

## LAB 03 — AWS IoT Core

Objetivos:

- Estudar MQTT e comunicação IoT.
- Provisionar Things e Thing Groups.
- Criar certificados X.509.
- Configurar IoT Policies.
- Configurar autenticação e comunicação TLS.
- Integrar o simulador Python ao AWS IoT Core.
- Implementar publicação e assinatura de tópicos.
- Testar restrições de acesso.
- Estudar Device Shadow.

Critério de aceitação: transmissão MQTT real para a AWS, com autenticação e autorização verificadas.

## LAB 04 — Amazon Data Firehose

Objetivos:

- Criar IAM Role para o Firehose.
- Provisionar Delivery Stream com Direct PUT.
- Configurar destino Amazon S3.
- Configurar buffering.
- Configurar compressão GZIP.
- Criar IoT Rule para encaminhar mensagens.
- Garantir separação dos registros JSON por linha.
- Configurar prefixos de entrega e tratamento de erros.
- Monitorar métricas e logs.
- Estudar dynamic partitioning e transformação com Lambda.

Critério de aceitação: eventos publicados via MQTT entregues automaticamente ao S3 e reconciliados com os eventos de origem.

## LAB 05 — Data Lake Bronze

Objetivos:

- Estruturar a camada de dados brutos.
- Definir estratégia de particionamento.
- Diferenciar event_time de ingestion_time.
- Implementar ingestão de dados cadastrais e arquivos externos.
- Introduzir GTFS.
- Validar integridade dos arquivos.
- Implementar estratégia de retenção e lifecycle.
- Documentar mecanismos de reprocessamento.

Critério de aceitação: datasets brutos organizados, preservados e disponíveis para processamento posterior.

## LAB 06 — AWS Glue Data Catalog e Crawlers

Objetivos:

- Criar databases no Glue Data Catalog.
- Criar IAM Roles necessárias.
- Configurar Glue Crawlers.
- Descobrir schemas e partições.
- Criar tabelas externas.
- Comparar inferência automática e definição explícita de schemas.
- Estudar evolução de schema.
- Documentar metadados e domínios de dados.

Critério de aceitação: tabelas Bronze catalogadas e metadados verificados.

## LAB 07 — Amazon Athena

Objetivos:

- Criar Athena Workgroup.
- Configurar armazenamento de resultados.
- Definir limites de dados consultados.
- Executar consultas SQL sobre a camada Bronze.
- Criar tabelas externas.
- Trabalhar com estruturas JSON aninhadas.
- Utilizar joins, agregações, CTEs e window functions.
- Estudar partition pruning.
- Utilizar CTAS.
- Comparar custos e desempenho entre JSON e Parquet.

Critério de aceitação: consultas analíticas executadas com resultados validados e volume de dados processados registrado.

## LAB 08 — AWS Glue ETL e camada Silver

Objetivos:

- Desenvolver Glue Jobs utilizando PySpark.
- Estudar Spark DataFrames e Glue DynamicFrames.
- Normalizar schemas.
- Converter tipos.
- Implementar deduplicação.
- Tratar dados inválidos.
- Implementar quarentena.
- Enriquecer telemetria com dados cadastrais.
- Implementar regras de qualidade.
- Converter JSON para Parquet.
- Definir estratégia de particionamento e compactação.
- Catalogar tabelas Silver.

Critério de aceitação: pipeline Bronze → Silver funcional, com testes de qualidade e reconciliação de registros.

## LAB 09 — Camada Gold e indicadores de negócio

Objetivos:

- Implementar modelagem dimensional.
- Criar tabelas fato e dimensão.
- Desenvolver agregações com PySpark e SQL.
- Construir indicadores de operação e manutenção.
- Criar views e produtos de dados.
- Implementar consultas analíticas no Athena.

Indicadores:

- Quilometragem percorrida.
- Velocidade média.
- Consumo de combustível.
- Consumo energético.
- Eficiência energética.
- Ocupação dos veículos.
- Disponibilidade operacional.
- Quantidade de falhas.
- MTBF.
- MTTR.
- Custo por quilômetro.
- Saúde das baterias.
- Desempenho por operador e linha.

Definir fórmulas, granularidade e dados necessários para cada indicador. Não calcular indicadores quando os dados disponíveis forem insuficientes.

Critério de aceitação: produtos de dados Gold consultáveis e indicadores reconciliados com os dados de origem.

## LAB 10 — Processamento incremental e orquestração

Objetivos:

- Implementar Glue Job Bookmarks quando aplicável.
- Estudar processamento incremental.
- Implementar idempotência.
- Tratar eventos atrasados e reprocessamento.
- Configurar EventBridge.
- Implementar orquestração com Step Functions.
- Configurar retries e tratamento de falhas.
- Implementar notificações com SNS.
- Introduzir Amazon Kinesis Data Streams.
- Implementar consumidores independentes para streaming.
- Comparar Kinesis Data Streams e Firehose.

Critério de aceitação: pipeline incremental e orquestrado, com recuperação de falhas e sem duplicação indevida dos resultados.

## LAB 11 — Governança, Apache Iceberg e Mobility Data Space

Objetivos:

- Estudar AWS Lake Formation.
- Implementar permissões granulares.
- Separar dados por operador.
- Estabelecer contratos de compartilhamento.
- Introduzir tabelas Apache Iceberg.
- Implementar operações MERGE e evolução de schema.
- Estudar time travel e snapshots.
- Implementar produtos de dados para diferentes consumidores.
- Estudar compartilhamento entre contas AWS.
- Estudar soberania e interoperabilidade de dados.
- Introduzir conceitos de Eclipse Dataspace Components.

Consumidores:

- Operadores de transporte.
- Fabricantes de veículos.
- Prefeituras.
- Empresas de manutenção.
- Fornecedores de energia.
- Universidades e centros de pesquisa.

Diferenciar um Data Lake centralizado de um Data Space federado.

Caso não existam múltiplas contas AWS disponíveis, simular os participantes com identidades e permissões distintas, documentando as limitações.

Critério de aceitação: acesso governado aos produtos de dados, com testes positivos e negativos de autorização.

## LAB 12 — Produção, observabilidade e Infrastructure as Code

Objetivos:

- Implementar monitoramento com CloudWatch.
- Criar métricas e alarmes.
- Implementar logs estruturados.
- Monitorar falhas e latência do pipeline.
- Implementar testes de integração.
- Implementar testes de qualidade dos dados.
- Revisar segurança e permissões IAM.
- Avaliar desempenho e custos.
- Migrar recursos selecionados para Terraform.
- Implementar CI/CD com GitHub Actions.
- Documentar procedimentos de implantação e recuperação.
- Criar scripts seguros de limpeza dos recursos.
- Elaborar documentação final do projeto.

Critério de aceitação: plataforma documentada, reproduzível, monitorável e com evidências dos testes executados.
