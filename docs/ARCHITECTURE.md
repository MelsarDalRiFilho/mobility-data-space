# Arquitetura

```mermaid
flowchart LR
    SIM["Simulador Python"] -->|MQTT sobre TLS com X.509| IOT["AWS IoT Core"]
    IOT --> RULE["IoT Rules Engine"]
    RULE --> FH["Amazon Data Firehose · Direct PUT"]
    FH --> BR["S3 Bronze · NDJSON/GZIP"]
    BR --> ETL["AWS Glue ETL · PySpark"]
    ETL --> SI["S3 Silver · Parquet"]
    ETL --> Q["S3 Quarentena"]
    SI --> SQL["AWS Glue ETL · Spark SQL"]
    SQL --> GO["S3 Gold · Parquet"]
    BR -.-> CR["Glue Crawlers"]
    SI -.-> CR
    GO -.-> CR
    CR --> GC["AWS Glue Data Catalog"]
    ETL -.-> GC
    SQL -.-> GC
    GO --> AT["Amazon Athena"]
    GC -.-> AT
    AT --> DP["Produtos de dados e aplicações"]
```

## Identidade e ingestão

Cada veículo recebe um Thing e uma identidade X.509. Restringir `iot:Connect` ao client ID do Thing com o certificado anexado e `iot:Publish` aos quatro tópicos autorizados para seu operador e veículo. Um assinante de teste recebe permissões próprias de `Subscribe` e `Receive`. A regra extrai operador e veículo do tópico autorizado e carimba o tempo de ingestão observado pelo Rules Engine. Os valores declarados no payload servem para validação contra o tópico. Testar também tentativa de publicar em nome de outro veículo ou operador. [Políticas de Thing](https://docs.aws.amazon.com/iot/latest/developerguide/thing-policy-variables.html) · [Funções IoT SQL](https://docs.aws.amazon.com/iot/latest/developerguide/iot-sql-functions.html)

O LAB 03 exercita o transporte MQTT 5 com TLS mútuo, QoS 1 e políticas por certificado. A sessão de verificação compara tópico e mensagem recebida e registra os códigos de autorização enviados pelo broker. [ADR 0002](decisions/0002-iot-mqtt-identity.md) · [Roteiro do LAB 03](labs/LAB_03.md)

No LAB 04, começar com uma regra e um delivery stream para telemetria. Replicar a rota por família quando necessário ou avaliar particionamento dinâmico para compartilhar o stream. Configurar o delimitador de linha uma vez na ação IoT para Direct PUT, e validar o NDJSON após descompressão. O Bronze preserva os campos originais em um objeto `payload` dentro de um envelope de ingestão. Verificar no LAB 04 a fidelidade semântica da seleção IoT SQL; preservação byte a byte exigiria um percurso explícito para payload bruto. JSON malformado e falha de entrega exigem tratamento próprio, pois podem falhar antes de chegar ao ETL. [Ação Firehose](https://docs.aws.amazon.com/iot/latest/developerguide/kinesis-firehose-rule-action.html)

## Camadas e caminhos

| Área | Prefixos |
| --- | --- |
| Bronze | `bronze/telemetry/`, `bronze/events/`, `bronze/battery/`, `bronze/diagnostics/`, `bronze/maintenance/`, `bronze/registry/`, `bronze/gtfs/` |
| Silver | `silver/vehicle_telemetry/`, `silver/vehicle_events/`, `silver/battery_telemetry/`, `silver/maintenance_orders/`, `silver/dim_vehicle/`, `silver/dim_operator/`, `silver/dim_route/` |
| Gold | `gold/fleet_daily_kpi/`, `gold/energy_efficiency/`, `gold/maintenance_kpi/`, `gold/vehicle_health/`, `gold/route_performance/` |
| Auxiliares | `quarantine/`, `errors/`, `scripts/`, `reference/`, `athena-results/` |

**Bronze.** JSON por linha em GZIP, sem descartar duplicatas. Usar partições horárias UTC de chegada do Firehose (`arrival_date=YYYY-MM-DD/hour=HH/`), determinadas pelo registro mais antigo do objeto. Os registros guardam seu próprio `ingestion_time` e `event_time`. Guardar cadastros CSV por dataset e GTFS Schedule ZIP por feed, ambos por data UTC de ingestão e lote. Publicar em `reference/bronze-manifests/` o manifesto com as chaves e hashes de todos os objetos do lote para reprocessamento. O LAB 05 mantém os dados em S3 Standard e registra uma regra de lifecycle desativada, limitada a artefatos descartáveis em `lab-tests/05/`. [Prefixos customizados do Firehose](https://docs.aws.amazon.com/firehose/latest/dev/s3-prefixes.html) · [ADR 0003](decisions/0003-bronze-batch-and-replay.md)

O LAB 06 registra tabelas externas da telemetria e dos três cadastros no banco Glue por contrato, com partições derivadas do manifesto Bronze. O crawler de telemetria grava no banco de descoberta para comparar schema e partições. [Roteiro do LAB 06](labs/LAB_06.md) · [ADR 0004](decisions/0004-bronze-catalog-contract.md)

**Silver.** Normalizar schemas, tipar e validar campos, tratar ausências conforme o contrato, enriquecer com cadastros, reconciliar fora de ordem por tempo do evento e deduplicar por `event_id`. Se o mesmo ID trouxer conteúdo distinto, separar o conflito em quarentena e preservar a origem para inspeção. Produzir Parquet particionado inicialmente por data UTC do evento, avaliar compactação e redimensionamento de partições a partir das consultas. Definir janela de atraso e reprocessamento nos LABs 08 e 10. As falhas de infraestrutura ficam em `errors/` e os registros processáveis rejeitados em `quarantine/`.

O LAB 08 processa um manifesto Bronze por execução. O pipeline compõe a telemetria Silver e os rejeitados por contrato, grava Parquet Snappy por data UTC do evento e registra as partições após a reconciliação. O processamento incremental fica para o LAB 10. [Roteiro do LAB 08](labs/LAB_08.md) · [ADR 0006](decisions/0006-silver-manifest-batch.md)

**Gold.** Usar Spark SQL, fatos e dimensões onde aplicável. Catalogar e consultar pelo Athena usando workgroup com resultado dedicado. Documentar fórmula, unidade, granularidade e dados mínimos para cada indicador antes de publicá-lo. Disponibilidade e MTBF dependem de intervalos de operação e falha. MTTR exige timestamps da abertura/recuperação pertinentes. Custo/km exige preços e custos atribuíveis, e ocupação percentual exige capacidade de referência. Conceitos de Iceberg e governança entram no LAB 11.

O LAB 09 usa Spark SQL e PySpark para publicar fatos de veículo e rota e dimensões observadas no lote Silver. A visão Athena agrega medidas pelo denominador e expõe os indicadores por operador e rota. [Roteiro do LAB 09](labs/LAB_09.md) · [ADR 0007](decisions/0007-gold-observed-metrics.md)

O LAB 07 usa um workgroup Athena com limite por consulta e resultados SSE-S3. O banco de exercício registra uma tabela externa JSON e uma tabela CTAS Parquet sobre a projeção da amostra. As consultas analíticas usam o banco Bronze por contrato. [Roteiro do LAB 07](labs/LAB_07.md) · [ADR 0005](decisions/0005-athena-bronze-experiment.md)

## Evolução de streaming

```mermaid
flowchart LR
    IOT["IoT Rules Engine"] --> KDS["Kinesis Data Streams"]
    KDS --> FH["Amazon Data Firehose"]
    FH --> S3["S3 Bronze"]
    KDS --> OPS["Alertas, anomalias e eventos críticos"]
    KDS --> APP["Consumidores e aplicações operacionais"]
```

| Aspecto | IoT Core → Firehose | IoT Core → Kinesis Data Streams → Firehose |
| --- | --- | --- |
| Uso | Entrega simples ao Data Lake no LAB 04 | Entrega ao Data Lake e consumidores independentes no LAB 10 |
| Reprocessamento | Releitura dos objetos Bronze; buffering antes da entrega | Leitura por posição dentro da retenção do stream e releitura de Bronze para histórico |
| Ordem e latência | Entrega em lotes; analytics trata atraso e duplicidade | Chave composta por operador/veículo mantém afinidade com shard; consumidores têm posições próprias e ainda tratam retries, atraso e duplicidade |
| Custo e operação | Ingestão Firehose, arredondamento de registros conforme a modalidade, S3 e observabilidade | Acrescenta capacidade ou volume do Kinesis, retenção, leitura/fan-out conforme modo, métricas e operação dos consumidores, além de Firehose e S3 |

Medir no LAB 10 a latência observada, a integridade de cada caminho e o custo para o mesmo lote de mensagens, com as tarifas da região. O stream com origem Kinesis tem configuração e percurso de entrega próprios. [Amazon Data Firehose](https://aws.amazon.com/firehose/pricing/) · [Kinesis Data Streams](https://aws.amazon.com/kinesis/data-streams/pricing/) · [Leitura de registros Kinesis](https://docs.aws.amazon.com/streams/latest/dev/queues-how-queues-work.html)

O LAB 10 usa um checkpoint S3 condicional para promover as partições Silver e os fatos Gold afetados por cada manifesto. EventBridge entrega o evento e Step Functions aguarda a recomputação Glue. O ensaio de ingestão mede Direct PUT e Kinesis → Firehose com os mesmos envelopes e um consumidor Lambda independente. [Roteiro do LAB 10](labs/LAB_10.md) · [ADR 0008](decisions/0008-incremental-snapshot.md)

## Governança

O Data Lake centralizado opera com dados sintéticos e controle sobre um catálogo e armazenamento comuns. O Mobility Data Space federado envolve participantes com autonomia, contratos, identidades e regras de compartilhamento. No LAB 11, avaliar Lake Formation, separação por operador, consumidores intercontas, Iceberg e interoperabilidade com conceitos de Eclipse Dataspace Components. Se houver uma só conta, simular as organizações com identidades distintas e documentar os limites do experimento.

O LAB 11 publica uma amostra Gold em tabelas Iceberg v2 no Glue Data Catalog. O produtor usa Athena engine 3 para gravar e verificar as versões. O Lake Formation governa as leituras por linha e coluna. Cada consumidor usa um papel temporário e um workgroup com área privada de resultados. [Roteiro do LAB 11](labs/LAB_11.md)

## Operação

O LAB 12 mede latência e falhas com as métricas nativas do Step Functions. O controlador publica logs JSON e métricas EMF da promoção do checkpoint em grupos com retenção de sete dias. O Terraform gerencia os alarmes e grupos dedicados. A adoção do workgroup do LAB 11 usa um estado privado próprio. [Roteiro do LAB 12](labs/LAB_12.md)
