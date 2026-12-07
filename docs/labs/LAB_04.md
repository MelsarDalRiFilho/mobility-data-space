# LAB 04 — Amazon Data Firehose

## Objetivo e contrato

Entregar telemetria MQTT dos dois veículos do LAB 03 ao bucket do LAB 01, reconciliar as mensagens publicadas com os objetos e observar a entrega. O fluxo reaproveita as identidades X.509 dos veículos em Ohio.

```mermaid
flowchart LR
    SIM[Simulador] -->|MQTT 5 com mTLS e QoS 1| IOT[IoT Rule]
    IOT -->|Direct PUT com LF| FH[Data Firehose]
    FH -->|NDJSON em GZIP| BR[S3 Bronze]
    IOT -->|Falha de ação| ERR[S3 errors/iot/lab04]
    FH -.->|Falha de entrega| CW[CloudWatch Logs]
```

O envelope Bronze v1 contém `mqtt_topic`, `topic_operator_id`, `topic_vehicle_id`, `ingestion_time` e `payload`. O timestamp de ingestão é um inteiro positivo em milissegundos Unix. O `payload` observa o schema de telemetria do LAB 02 e retém `event_time`. A comparação é semântica, incluindo valores nulos e a distinção entre booleanos e números, e a formatação JSON pode mudar no IoT SQL. Usa-se `decode(encode(*, 'base64'), 'base64')` para selecionar o objeto inteiro. Cada mensagem gera um registro terminado por LF, configurado na ação IoT. [IoT SQL e payload inteiro](https://docs.aws.amazon.com/iot/latest/developerguide/binary-payloads.html) · [Ação Firehose](https://docs.aws.amazon.com/iot/latest/developerguide/kinesis-firehose-rule-action.html)

O destino usa GZIP, SSE-S3 do bucket e buffering de 1 MiB ou 60 segundos como indicação de entrega. O prefixo é `bronze/telemetry/arrival_date=YYYY-MM-DD/hour=HH/` em UTC. A hora do objeto reflete a chegada do registro mais antigo no Firehose. O prefixo de falhas próprias do Firehose é `errors/firehose/lab04/`. A ação de erro da regra grava em `errors/iot/lab04/` quando falha o envio ao stream. Se o próprio S3 estiver inacessível, investigar pelos logs de entrega e pelo estado do stream. Uma regra não acionada, um filtro rejeitado ou um erro anterior à execução da ação pode exigir diagnóstico no IoT Core. [Prefixos](https://docs.aws.amazon.com/firehose/latest/dev/s3-prefixes.html) · [Ação de erro](https://docs.aws.amazon.com/iot/latest/developerguide/rule-error-handling.html)

## Aceite

- Seis IDs de telemetria de origem chegam ao S3 com seus campos e metadados de tópico intactos. A publicação duplicada aparece pelo menos duas vezes, e cópias adicionais são contabilizadas. A mensagem em `events` recebe PUBACK do broker e seu ID fica ausente do Bronze de telemetria.
- Cada objeto do stream usado no ensaio tem SSE-S3 e descomprime em NDJSON UTF-8 com linhas completas. A evidência inclui objetos, contagens, IDs e latência observada entre publicação e gravação.
- Consultar `IncomingRecords`, `DeliveryToS3.Success` e o log de destino. Uma consulta sem amostras no intervalo pode refletir atraso de publicação ou ausência de falhas. A reconciliação em S3 confirma a entrega. [Métricas](https://docs.aws.amazon.com/firehose/latest/dev/monitoring-with-cloudwatch-metrics.html) · [Logs](https://docs.aws.amazon.com/firehose/latest/dev/monitoring-with-cloudwatch-logs.html)

## Custo e escopo

Estimativa de menos de US$ 0,01 por ensaio em Ohio, com até 200 mensagens, até 1 MiB de objetos e até 1 MiB de logs. Firehose arredonda cada registro Direct PUT a múltiplos de 5 KB. IoT cobra por mensagens, regras e ações. O ensaio usa métricas do serviço e um grupo de logs com retenção de sete dias. O cenário supõe tráfego de bancada e exclui cobranças de trilhas e controles preexistentes da conta. [Firehose](https://aws.amazon.com/firehose/pricing/) · [IoT Core](https://aws.amazon.com/iot-core/pricing/) · [S3](https://aws.amazon.com/s3/pricing/) · [CloudWatch](https://aws.amazon.com/cloudwatch/pricing/)

O particionamento dinâmico pode agrupar por chaves JSON como operador e cria buffers por partição. Isso pode aumentar a quantidade de objetos pequenos neste volume. A transformação Lambda introduz processamento em lote, permissões e tratamento de falhas adicionais. O exercício usa o prefixo de chegada e preserva o payload original para validação no consumo. [Particionamento dinâmico](https://docs.aws.amazon.com/firehose/latest/dev/dynamic-partitioning.html) · [Transformações](https://docs.aws.amazon.com/firehose/latest/dev/data-transformation.html)

## Execução

Execute na raiz do repositório com AWS CLI v2, Python 3.10+, GNU Make e a CA raiz da sessão TLS do AWS IoT já usada no LAB 03. `LAB03_STATE` aponta para o diretório privado de uma execução concluída, `MOBILITY_DATA_LAKE_BUCKET` para o bucket do LAB 01 e `IOT_CA_FILE` para a CA pública. Escolha um identificador novo com 6 a 16 letras minúsculas ou dígitos.

```bash
make lab04-setup
make lab04-test
export AWS_PROFILE=mobility-lab AWS_REGION=us-east-2
export PYTHONPATH=simulator/src
: "${LAB03_STATE:?Informe o inventário privado concluído do LAB 03}"
: "${MOBILITY_DATA_LAKE_BUCKET:?Informe o bucket provisionado no LAB 01}"
: "${IOT_CA_FILE:?Informe o arquivo da CA raiz AWS IoT ATS}"
lab04_args=(--source "$LAB03_STATE" --bucket "$MOBILITY_DATA_LAKE_BUCKET" --run-id teste04)

.venv/bin/python -m mobility_simulator.firehose_lab plan "${lab04_args[@]}"
.venv/bin/python -m mobility_simulator.firehose_lab provision "${lab04_args[@]}" --execute
.venv/bin/python -m mobility_simulator.firehose_lab verify "${lab04_args[@]}" --ca "$IOT_CA_FILE" --execute
```

O plano é local. A partir de `provision`, executar mediante autorização específica. O STS compara a conta completa com o inventário do Lab 03 e confirma a identidade temporária. As verificações AWS incluem localização, proprietário, criptografia, acesso público do bucket, endpoint ATS, certificados ativos e associações exclusivas dos Things.

O operador precisa das permissões de leitura do inventário e de criação e configuração dos dois papéis IAM, do log group e log stream, do delivery stream e da regra IoT. Restrinja `iam:PassRole` aos dois papéis gerados e aos respectivos serviços. A regra é criada desativada. `verify` habilita apenas essa regra e tenta desativá-la mesmo se a publicação ou a reconciliação falhar. O papel IoT tem confiança limitada à regra e à conta. O papel Firehose exige o identificador externo da conta conforme o exemplo oficial da AWS. [Confiança IoT](https://docs.aws.amazon.com/iot/latest/developerguide/iot-create-role.html) · [Confiança Firehose](https://docs.aws.amazon.com/AmazonCloudWatch/latest/logs/CreateFirehoseStream.html)

## Evidência e diagnóstico

O diretório ignorado `.certificates/lab04/<run_id>/` guarda o plano e as respostas de criação. Cada execução de verificação grava o manifesto de origem, os PUBACKs, os objetos GZIP, o resultado de reconciliação, a configuração da regra desativada e as consultas CloudWatch. Os testes locais usam pytest e ficam em `tests/test_lab04.py`. O código de provisionamento e validação está em `simulator/src/mobility_simulator/firehose_*.py`.

- Se falhar uma criação, verifique as respostas privadas e o recurso com `get-role`, `describe-delivery-stream`, `get-topic-rule` ou `describe-log-groups`, conforme a etapa. O provisionamento para em colisões ou em respostas ambíguas. Reconciliar os recursos antes de tentar uma nova execução.
- Se os PUBACKs existirem e o S3 continuar vazio, examine a janela de buffering, `IncomingRecords`, `DeliveryToS3.Success`, `DestinationDelivery` e o prefixo da ação de erro. Se o MQTT falhar antes do PUBACK, confira a porta 8883, a resolução do ATS, a CA e o certificado.
- Se a desativação ficar inconclusiva, confirme a regra pelo nome do plano e use `aws iot disable-topic-rule --rule-name "$rule_name" --profile mobility-lab --region us-east-2` para cessar novas ações. Aguarde o stream drenar o buffer. Com autorização própria, remova regra, stream, funções e grupo de logs do Lab 04 na ordem de dependências e confira os objetos individualmente antes de qualquer remoção. Preserve o bucket e os recursos do LAB 03.

## Perguntas de revisão

1. O que um PUBACK comprova e qual evidência confirma a entrega ao S3?
2. Em que ponto o delimitador entra e o que aconteceria se dois componentes adicionassem LF?
3. Como distinguir o tempo de evento, o de ingestão IoT e a hora usada no prefixo S3?
