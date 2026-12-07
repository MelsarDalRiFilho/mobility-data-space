# LAB 10 — Processamento incremental, orquestração e streaming

O ensaio usa um prefixo próprio sobre os dados sintéticos. A unidade de entrada é um manifesto identificado pelo SHA-256 dos bytes publicados. A unidade de recomputação é a partição UTC de evento. A saída promovida é um único checkpoint S3 que referencia as versões imutáveis de Silver e dos dois fatos Gold. Os cadastros são fixos durante a bancada.

```mermaid
flowchart LR
    M[Manifesto imutável] --> EB[EventBridge]
    EB --> SF[Step Functions Standard]
    SF --> L[Lambda · planejar e promover]
    SF --> G[Glue · Silver e fatos Gold]
    G --> S[Parquet por tentativa]
    S --> L
    L --> CP[Checkpoint condicional S3]
    SF --> SNS[SNS · falhas]
    SNS --> Q[SQS · evidência]
    K[Kinesis] --> FH[Firehose]
    K --> C[Consumidor Lambda]
```

## Contrato e critérios de aceitação

- As referências do manifesto fixam chave, tamanho, SHA-256 e data UTC dos objetos de telemetria. O plano acrescenta a entrada às referências históricas de cada data afetada. O job normaliza, deduplica e recalcula a Silver e os fatos frota e rota a partir dessas referências. O checkpoint conserva as referências físicas das outras datas. O limite da bancada é 32 datas e 32 lotes, com no máximo 5 MiB e 2.000 entregas reprocessadas por job.
- A identidade do lote é seu SHA-256. Uma promoção grava o checkpoint somente se a revisão anterior ainda for a mesma. A repetição de um manifesto publicado termina sem job adicional. A concorrência entre manifestos distintos exige novo planejamento se a promoção ficar obsoleta. Um mesmo ID com datas UTC incompatíveis é erro de contrato na bancada. Conflitos de payload no mesmo dia seguem a quarentena Silver.
- O lote base contém os sete envelopes do LAB 04 e um evento de uma segunda data. O delta contém uma retransmissão e um novo evento entre duas observações anteriores do ônibus diesel. A primeira data passa de seis para sete linhas Silver e a segunda mantém sua saída. No fato diário do diesel, a média amostral passa de 36 para 31,5 km/h e a distância observada permanece 0,2000 km.
- O Glue grava e relê as saídas antes de produzir o relatório de tentativa. Uma falha simulada antes da promoção deixa o checkpoint anterior ativo e envia um aviso ao SNS, verificado em SQS. A retomada reutiliza a mesma tentativa validada e publica uma única revisão.
- A comparação reproduz os dez envelopes em Direct PUT e em Kinesis → Firehose. Reconcilia o conteúdo e as multiplicidades de ambas as entregas S3, o consumidor Lambda e um replay independente a partir da retenção de Kinesis. Mede o tempo entre envio e disponibilidade em S3 e registra bytes, registros e premissas de custo. A medição começa na entrada dos streams.

O checkpoint por manifesto controla descoberta e publicação nesta bancada. Para fontes S3 lidas por um DynamicFrame com contexto estável, Glue Job Bookmarks podem selecionar objetos via data de modificação. A saída precisa de uma estratégia própria de idempotência e reprocessamento. [Glue Job Bookmarks](https://docs.aws.amazon.com/glue/latest/dg/monitor-continuations.html)

## Execução

Na raiz, use Python 3.10+, Java 11 ou 17, GNU Make e AWS CLI v2. O código fica em `pipelines/incremental/`, a orquestração e as chamadas AWS em `infra/orchestration/` e os testes pytest em `tests/test_lab10.py`. O empacotamento reutiliza os wheels Python 3.11 do LAB 08. Os testes Spark locais usam sockets de loopback entre Python e JVM.

```bash
set -euo pipefail
umask 077
make lab10-setup
make lab10-test
: "${LAB08_STATE:?Informe o diretório privado da execução validada do LAB 08}"
: "${LAB05_MANIFEST:?Informe o manifest.json privado do LAB 05}"
: "${LAB04_TELEMETRY:?Informe o bronze-1.ndjson.gz reconciliado no LAB 04}"
lab10_state=.certificates/lab10/example10
lab10_wheels=.certificates/lab08/glue-wheels
.venv/bin/python -m pip download --only-binary=:all: --platform manylinux2014_x86_64 \
  --python-version 311 --dest "$lab10_wheels" -r pipelines/silver/requirements-glue.txt

export PYTHONPATH=simulator/src
.venv/bin/python -m infra.orchestration.lab10 --state "$lab10_state" plan --run-id example10 \
  --silver-state "$LAB08_STATE" --bronze-manifest "$LAB05_MANIFEST" \
  --telemetry "$LAB04_TELEMETRY" --wheels "$lab10_wheels"
.venv/bin/python -m infra.orchestration.lab10 --state "$lab10_state" provision --execute
.venv/bin/python -m infra.orchestration.lab10 --state "$lab10_state" orchestrate --execute
.venv/bin/python -m infra.orchestration.lab10 --state "$lab10_state" stream --execute
```

O provisionamento usa AWS CLI v2, perfil `mobility-lab`, região Ohio e a conta do inventário confirmado por STS. O operador precisa provisionar e passar as funções IAM limitadas ao ensaio. O Glue tem dois workers G.1X, timeout de cinco minutos e execução concorrente máxima de um. O EventBridge recebe um evento por manifesto pronto. O Step Functions Standard usa a integração síncrona do Glue e passa referências S3 no estado. A publicação condicional é realizada pela Lambda de controle. O Kinesis usa um shard provisionado, retenção de 24 horas e SSE-KMS com a chave gerenciada da AWS. [Integração Step Functions com Glue](https://docs.aws.amazon.com/step-functions/latest/dg/connect-glue.html) · [Lambda com Kinesis](https://docs.aws.amazon.com/lambda/latest/dg/with-kinesis.html)

A saída corrente é o manifesto de checkpoint. Cada entrada referencia os arquivos Parquet da tentativa que produziu a data, inclusive quando várias datas foram publicadas juntas. O `batch_id` dos registros desse ensaio é o hash do manifesto que produziu a versão corrente da data. Use as referências do checkpoint para ler a versão corrente.

## Diagnóstico, custo e limpeza

Repita `orchestrate` ou `stream` com o mesmo estado para retomar a observação de uma submissão já registrada. Os recibos, históricos, relatórios Parquet e evidências de consumo ficam em `.certificates/lab10/`. Em caso de falha do Glue, consulte o histórico da máquina, os logs do job e o relatório da tentativa. Em caso de entrega parcial, confira os recibos de publicação e os prefixos S3 de erro e dados. O aviso de falha é interno ao laboratório e fica disponível na fila dedicada.

Dois jobs Glue de até cinco minutos, um shard por uma hora e as operações auxiliares foram estimados em cerca de US$ 0,17. O shard custa US$ 0,015/h enquanto provisionado. Para uma limpeza autorizada, confirme a entrega e preserve as evidências, depois trate o mapeamento Lambda, streams Firehose, shard Kinesis, regra e barramento, workflow, notificação, fila, job, funções IAM e prefixos do LAB 10. [Estimativa](../AWS_COST_SECURITY.md#estimativa-lab-10)

## Perguntas de revisão

1. Por que manter o manifesto e o checkpoint separados?
2. Como uma atualização atrasada altera apenas a partição afetada?
3. Qual a diferença entre confirmar uma entrega Firehose no S3 e obter um registro novamente pelo Kinesis?
