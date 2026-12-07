# Custos e segurança AWS

## Conta, região e permissões

`mobility-lab` em `us-east-2` (Ohio) é o perfil e a região do projeto. Confirme perfil, região, conta esperada e identidade não root antes de qualquer alteração. Use credenciais temporárias pelo mecanismo autorizado já adotado na conta. Mantenha chaves, tokens e certificados privados fora do Git, do chat, de logs e de evidências compartilhadas. [Endpoints S3 em Ohio](https://docs.aws.amazon.com/general/latest/gr/s3.html)

Use permissões de menor privilégio por função. O operador do LAB 01 administra somente o bucket do laboratório e seu objeto de teste. As funções de serviço dos próximos laboratórios devem separar IoT → Firehose, Firehose → S3, Glue, Athena e consumidores. Vincule origem e conta nas políticas de confiança onde o serviço fornece essas chaves e limite o acesso a prefixos e recursos específicos. No S3 use Block Public Access, Bucket owner enforced, SSE-S3 no primeiro laboratório e TLS. Confirme se a conta exige política que negue HTTP para todos os clientes e planeje essa alteração antes de expor o bucket a outros fluxos. [Boas práticas S3](https://docs.aws.amazon.com/AmazonS3/latest/userguide/security-best-practices.html) · [IAM e confused deputy](https://docs.aws.amazon.com/IAM/latest/UserGuide/confused-deputy.html)

Proposta de nome `mobility-data-space-lab-<region>-<suffix>`, em minúsculas e com sufixo aleatório para o namespace compartilhado do S3. Tags propostas `project=mobility-data-space`, `environment=lab`, `managed-by=aws-cli`, `lab=01`. Registre o bucket, região e proprietário esperado em evidência apropriada e acompanhe a ativação separada da tag de alocação de custos caso ela seja autorizada.

## Estimativa LAB 01

Em `us-east-2`, o teste foi estimado em **menos de US$ 0,01**, antes de impostos e créditos. O cenário usa S3 Standard, um objeto de até 1 MiB por até 30 dias, até 20 requisições equivalentes a PUT/LIST e até 20 GET/HEAD. Pelas tarifas de referência de US$ 0,023 por GB-mês, US$ 0,005 por mil PUT/LIST e US$ 0,0004 por mil GET, o subtotal de armazenamento e requisições fica abaixo de US$ 0,0002. O cenário inclui um download pequeno e exclui cobranças separadas de trilhas ou controles da conta. [Preços S3](https://aws.amazon.com/s3/pricing/) · [Exemplo de cálculo em Ohio](https://github.com/aws-solutions-library-samples/aws-insurancelake-etl/blob/main/README.md#sample-cost-table)

A referência mensal é US$ 10. Propor alertas de custo real em US$ 5 e US$ 8 e de previsão em US$ 10, se houver histórico suficiente para previsão. AWS Budgets informa desvios com atraso de faturamento e pode haver consumo adicional após o limite. A criação do orçamento, a escolha dos destinatários e a ativação de tags de custo dependem de aprovação. [AWS Budgets](https://docs.aws.amazon.com/cost-management/latest/userguide/budgets-managing-costs.html)

## Estimativa LAB 03

Em Ohio (`us-east-2`), estime **menos de US$ 0,01** antes de créditos e impostos para uma execução de bancada. O cenário padrão publica 12 registros. A margem do orçamento usa até 500 unidades faturáveis de mensagens, 150 minutos de conexão e 100 operações de registro ou Shadow. As tarifas públicas regionais são US$ 1,00 por milhão de unidades de mensagens no primeiro patamar, US$ 0,08 por milhão de minutos e US$ 1,25 por milhão de operações. O subtotal com essas premissas é US$ 0,000637. A cobrança conta publicações e entregas em unidades de tamanho aplicáveis e pode variar com o número de assinantes. O exercício usa apenas IoT Core e o valor observado será registrado após a execução. [Catálogo público da AWS para Ohio](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AWSIoT/current/us-east-2/index.json) · [Medição do IoT Core](https://aws.amazon.com/iot-core/pricing/)

## Estimativa LAB 04

Em Ohio (`us-east-2`), estime **menos de US$ 0,01** por ensaio, antes de créditos e impostos. A margem considera até 200 mensagens e até duas unidades de 5 KB de Firehose por mensagem a US$ 0,029/GB. O Rules Engine cobra US$ 0,15 por milhão de regras avaliadas e US$ 0,15 por milhão de ações cobradas, além do tráfego MQTT. Considere até 40 requisições PUT/LIST, 20 GET/HEAD, 1 MiB de dados em S3 Standard por até 30 dias e 1 MiB de logs com sete dias de retenção. O ensaio consulta métricas nativas do stream. [Catálogo Firehose para Ohio](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonKinesisFirehose/current/us-east-2/index.json) · [Catálogo IoT para Ohio](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AWSIoT/current/us-east-2/index.json) · [S3](https://aws.amazon.com/s3/pricing/) · [CloudWatch](https://aws.amazon.com/cloudwatch/pricing/)

## Estimativa LAB 05

O catálogo regional de Ohio indica US$ 0,023 por GB-mês em S3 Standard no primeiro patamar, US$ 0,005 por mil PUT/LIST e US$ 0,0004 por mil GET/HEAD. Com até 5 MiB por 30 dias, 50 PUT/LIST e 50 GET/HEAD, o subtotal de armazenamento e requisições fica abaixo de US$ 0,0004. A estimativa de bancada é **menos de US$ 0,01**, incluindo a releitura de poucos KiB e antes de impostos e créditos. Cobranças de trilhas ou controles preexistentes da conta ficam fora da estimativa. A preparação local custa US$ 0. [Catálogo S3 para Ohio](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonS3/current/us-east-2/index.json) · [Preços S3](https://aws.amazon.com/s3/pricing/)

## Estimativa LAB 06

O catálogo regional do Glue em Ohio publica US$ 0,44 por DPU-hora para crawler. A AWS cobra pelo tempo de execução com mínimo de dez minutos. Para uma execução de até dez minutos com 2 DPUs, o subtotal é US$ 0,1467, antes de impostos e créditos. O catálogo tem franquias mensais de um milhão de objetos e um milhão de acessos. O ensaio também pode gerar requisições S3 e logs CloudWatch. A etapa local custa US$ 0. [Catálogo Glue para Ohio](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AWSGlue/current/us-east-2/index.json) · [Preços do Glue](https://aws.amazon.com/glue/pricing/) · [Cobrança mínima](https://aws.amazon.com/glue/faqs/)

## Estimativa LAB 07

O catálogo regional do Athena em Ohio publica US$ 5 por TB lido. O Athena arredonda os bytes e aplica mínimo de 10 MB por consulta que lê dados. O workgroup define limite de 10 MiB por consulta. Com até 12 instruções e resultados de poucos KiB, a estimativa fica abaixo de **US$ 0,01**, antes de impostos e créditos, incluindo pequeno volume de operações S3 e excluindo cobranças específicas de controles preexistentes da conta. A etapa local custa US$ 0. [Catálogo Athena para Ohio](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonAthena/current/us-east-2/index.json) · [Preços Athena](https://aws.amazon.com/athena/pricing/)

## Controle por fase

- Nos laboratórios de ingestão, usar poucos veículos, duração e frequência limitadas. Estimar mensagens IoT, ações, bytes faturáveis do Firehose, frequência de gravações S3 e logs.
- Para Glue, dimensionar crawlers e jobs por execução e medir duração. No Athena, definir limite de bytes por consulta, registrar bytes processados e comparar JSON com Parquet.
- Para Kinesis, estimar o modo de capacidade escolhido, o volume de leitura, retenção, fan-out e duração do teste. Aprovar antes de ligar o stream.
- Planejar retenção para Bronze, quarentena, resultados Athena e logs. Documentar custos adicionais de KMS, versões de objetos, snapshots Iceberg e serviços de observabilidade quando introduzidos.
- Registrar uso, estimativa, custo observado e recursos criados em cada laboratório. Definir a limpeza previamente. Excluir somente os recursos criados no laboratório e somente após autorização explícita.

## Estimativa LAB 08

Em Ohio, a tarifa `USE2-ETL-DPU-Hour` para o Glue 5.0 Standard é de US$ 0,44 por DPU-hora, com mínimo faturável de um minuto. Dois workers G.1X por cinco minutos estimam **US$ 0,0733 de computação por tentativa**. S3 Standard, requisições, CloudWatch Logs e objetos ou acessos ao catálogo acrescentam consumo conforme o uso e as franquias da conta. A etapa local custa US$ 0 em serviços AWS. [Catálogo Glue para Ohio](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AWSGlue/current/us-east-2/index.json) · [Preços do Glue](https://aws.amazon.com/glue/pricing/)

## Estimativa LAB 09

Em Ohio, dois workers G.1X em Glue 5.0 Standard por cinco minutos a US$ 0,44 por DPU-hora totalizam **US$ 0,0733 por tentativa**. O trabalho é sob demanda. O Athena cobra US$ 5 por TB lido, sujeito à cobrança mínima de 10 MB para consultas que leem dados. O plano usa quatro instruções e prevê margem para até 12 consultas pequenas, abaixo de US$ 0,01. Inclua S3, catálogo e CloudWatch conforme o consumo. Os testes locais custam US$ 0 em serviços AWS. [Preços do Glue](https://aws.amazon.com/glue/pricing/) · [Preços Athena](https://aws.amazon.com/athena/pricing/)

## Estimativa LAB 10

Em Ohio, dois jobs Glue Standard de até cinco minutos com 2 DPUs somam US$ 0,1467 à tarifa de US$ 0,44 por DPU-hora. Um shard Kinesis provisionado custa US$ 0,015/h (`USE2-Storage-ShardHour`) e 10 unidades PUT de até 25 KB representam US$ 0,00000014. No Firehose, os registros são faturados com arredondamento de 5 KB, a US$ 0,029 por GB ingerido. Com dez registros por caminho e poucas transições Step Functions, invocações Lambda, eventos EventBridge, notificações SNS e requisições S3/SQS, a estimativa é de cerca de **US$ 0,17** para a janela de uma hora. O shard continua faturando após o ensaio até a limpeza autorizada. [Kinesis em Ohio](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonKinesis/current/us-east-2/index.json) · [Preços Firehose](https://aws.amazon.com/firehose/pricing/) · [Preços Glue](https://aws.amazon.com/glue/pricing/) · [Preços Step Functions](https://aws.amazon.com/step-functions/pricing/)

## Estimativa LAB 11

A bancada de Ohio usa Athena engine 3 sob demanda a US$ 5 por TB lido, com mínimo de 10 MB para consultas faturáveis. Até 40 consultas pequenas com 100 MiB de limite por consulta representam cerca de US$ 0,02 no Athena se cada consulta chegar ao limite planejado. Permissões Lake Formation são gratuitas. Incluindo armazenamento temporário, snapshots e requisições S3, mais o uso do Glue Data Catalog, a referência inicial é **menos de US$ 0,10** para a bancada. S3 e catálogo continuam cobrando conforme o uso e as franquias da conta enquanto os artefatos existirem. [Preços Athena](https://aws.amazon.com/athena/pricing/) · [Preços Lake Formation](https://aws.amazon.com/lake-formation/pricing/) · [Preços S3](https://aws.amazon.com/s3/pricing/) · [Preços Glue](https://aws.amazon.com/glue/pricing/)

## Estimativa LAB 12

Dois jobs Glue de até cinco minutos com 2 DPUs custam até US$ 0,1467 em computação à tarifa de US$ 0,44 por DPU-hora. A referência para 24 horas, com três alarmes padrão, duas métricas customizadas e pequeno volume de logs e requisições, é **até US$ 0,25** para o ensaio. Para um mês contínuo, métricas e alarmes somam aproximadamente US$ 0,90, além de logs e consultas. O escopo inclui as novas operações do Lab 12 e considera retenção de sete dias nos grupos Terraform. [Preços CloudWatch](https://aws.amazon.com/cloudwatch/pricing/) · [Preços Glue](https://aws.amazon.com/glue/pricing/)
