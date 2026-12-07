# Custos e segurança AWS

## Conta, região e permissões

`mobility-lab` em `us-east-2` (Ohio) é o perfil e a região do projeto. Confirme perfil, região, conta esperada e identidade não root antes de qualquer alteração. Use credenciais temporárias pelo mecanismo autorizado já adotado na conta. Mantenha chaves, tokens e certificados privados fora do Git, do chat, de logs e de evidências compartilhadas. [Endpoints S3 em Ohio](https://docs.aws.amazon.com/general/latest/gr/s3.html)

Use permissões de menor privilégio por função. O operador do LAB 01 administra somente o bucket do laboratório e seu objeto de teste. As funções de serviço dos próximos laboratórios devem separar IoT → Firehose, Firehose → S3, Glue, Athena e consumidores. Vincule origem e conta nas políticas de confiança onde o serviço fornece essas chaves e limite o acesso a prefixos e recursos específicos. No S3 use Block Public Access, Bucket owner enforced, SSE-S3 no primeiro laboratório e TLS. Confirme se a conta exige política que negue HTTP para todos os clientes e planeje essa alteração antes de expor o bucket a outros fluxos. [Boas práticas S3](https://docs.aws.amazon.com/AmazonS3/latest/userguide/security-best-practices.html) · [IAM e confused deputy](https://docs.aws.amazon.com/IAM/latest/UserGuide/confused-deputy.html)

Proposta de nome `mobility-data-space-lab-<region>-<suffix>`, em minúsculas e com sufixo aleatório para o namespace compartilhado do S3. Tags propostas `project=mobility-data-space`, `environment=lab`, `managed-by=aws-cli`, `lab=01`. Registre o bucket, região e proprietário esperado em evidência apropriada e acompanhe a ativação separada da tag de alocação de custos caso ela seja autorizada.

## Estimativa LAB 01

Em `us-east-2`, o teste foi estimado em **menos de US$ 0,01**, antes de impostos e créditos. O cenário usa S3 Standard, um objeto de até 1 MiB por até 30 dias, até 20 requisições equivalentes a PUT/LIST e até 20 GET/HEAD. Pelas tarifas de referência de US$ 0,023 por GB-mês, US$ 0,005 por mil PUT/LIST e US$ 0,0004 por mil GET, o subtotal de armazenamento e requisições fica abaixo de US$ 0,0002. O cenário inclui um download pequeno e exclui cobranças separadas de trilhas ou controles da conta. [Preços S3](https://aws.amazon.com/s3/pricing/) · [Exemplo de cálculo em Ohio](https://github.com/aws-solutions-library-samples/aws-insurancelake-etl/blob/main/README.md#sample-cost-table)

A referência mensal é US$ 10. Propor alertas de custo real em US$ 5 e US$ 8 e de previsão em US$ 10, se houver histórico suficiente para previsão. AWS Budgets informa desvios com atraso de faturamento e pode haver consumo adicional após o limite. A criação do orçamento, a escolha dos destinatários e a ativação de tags de custo dependem de aprovação. [AWS Budgets](https://docs.aws.amazon.com/cost-management/latest/userguide/budgets-managing-costs.html)

## Controle por fase

- Nos laboratórios de ingestão, usar poucos veículos, duração e frequência limitadas. Estimar mensagens IoT, ações, bytes faturáveis do Firehose, frequência de gravações S3 e logs.
- Para Glue, dimensionar crawlers e jobs por execução e medir duração. No Athena, definir limite de bytes por consulta, registrar bytes processados e comparar JSON com Parquet.
- Para Kinesis, estimar o modo de capacidade escolhido, o volume de leitura, retenção, fan-out e duração do teste. Aprovar antes de ligar o stream.
- Planejar retenção para Bronze, quarentena, resultados Athena e logs. Documentar custos adicionais de KMS, versões de objetos, snapshots Iceberg e serviços de observabilidade quando introduzidos.
- Registrar uso, estimativa, custo observado e recursos criados em cada laboratório. Definir a limpeza previamente. Excluir somente os recursos criados no laboratório e somente após autorização explícita.
