# LAB 11 — Governança, Apache Iceberg e Mobility Data Space

## Especificação

Publicar produtos de dados sintéticos em uma bancada isolada em Ohio. A amostra reproduz o grão do fato Gold e usa a correção de velocidade média do Lab 10 como delta. O produtor opera em uma tabela Iceberg v2. O Lake Formation governa a leitura dos produtos publicados por identidades temporárias.

```mermaid
flowchart LR
    A[Amostra sintética Gold] --> B[Athena SQL · carga e MERGE]
    B --> C[Iceberg v2 · snapshots no S3]
    B --> D[Produto agregado por rota]
    C --> E[Glue Data Catalog e Lake Formation]
    D --> E
    E --> F[Athena · sessões IAM de consumidores]
```

### Contrato v1

| Product | Grain | Scope |
| --- | --- | --- |
| `fleet_daily_kpi` | `event_date, operator_id, vehicle_id` | Observed daily fleet metrics |
| `route_daily_kpi` | `event_date, route_id` | Cross-operator synthetic aggregates without vehicle or operator identifiers |

`event_date` is a UTC date. `sample_count` counts observations. Speed is reported in km/h, observed distance in km, fuel in L and energy in kWh. A null fuel or energy value represents an unavailable measurement. The additive schema change introduces nullable `quality_status`. An explicit column allowlist keeps new fields private until the sharing contract is revised.

| Participante | Finalidade | Regra inicial |
| --- | --- | --- |
| Operadores Norte e Sul | Operação da própria frota | Linhas do respectivo operador, com a lista de métricas v1 |
| Fabricante | Avaliar consumo da frota participante | Operador Norte, veículo, distância e combustível |
| Empresa de manutenção | Priorizar inspeções da frota participante | Operador Norte, veículo, amostras e distância |
| Fornecedor de energia | Acompanhar consumo elétrico | Operador Sul, data e energia |
| Prefeitura | Planejamento de linhas | Produto agregado por rota |
| Universidade | Pesquisa sobre oferta de transporte | Produto agregado por rota |

Nesta bancada o publicador administra os produtos e o Lake Formation executa a política de leitura. As finalidades e obrigações de uso pertencem ao contrato de compartilhamento. Resultados Athena ficam em prefixos exclusivos de cada papel. A bancada utiliza dados sintéticos inclusive quando um grupo agregado tem poucas observações.

### Critérios de aceitação

- Um `MERGE` atualiza o registro do operador Norte e insere uma nova chave. A reaplicação mantém os mesmos valores e a unicidade.
- A adição de `quality_status` mantém as leituras anteriores compatíveis. Consultas ao snapshot inicial e ao estado atual mostram respectivamente 36 e 31,5 km/h no registro corrigido.
- Cada papel de consumidor reconcilia o resultado permitido com a amostra. Consultas dos operadores filtradas pela chave do vizinho retornam zero linhas. Uma coluna restrita e o produto sem concessão geram falhas de autorização nas sessões correspondentes. O arquivo de dados confirmado pelo produtor não pode ser lido diretamente por consumidores.
- Registrar IDs de consultas, estados, volume lido e evidências de autorização fora do Git. Um teste negativo deve distinguir falha de autorização de erro de sintaxe ou de infraestrutura.

O cenário usa uma conta e simula participantes com papéis IAM. Em um Data Space federado, as organizações controlam as próprias identidades, ofertas e regras de uso. Um ensaio intercontas pode publicar o recurso pelo AWS RAM e consumi-lo por um resource link, com concessões válidas no recurso e no link. O Eclipse Dataspace Components modela oferta em catálogo, negociação do contrato no plano de controle e entrega no plano de dados. IAM e Lake Formation implementam a autorização de leitura da bancada. [Compartilhamento intercontas](https://docs.aws.amazon.com/lake-formation/latest/dg/cross-data-sharing-lf.html) · [Eclipse Dataspace Components](https://eclipse-edc.github.io/documentation/)

- **Conta publicadora.** Conceder o produto e o filtro ao participante destinatário, mantendo a autoridade sobre localização, esquema e futuras revisões do produto.
- **Conta destinatária.** Aceitar o compartilhamento AWS RAM quando houver convite, criar o resource link e autorizar sua identidade consumidora a consultar o link e o recurso. A validação real exige credenciais e permissões das duas contas.
- **Contrato de uso.** Registrar as finalidades permitidas, a retenção dos resultados e as condições de redistribuição. Revogar a concessão interrompe novas leituras governadas. Resultados já exportados continuam sujeitos às obrigações do consumidor.

## Execução

Na raiz do repositório, use Python 3.10+, GNU Make, AWS CLI v2 e a evidência privada da execução concluída do Lab 10. O comando de planejamento roda localmente. O comando `apply --execute` verifica conta e identidade temporária por STS, confirma os controles do bucket, cria os recursos e executa as provas. O papel publicador precisa criar e consultar recursos Athena e Glue, registrar o local e administrar as concessões Lake Formation do laboratório, criar e passar a função de armazenamento e assumir as funções dos consumidores. Os consumidores recebem acesso à própria área de resultados do Athena e aos produtos concedidos no Lake Formation.

```bash
set -euo pipefail
umask 077
make lab11-setup
make lab11-test
: "${LAB10_STATE:?Informe o diretório privado da execução validada do Lab 10}"
lab11_state=.certificates/lab11/example11
.venv/bin/python -m infra.lakeformation.lab11 --state "$lab11_state" plan \
  --lab10-state "$LAB10_STATE" --run-id example11
.venv/bin/python -m infra.lakeformation.lab11 --state "$lab11_state" apply --execute
```

A aplicação usa `glue create-database`, `athena create-work-group`, `athena start-query-execution`, `lakeformation register-resource`, `lakeformation create-data-cells-filter`, `lakeformation grant-permissions` e `sts assume-role`. O histórico Iceberg e a alteração de esquema são validados antes do registro do local no Lake Formation, conforme as limitações de DDL e de leitura das tabelas de metadados. [Iceberg no Athena](https://docs.aws.amazon.com/athena/latest/ug/querying-iceberg.html) · [Filtros de células na AWS CLI](https://docs.aws.amazon.com/cli/latest/reference/lakeformation/create-data-cells-filter.html)

Em caso de interrupção, repita `apply --execute` com o mesmo estado. O token determinístico recupera consultas já submetidas. Depois de diagnosticar e corrigir a causa de uma consulta que falhou inesperadamente, use `--retry-failed` para uma nova tentativa daquela consulta. A prova de tabela oculta exige que o nome indicado no erro Athena corresponda exatamente a uma tabela antes confirmada pelo publicador no Glue. As sessões de consumidores são temporárias. Os arquivos de evidência guardam as execuções, linhas reconciliadas, provas de acesso, inventário e total de bytes lidos.

## Custo e limpeza

O ensaio usa consultas Athena sob demanda e armazenamento S3 Standard no bucket do laboratório. O custo incremental estimado é inferior a US$ 0,10. Capture o inventário e o consumo antes de qualquer limpeza. Após autorização específica, revogue as concessões dos consumidores, remova filtros e workgroups dedicados, desregistre o prefixo de dados, trate as tabelas e o database do laboratório, remova os papéis próprios e revise os objetos residuais dos prefixos de dados e resultados. Para tabelas Iceberg, confirme o escopo antes de usar `DROP TABLE`, pois ele também pode remover os dados. [Estimativa](../AWS_COST_SECURITY.md#estimativa-lab-11) · [DROP TABLE no Athena](https://docs.aws.amazon.com/athena/latest/ug/querying-iceberg-drop-table.html)

## Perguntas de revisão

1. Como um filtro de células combina a propriedade por operador e uma lista explícita de colunas?
2. O que o snapshot anterior demonstra depois de um `MERGE` e da evolução do esquema?
3. Que parte do contrato de uso exige cooperação entre organizações mesmo após uma autorização técnica?
