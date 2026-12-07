# LAB 01 — Ambiente e infraestrutura

**Estado.** Concluído. O bucket foi criado em `us-east-2`, os controles de acesso e criptografia foram verificados, e o teste de escrita e leitura passou com comparação SHA-256. Consulte o [inventário e as evidências](../PROGRESS.md).

## Aprendizado e arquitetura

Distinguir perfil, identidade IAM e região, entender diferença entre bucket e objeto, bloquear acesso público, validar criptografia e comprovar integridade após transferência. O AWS STS informa a identidade em uso, e o Amazon S3 fornece o armazenamento de objetos. Um prefixo S3 faz parte da chave do objeto. A estrutura Medallion começa com prefixos à medida que o pipeline escreve dados.

```mermaid
flowchart LR
    CLI["Ubuntu · AWS CLI v2"] --> STS["STS · verificar identidade"]
    CLI -->|HTTPS · PutObject e GetObject| S3["S3 privado · SSE-S3"]
    S3 --> CHECK["Comparação SHA-256 do arquivo"]
```

## Etapas e aprovações

| Etapa | Atividades | Evidência esperada |
| --- | --- | --- |
| 1. Aprovar escopo | Escolher perfil, região e conta esperada e confirmar compatibilidade com Ubuntu 22.04 ou repetir verificações em 24.04 | Decisão registrada |
| 2. Validar ambiente | Conferir versões AWS CLI v2, Python, Git, Bash, Make e ferramentas auxiliares. Criar `.venv` no projeto, validar `pip` e documentar versões e dependências | Saídas de versão, `sys.prefix` e `pip check` |
| 3. Validar identidade | Verificar região do perfil, chamar STS para comparar conta e identificar principal não root | Conta conferida e ARN redigido nas evidências públicas |
| 4. Preparar implementação | Introduzir Makefile, requirements quando aplicável, script CLI e testes locais do fluxo e validações. Definir nome, tags, permissões e teste sintético. Revalidar preços | Bash validado e testes locais registrados |
| 5. Autorizar mudanças AWS | Apresentar principal, conta, região, bucket proposto, operações, riscos e custo. Solicitar autorização específica | Aprovação explícita registrada |
| 6. Provisionar e testar | Criar bucket novo, conferir proprietário e região, aplicar/validar proteções e tags, gravar e ler arquivo pequeno | Configuração, tags, metadados e SHA-256 conferidos |
| 7. Encerrar | Registrar resultados, custos e inventário, decidir retenção do bucket para LAB 03/04 ou solicitar autorização de limpeza. Pedir autorização antes do LAB 02 | Progresso e decisão atualizados |

Dependências imediatas são AWS CLI v2, Python com `venv`, Git, Bash, utilitários coreutils e acesso HTTPS ao endpoint AWS. `jq` permite montar e conferir JSON localmente. Java, Terraform e dependências Spark ficam para os respectivos laboratórios. A proposta é utilizar S3 Standard, um objeto sintético de até 1 MiB e SSE-S3. Orçamento, IAM adicional e mudança de credenciais dependem de autorização específica. [Estimativa e controles](../AWS_COST_SECURITY.md)

## Executar a implementação

Da raiz do repositório, crie a venv e execute as verificações e testes. O laboratório usa a biblioteca padrão do Python e não instala dependências de aplicação.

```bash
make lab01-setup
make lab01-check
make lab01-test
```

Exporte as variáveis com os valores aprovados conforme o [modelo local](../../.env.example). Use `AWS_PROFILE=mobility-lab` e `AWS_REGION=us-east-2`. `MOBILITY_AWS_ACCOUNT_ID` deve ser o identificador de 12 dígitos da conta esperada, confirmado por uma fonte confiável. Use um nome de bucket novo no formato `mobility-data-space-lab-us-east-2-<suffix>`, com sufixo aleatório.

```bash
make lab01-identity
bash infra/cli/lab01.sh plan
```

`identity` consulta o STS. Com a conta esperada definida, compara o identificador e exibe somente o sufixo. `plan` também verifica o nome no inventário da conta e usa `HeadBucket`. Ambas as operações são somente leitura. Após autorização específica para criar o bucket e testar o objeto, execute:

```bash
bash infra/cli/lab01.sh provision --execute
```

O script repete a verificação de identidade e disponibilidade, limita `CreateBucket` a uma tentativa, verifica proprietário e região, aplica e confirma os controles e compara os dois hashes SHA-256. A chave sintética é registrada para revisão e limpeza posterior. Em falha intermediária, reconcilie o bucket e a chave registrados antes de repetir operações.

## Comandos e parâmetros

### Ambiente e identidade

```bash
aws --version
python3 --version
git --version
bash --version
python3 -m venv .venv
.venv/bin/python -c 'import sys; print(sys.prefix)'
.venv/bin/python -m pip check
aws configure list-profiles
aws configure get region --profile "$AWS_PROFILE"
aws sts get-caller-identity --profile "$AWS_PROFILE" --region "$AWS_REGION"
```

Defina `AWS_PROFILE`, `AWS_REGION` e a conta esperada antes de executar. `--profile` seleciona a origem de configuração e credenciais e `--region` explicita o endpoint regional. Compare `Account` e `Arn` do STS com o principal autorizado e interrompa em caso de divergência ou principal root. Em caso de credencial expirada, retome pelo fluxo da conta após aprovação aplicável. [AWS CLI e S3](https://docs.aws.amazon.com/AmazonS3/latest/userguide/GettingStartedS3CLI.html) · [STS GetCallerIdentity](https://docs.aws.amazon.com/cli/latest/reference/sts/get-caller-identity.html)

### Criação e controles do bucket

Use um nome novo com sufixo aleatório, aprovado para a execução. Verifique a disponibilidade do nome com `head-bucket` e confirme que o bucket não aparece no inventário da conta com a identidade autorizada a enumerá-lo. Um erro 403 ou resultado ambíguo interrompe a criação. Em `us-east-1`, repetir uma criação contra um bucket já próprio pode retornar sucesso e alterar ACLs. Mesmo após timeout, só retome depois de reconciliar inventário e titularidade da tentativa. As etapas de configuração podem repetir os mesmos valores no bucket identificado como criado para o laboratório. [Referência CreateBucket](https://docs.aws.amazon.com/cli/latest/reference/s3api/create-bucket.html) · [Referência HeadBucket](https://docs.aws.amazon.com/cli/latest/reference/s3api/head-bucket.html)

```bash
# Run in a dedicated Bash session after AWS writes have been specifically approved.
set -euo pipefail
aws_args=(--profile "$AWS_PROFILE" --region "$AWS_REGION" --no-cli-pager)
bucket_args=(--bucket "$MOBILITY_DATA_LAKE_BUCKET" --expected-bucket-owner "$MOBILITY_AWS_ACCOUNT_ID")
create_location=()
if [[ "$AWS_REGION" != us-east-1 ]]; then
  create_location=(--create-bucket-configuration "LocationConstraint=$AWS_REGION")
fi

AWS_MAX_ATTEMPTS=1 aws "${aws_args[@]}" s3api create-bucket \
  --bucket "$MOBILITY_DATA_LAKE_BUCKET" "${create_location[@]}"
aws "${aws_args[@]}" s3api head-bucket "${bucket_args[@]}"
aws "${aws_args[@]}" s3api put-public-access-block "${bucket_args[@]}" \
  --public-access-block-configuration \
  'BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true'
aws "${aws_args[@]}" s3api put-bucket-encryption "${bucket_args[@]}" \
  --server-side-encryption-configuration \
  '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"}}]}'
aws "${aws_args[@]}" s3api put-bucket-tagging "${bucket_args[@]}" \
  --tagging 'TagSet=[{Key=project,Value=mobility-data-space},{Key=environment,Value=lab},{Key=managed-by,Value=aws-cli},{Key=lab,Value=01}]'
aws "${aws_args[@]}" s3api get-public-access-block "${bucket_args[@]}"
aws "${aws_args[@]}" s3api get-bucket-encryption "${bucket_args[@]}"
aws "${aws_args[@]}" s3api get-bucket-ownership-controls "${bucket_args[@]}"
aws "${aws_args[@]}" s3api get-bucket-tagging "${bucket_args[@]}"
```

Use `LocationConstraint` fora de `us-east-1` e confirme a região retornada por `head-bucket`. `--expected-bucket-owner` compara a conta proprietária nas operações que o aceitam. Os quatro indicadores de bloqueio público devem ser verdadeiros. `AES256` seleciona SSE-S3 e `BucketOwnerEnforced` é a configuração de propriedade esperada por padrão. A conta pode impor restrições adicionais. [Segurança S3](https://docs.aws.amazon.com/AmazonS3/latest/userguide/security-best-practices.html) · [Proprietário esperado](https://docs.aws.amazon.com/AmazonS3/latest/userguide/bucket-owner-condition.html)

Permissões a detalhar na política do operador incluem inventário de buckets conforme necessário, `s3:CreateBucket`, `s3:ListBucket` para `HeadBucket` e inventário do prefixo, ações de leitura e escrita dos controles de criptografia, bloqueio público e tags, leitura de ownership e `s3:PutObject`/`s3:GetObject` no prefixo de teste. `GetBucketEncryption` usa `s3:GetEncryptionConfiguration`, e `PutBucketEncryption` usa `s3:PutEncryptionConfiguration`. Revisar os recursos e ações exatos no IAM; a política de limpeza deve ser tratada separadamente. [Ações e recursos Amazon S3](https://docs.aws.amazon.com/service-authorization/latest/reference/list_amazons3.html)

### Teste de escrita e leitura

Na mesma sessão Bash, após confirmar as proteções, use um diretório temporário novo e uma chave de teste única.

```bash
test_dir=$(mktemp -d)
object_key="lab-tests/01/${test_dir##*/}.txt"
printf 'mobility-data-space lab 01\n' > "$test_dir/expected.txt"

aws "${aws_args[@]}" s3api put-object "${bucket_args[@]}" \
  --key "$object_key" --body "$test_dir/expected.txt" --if-none-match '*'
aws "${aws_args[@]}" s3api get-object "${bucket_args[@]}" \
  --key "$object_key" "$test_dir/actual.txt"
sha256sum "$test_dir/expected.txt" "$test_dir/actual.txt"
cmp "$test_dir/expected.txt" "$test_dir/actual.txt"
```

`--key` indica o objeto, `--body` aponta para o arquivo local e `--if-none-match '*'` evita substituir uma chave existente. `get-object` grava o arquivo no caminho final. A comparação deve passar e o metadado `ServerSideEncryption` deve indicar `AES256`. Registre a chave de teste para eventual limpeza. [PutObject](https://docs.aws.amazon.com/cli/latest/reference/s3api/put-object.html) · [GetObject](https://docs.aws.amazon.com/cli/latest/reference/s3api/get-object.html)

## Testes e diagnóstico

- Antes de executar na conta, testar sintaxe e fluxo com AWS CLI simulada para região padrão/especial, perfil ou conta divergente, identidade root, bucket preexistente, falha intermediária e hash divergente.
- Na AWS, conferir conta e região, quatro indicadores de bloqueio público, `BucketOwnerEnforced`, SSE-S3, tags aprovadas e verificação de bytes após PUT/GET. Registrar status dos comandos e evidências redigidas. O LAB 01 só termina quando o ambiente estiver validado e a leitura e a escrita forem comprovadas no bucket protegido.
- `NoRegion`: checar perfil e região escolhidos. `ExpiredToken`: checar o fluxo de credencial aprovado. `AccessDenied`: checar principal, política IAM, condições da conta e proprietário. Se a resposta identificar um `Deny` de SCP, encaminhar o identificador da política e a operação negada ao administrador da organização. Nome ocupado ou erro 403 ambíguo: parar e escolher outro nome após revisão. Em caso de checksum divergente, preservar as evidências e interromper. [Políticas de controle de serviço](https://docs.aws.amazon.com/organizations/latest/userguide/orgs_manage_policies_scps.html)

## Limpeza

Inventariar os objetos e verificar versões, delete markers e uploads multipart antes de propor exclusão. Após autorização de limpeza, revalidar conta, região, titularidade e inventário, e apagar apenas a chave de teste identificada com `s3api delete-object`. Se o bucket novo tiver sido aprovado para exclusão e estiver vazio, usar `s3api delete-bucket` com as mesmas verificações. Preservar o bucket se ele for reutilizado, se tiver itens fora do escopo ou se sua procedência estiver incerta. Evitar exclusão recursiva. Registrar o resultado e encerrar o acompanhamento de custo quando o faturamento refletir o uso.

## Revisão técnica

1. O que o STS demonstra sobre a identidade e como a região é selecionada?
2. Como Block Public Access e ausência de ACLs ajudam a proteger o bucket?
3. Como SSE-S3 se distingue da proteção TLS em trânsito?
4. Como demonstrar integridade do objeto após leitura?
5. Por que uma segunda execução de `CreateBucket` pode ser perigosa?

Ao final, o laboratório deve demonstrar validação da identidade, configuração rastreável de armazenamento e teste verificável de transferência e integridade.
