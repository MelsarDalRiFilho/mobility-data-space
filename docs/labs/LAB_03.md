# LAB 03 — AWS IoT Core

**Estado em 6 de dezembro de 2026.** Concluído e validado no AWS IoT Core em `us-east-2`.

## Objetivos

Autenticar veículos e um assinante com identidades X.509 distintas, autorizar operações por tópico e verificar a entrega de telemetria e eventos. Usar o Device Shadow para observar a leitura e atualização do último estado informado por um dispositivo.

```mermaid
flowchart LR
    A["Simulador · dois veículos"] -->|"MQTT 5 · TLS mútuo · QoS 1"| B["AWS IoT Core · endpoint ATS"]
    B -->|"Telemetria e eventos"| C["Assinante de verificação"]
    A <-->|"Update e Get"| D["Device Shadow de um veículo"]
    E["Registro · Things, grupo e certificados"] -.-> B
```

## Contrato de transporte

As mensagens de aplicação usam os tópicos e JSON Schema v1 do projeto. O documento MQTT é o objeto `payload` da entrega local, codificado como JSON em UTF-8, com até 5.000 bytes neste exercício. O publicador usa QoS 1, mensagens sem retenção e sessão limpa. A validação compara tópico, `event_id` e payload integral. Uma entrega duplicada pode compartilhar o mesmo `event_id`. [Contratos de dados](../DATA_CONTRACTS.md) · [MQTT no AWS IoT Core](https://docs.aws.amazon.com/iot/latest/developerguide/mqtt.html)

| Identidade | Permissões MQTT |
| --- | --- |
| Cada veículo | `Connect` com o nome do próprio Thing e certificado anexado. `Publish` em `telemetry`, `events`, `battery` e `diagnostics` do próprio operador e veículo. |
| Primeiro veículo | Operações adicionais `update` e `get` em um Shadow nomeado e assinatura e recepção das respostas exatas `accepted` e `rejected`. |
| Assinante | `Connect` com ID próprio, `Subscribe` e `Receive` nos tópicos exatos de telemetria e eventos dos dois veículos. |

As políticas IoT usam ARN `topicfilter` para `Subscribe` e ARN `topic` para `Publish` e `Receive`. O grupo estático reúne os dois Things e serve ao inventário. [Políticas de Thing](https://docs.aws.amazon.com/iot/latest/developerguide/thing-policy-variables.html) · [Ações de políticas IoT](https://docs.aws.amazon.com/iot/latest/developerguide/iot-policy-actions.html)

## Critérios de aceitação

| Etapa | Evidência esperada |
| --- | --- |
| Local | Testes da política, contrato MQTT, limites, reconciliação, negativas de autorização e tratamento de falhas. Testes existentes dos LABs 01 e 02 aprovados. |
| Provisionamento | Perfil, conta e região confirmados por STS e configuração. Inventário privado de dois Things, grupo, três políticas e três certificados, com as duas associações exclusivas de veículos. |
| Validação AWS | Conexões mTLS e entregas de telemetria e eventos dos dois operadores confirmadas. O broker recusa o client ID incorreto, publicação no tópico de outro operador ou veículo e assinatura fora do escopo. |
| Device Shadow | Um `update` grava `state.reported` sintético com `clientToken`. Um `get` confirma o mesmo estado pela resposta correlacionada. |

## Execução local

Na raiz do repositório, use Python 3.10+, GNU Make, Bash, `jq` e OpenSSL. As fases AWS usam AWS CLI v2, e a verificação também usa `timeout` e `flock`. A instalação das dependências Python usa PyPI ou o índice configurado.

```bash
make lab03-setup
make lab03-test
MOBILITY_AWS_ACCOUNT_ID=123456789012 bash infra/cli/lab03.sh plan teste03
```

O módulo Python fica em `simulator/src/mobility_simulator/iot_*.py` e o cenário em `simulator/config/lab03.json`. O pytest executa os arquivos `tests/test_lab03_mqtt.py` e `tests/test_lab03.py`. Os testes usam uma CLI AWS simulada para exercitar o roteiro de provisionamento localmente. O comando `plan` renderiza o inventário e as políticas com o número de conta informado e roda sem credenciais ou chamadas AWS. O número do exemplo é fictício.

O cenário padrão gera 12 mensagens válidas em 30 segundos virtuais, com três amostras de telemetria e três eventos de falha por veículo. A probabilidade de falha foi fixada em 1 para exercitar os dois tópicos em ambos os veículos. O identificador de execução entra na seed e os reenvios durante a mesma execução lógica preservam os IDs. Os tópicos de bateria e diagnóstico constam nas políticas para compatibilidade com o contrato de roteamento. O simulador gera apenas telemetria e falhas neste exercício.

## Execução na AWS

Após autorização explícita, use o perfil `mobility-lab` com credenciais temporárias e a conta pretendida na configuração local. O roteiro confere região, conta e identidade via STS antes de acessar o IoT Core. Use um identificador novo de 6 a 16 letras minúsculas ou dígitos, de preferência aleatório. A autorização do operador deve permitir, no escopo do laboratório, as operações de consulta, criação, associação e ativação abaixo. A assinatura e publicação usam as IoT Policies dos certificados. [Permissões do IoT Core](https://docs.aws.amazon.com/service-authorization/latest/reference/list_iot.html) · [Papéis das políticas IAM e IoT](https://docs.aws.amazon.com/iot/latest/developerguide/iot-authorization.html)

```bash
export AWS_PROFILE=mobility-lab AWS_REGION=us-east-2
# Load the verified MOBILITY_AWS_ACCOUNT_ID from the local configuration.
run_id=$(openssl rand -hex 6)
bash infra/cli/lab03.sh provision "$run_id" --execute
bash infra/cli/lab03.sh verify "$run_id" /caminho/para/AmazonRootCA1.pem --execute
```

Use a Amazon Root CA 1 divulgada pela AWS para o endpoint ATS padrão. Permita a saída TCP 8883 para a sessão MQTT com TLS. O script tem três tentativas configuradas no AWS CLI para operações de leitura. Operações de alteração e a descoberta inicial do endpoint têm uma tentativa, pois uma falha de transporte pode ocorrer após o serviço aplicar a alteração. Cada operação MQTT tem prazo de cinco segundos e a verificação completa é limitada a 180 segundos. Se uma política recém-anexada ainda não estiver efetiva, valide as associações e repita apenas a verificação após alguns minutos. [Autenticação do servidor](https://docs.aws.amazon.com/iot/latest/developerguide/server-authentication.html) · [Portas e protocolos](https://docs.aws.amazon.com/iot/latest/developerguide/protocols.html) · [Propagação de políticas](https://docs.aws.amazon.com/iot/latest/developerguide/iot-authorization.html)

| Operações da AWS CLI | Finalidade |
| --- | --- |
| `describe-thing-group`, `describe-thing`, `get-policy` | Checam se os nomes propostos estão livres. Apenas `ResourceNotFoundException` permite prosseguir. |
| `create-thing-group`, `create-thing`, `add-thing-to-thing-group`, `create-policy` | Criam e agrupam os veículos e registram as políticas. Os atributos dos Things registram operador e veículo. Grupo e políticas recebem tags do projeto. |
| `create-certificate-from-csr`, `attach-thing-principal`, `attach-policy`, `update-certificate` | Registram certificados a partir de CSRs locais, associam os certificados e ativam ao final. O certificado de cada veículo recebe associação `EXCLUSIVE_THING`. |
| `describe-certificate`, `list-attached-policies`, `list-thing-principals-v2`, `list-things-in-thing-group` | Conferem situação dos certificados, políticas anexadas, associações exclusivas e membros do grupo. |
| `describe-endpoint --endpoint-type iot:Data-ATS` | Obtém o endpoint específico de conta e região. A primeira chamada pode criá-lo. |

[Comandos IoT da AWS CLI](https://docs.aws.amazon.com/cli/latest/reference/iot/) · [Associação exclusiva](https://docs.aws.amazon.com/iot/latest/developerguide/attach-thing-principal.html) · [DescribeEndpoint](https://docs.aws.amazon.com/iot/latest/apireference/API_DescribeEndpoint.html)

O diretório ignorado `.certificates/lab03/<run_id>/` guarda o plano e as respostas da CLI para conferência privada. A chave privada P-256 é gerada localmente com permissões restritas e nunca enviada à AWS. Em falha parcial, consulte o plano e as respostas preservadas e reconcilie os recursos na conta. Uma solicitação de certificado com o mesmo CSR pode criar outro certificado. Use o inventário, o horário da tentativa e a chave pública do CSR para investigar uma resposta perdida antes de repetir o provisionamento. [Criação de certificados a partir de CSR](https://docs.aws.amazon.com/cli/latest/reference/iot/create-certificate-from-csr.html)

Em uma execução aprovada, os logs esperados registram 12 entregas reconciliadas, quatro negativas explícitas do MQTT 5, leitura do Shadow após atualização e o evento final `iot_verification_completed`. O código de autorização MQTT 5 é `0x87`. Timeout, perda de conexão sem código e falhas de TLS deixam o teste inconclusivo. Verifique a CA do servidor, o par certificado/chave, a porta, o endpoint e a associação da política antes de investigar a autorização por tópico. Se o hostname recém-descoberto ainda não resolver, confira a resolução DNS antes de repetir somente `verify`. [Códigos MQTT 5](https://docs.aws.amazon.com/iot/latest/developerguide/mqtt.html) · [Diagnóstico de conectividade](https://docs.aws.amazon.com/iot/latest/developerguide/diagnosing-connectivity-issues.html)

## Resultado observado

O perfil `mobility-lab` foi confirmado pelo STS na conta esperada em Ohio. O assinante recebeu seis mensagens de telemetria e seis eventos dos dois operadores. Cada mensagem foi reconciliada por tópico e `event_id`. O broker recusou a conexão com client ID incorreto, a publicação para outro operador, a publicação para outro veículo e a assinatura com curinga. O `get` do Shadow nomeado confirmou o estado salvo pelo `update` na versão 1. [Registro de progresso](../PROGRESS.md#evidências-do-lab-03)

## Custo e limpeza

O cenário local custa US$ 0 em serviços AWS. A estimativa para uma execução de bancada em Ohio fica abaixo de US$ 0,01, antes de impostos e créditos. [Premissas e tarifas regionais](../AWS_COST_SECURITY.md#estimativa-lab-03)

Ao finalizar, encerre as sessões e preserve apenas as evidências necessárias. Com aprovação explícita para limpeza, use o inventário privado para identificar os recursos criados nesta execução. Remova o Shadow nomeado `lab03`, desative os certificados, desassocie políticas e Things, remova os dois membros do grupo e exclua os certificados, políticas, Things e grupo criados no laboratório. Revise cada recurso antes da operação e preserve o endpoint compartilhado e os recursos anteriores. Depois de confirmar a limpeza AWS, remova as cópias locais das chaves da execução conforme a política de retenção. [Device Shadow](https://docs.aws.amazon.com/iot/latest/developerguide/device-shadow-comms-device.html) · [Gerenciamento de certificados](https://docs.aws.amazon.com/iot/latest/developerguide/device-certs.html)

## Perguntas de revisão

- Qual é o papel da chave do dispositivo, de seu certificado X.509 e da CA usada para validar o servidor?
- Qual a diferença entre os recursos `topic` e `topicfilter` em uma política IoT?
- Como o QoS 1 afeta a reconciliação pelo `event_id`?
- Em que situações você usaria o estado `reported` ou `desired` do Shadow e quando consultaria o histórico de telemetria?
