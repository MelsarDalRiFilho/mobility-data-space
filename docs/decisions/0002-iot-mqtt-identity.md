# ADR 0002 — Identidade e autorização de transporte no AWS IoT Core

**Estado.** Adotado e validado no AWS IoT Core em `us-east-2` no LAB 03.

O tópico de origem alimentará a atribuição de operador e veículo no Bronze. O LAB 03 deve comprovar que o broker autoriza essa identidade e fornece evidência das operações recusadas.

Usar MQTT 5 com TLS mútuo, QoS 1 e sessão limpa. Cada veículo recebe um Thing, um certificado com associação exclusiva e permissões para os tópicos exatos do seu operador e veículo. O assinante usa certificado e política próprios. O grupo estático mantém o inventário dos veículos. A bancada usa uma política por certificado para tornar o escopo inspecionável em cada teste. [Autorização do IoT Core](https://docs.aws.amazon.com/iot/latest/developerguide/iot-authorization.html)

O verificador exige o código MQTT 5 `0x87` como evidência de recusa e valida entrega por tópico e `event_id`. A entrega QoS 1 pode ser repetida, portanto os consumidores preservam o `event_id` para reconciliação. O Shadow nomeado guarda o estado sintético do exercício, e seu acesso fica restrito aos tópicos de atualização, consulta e resposta. [MQTT no AWS IoT Core](https://docs.aws.amazon.com/iot/latest/developerguide/mqtt.html) · [Roteiro do laboratório](../labs/LAB_03.md)
