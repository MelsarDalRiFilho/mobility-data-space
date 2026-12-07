# LAB 02 — Simulador de veículos

**Estado.** Concluído e validado localmente. O laboratório modela uma frota sintética de ônibus diesel, ônibus elétricos e trens elétricos. O resultado é um fluxo NDJSON com telemetria, falhas e anomalias controladas, pronto para inspeção local. Custo em serviços AWS de US$ 0.

## Objetivos e modelo

- Separar tempo do evento, tempo de envio simulado e tempo de ingestão. Transporte e ingestão na AWS serão exercitados em laboratórios posteriores.
- Verificar contratos de payload com JSON Schema Draft 2020-12, preservar o `event_id` na retransmissão e exemplificar eventos atrasados, fora de ordem e inválidos.
- Modelar deslocamento e paradas usando o tempo decorrido. As portas abrem nas paradas, passageiros embarcam e desembarcam nesses pontos e o odômetro e o consumo acompanham o estado operacional.
- Demonstrar repetibilidade com configuração, versão do simulador, versão do Python e seed fixas. Os IDs são vinculados à execução lógica definida pela configuração. Use nova origem de tempo ou seed para uma nova execução.

```mermaid
flowchart LR
    C["Configuração JSON e seed"] --> S["Frota e relógio virtual"]
    S --> P["Telemetria e falhas"]
    P --> A["Invalidez, atraso e duplicidade"]
    A --> V["Validação local de payload"]
    V --> N["NDJSON em ordem de envio simulado"]
```

## Contratos e critérios

O LAB 02 emite localmente `vehicle_telemetry` e `vehicle_events` versão `1.0.0`. Cada linha leva `dataset`, `mqtt_topic`, `sent_time`, `is_duplicate`, `validation_errors` e `payload`. Use `payload` como documento a validar. Os demais campos descrevem a entrega no simulador. [Contratos do projeto](../DATA_CONTRACTS.md) · [JSON Schema Draft 2020-12](https://json-schema.org/draft/2020-12)

| Aceitação | Evidência |
| --- | --- |
| Os três tipos de veículo geram telemetria coerente | Testes de velocidade, portas, passageiros, consumo e odômetro |
| Evento válido e inválido são reproduzíveis | Mesma configuração e seed produzem NDJSON idêntico, com linhas aceitas e rejeitadas pelos schemas |
| Falhas, atraso e duplicidade são controláveis | Testes com probabilidades de 0 e 1, atraso produzindo saída fora da ordem de ocorrência e cópia com o mesmo `event_id` |
| CLI local funciona sem AWS | Saída em stdout ou arquivo novo, progresso em stderr e testes locais com pytest |

## Execução

Da raiz do repositório, com Python 3.10 ou superior e Make:

```bash
make lab02-setup
make lab02-test
PYTHONPATH=simulator/src .venv/bin/python -m mobility_simulator \
  --config simulator/config/lab02.json --output /tmp/mobility-lab02.ndjson
```

A instalação das dependências usa PyPI ou um índice configurado. Após a instalação, a geração roda localmente sem credenciais ou acesso à AWS. `--config` aponta para o JSON externo. `--output` cria um arquivo novo; omita para emitir em stdout. `--help` mostra as opções. Para repetir uma execução e comparar os bytes, use dois caminhos de saída novos.

A configuração de exemplo usa três operadores, 20 linhas, 60 ônibus diesel, 30 elétricos e 10 trens, com uma amostra por veículo a cada 10 segundos e 120 segundos de geração. Os parâmetros `duration_seconds`, `interval_seconds` e `start_time` controlam o relógio virtual. Cada operador define `routes` e os três totais em `fleet`. A simulação gera no intervalo `[start_time, start_time + duration_seconds)` e entrega a fila atrasada até esvaziá-la. O relógio avança sem espera real.

`fault_probability` é avaliada por amostra de veículo. `invalid_probability`, `duplicate_probability` e `delay_probability` são aplicadas por mensagem original. Um atraso é sorteado em segundos inteiros até `max_delay_seconds`; duplicações recebem um instante posterior ao original. Invalidez produz JSON sintaticamente válido com violação de contrato, como latitude fora do domínio ou código de falha vazio. O fluxo contém tanto os payloads válidos quanto os inválidos, sinalizados por `validation_errors`.

Use `jq -s 'group_by(.dataset) | map({dataset: .[0].dataset, records: length})' /tmp/mobility-lab02.ndjson` para um arquivo pequeno. Para limpar, remova apenas os arquivos que criou para o teste. Em caso de configuração rejeitada, verifique o caminho apontado na mensagem de erro, as probabilidades entre 0 e 1 e a unicidade dos identificadores. Se o arquivo já existir, escolha outro caminho ou limpe manualmente o arquivo anterior.

## Perguntas de revisão

- Qual timestamp você usaria para calcular um indicador diário? Qual timestamp ajuda a medir atraso?
- Por que a duplicata precisa conservar o `event_id` original?
- Por que um JSON bem formado pode violar o contrato do dataset?
- Onde você trataria uma falha de entrega e onde colocaria um registro inválido em um pipeline real?

A modelagem é sintética. Rotas usam trajetos simples, velocidades de cruzeiro por veículo e ciclos fixos de parada. Isso permite observar os efeitos do estado operacional sobre os dados e exercitar a ingestão, sem calibrar uma frota real.
