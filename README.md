# Mobility Data Space

Plataforma de engenharia de dados para transporte coletivo e veículos conectados. Os 12 laboratórios acompanham a telemetria de ônibus e trens desde o simulador até produtos analíticos e compartilhamento governado na AWS.

## Como começar

O LAB 01 tem implementação local e testes sem acesso à AWS. A partir da raiz do repositório, execute:

```bash
make lab01-setup
make lab01-check
make lab01-test
```

A região do projeto é **US East (Ohio), `us-east-2`**, com o perfil `mobility-lab`. O [modelo de configuração](.env.example) contém os valores padrão. O [LAB 01](docs/labs/LAB_01.md) foi concluído com o bucket protegido e o teste de escrita e leitura validado em Ohio. O [registro de progresso](docs/PROGRESS.md) contém o inventário e as evidências.

## Simulador local

O LAB 02 gera telemetria e falhas sintéticas com seed configurável. Na raiz do repositório:

```bash
make lab02-setup
make lab02-test
PYTHONPATH=simulator/src .venv/bin/python -m mobility_simulator \
  --config simulator/config/lab02.json --output /tmp/mobility-lab02.ndjson
```

A saída NDJSON inclui entregas atrasadas, duplicatas e payloads inválidos sinalizados pelo validador. Escolha um arquivo novo para cada execução. Consulte o [LAB 02](docs/labs/LAB_02.md) para ajustar os parâmetros.

## MQTT e AWS IoT Core

O LAB 03 usa o simulador para publicar telemetria e falhas via MQTT 5 com TLS mútuo. Os comandos abaixo instalam as dependências e testam a configuração e o transporte simulado. Execute na raiz do repositório com Python 3.10+, Bash, GNU Make, `jq` e OpenSSL.

```bash
make lab03-setup
make lab03-test
MOBILITY_AWS_ACCOUNT_ID=123456789012 bash infra/cli/lab03.sh plan teste03
```

O plano usa uma conta fictícia e roda inteiramente local. O código está em `simulator/src/mobility_simulator/iot_*.py`, o cenário em `simulator/config/lab03.json` e os testes pytest em `tests/test_lab03_mqtt.py` e `tests/test_lab03.py`. Consulte o [roteiro do LAB 03](docs/labs/LAB_03.md) para a execução AWS após autorização.

## Documentação

| Documento | Conteúdo |
| --- | --- |
| [Plano mestre](docs/MASTER_PLAN.md) | Escopo, metodologia e mapa do repositório |
| [Arquitetura](docs/ARCHITECTURE.md) | Fluxo Mermaid, camadas e evolução com Kinesis |
| [Contratos de dados](docs/DATA_CONTRACTS.md) | Campos, unidades, validação e catálogo previsto |
| [Roadmap](docs/ROADMAP.md) | Escopo integral e critérios dos 12 laboratórios |
| [Custos e segurança](docs/AWS_COST_SECURITY.md) | Controles, orçamento e estimativa inicial |
| [Progresso](docs/PROGRESS.md) | Estado e evidências |
| [Instruções para agentes](AGENTS.md) | Regras permanentes do repositório |
