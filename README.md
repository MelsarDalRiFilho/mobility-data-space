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
