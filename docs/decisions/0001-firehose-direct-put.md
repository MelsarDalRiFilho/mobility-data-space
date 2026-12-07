# ADR 0001 — Ingestão inicial via Firehose Direct PUT

**Estado.** Aceito e aplicado no LAB 04.

O primeiro pipeline precisa comprovar que mensagens MQTT chegam de forma reconciliável ao S3 Bronze. Nesse ponto, há um destino de ingestão e os testes usam poucos veículos.

Usar uma regra IoT e um delivery stream Direct PUT para telemetria. O Rules Engine adiciona contexto de ingestão e o Firehose agrupa registros para entrega NDJSON/GZIP. Medir o tempo de entrega e validar o delimitador e a integridade dos campos. Adicionar Kinesis Data Streams no LAB 10 para consumidores independentes e replay dentro da retenção.

O caminho inicial tem menos componentes e mantém o replay histórico no S3. O caminho com Kinesis acrescenta retenção própria, leitura por posição, capacidade e custos operacionais. A promoção é avaliada quando alertas, anomalias e aplicações precisam de percursos independentes. [Arquitetura e comparação](../ARCHITECTURE.md)

A ação IoT adiciona LF e o destino grava GZIP com prefixo horário UTC. A regra preserva o conteúdo do objeto JSON em `payload` e acrescenta o contexto observado no broker. O ensaio valida essa preservação por campo, sem exigir identidade da serialização. [Contrato Bronze](../DATA_CONTRACTS.md#bronze-telemetry-envelope-v1) · [Roteiro](../labs/LAB_04.md)
