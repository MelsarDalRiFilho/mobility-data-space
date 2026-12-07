# ADR 0001 — Ingestão inicial via Firehose Direct PUT

**Estado.** Proposto, para revisão no LAB 04.

O primeiro pipeline precisa comprovar que mensagens MQTT chegam de forma reconciliável ao S3 Bronze. Nesse ponto, há um destino de ingestão e os testes usam poucos veículos.

Usar uma regra IoT e um delivery stream Direct PUT para telemetria. O Rules Engine adiciona contexto de ingestão e o Firehose agrupa registros para entrega NDJSON/GZIP. Medir o tempo de entrega e validar o delimitador e a integridade dos campos. Adicionar Kinesis Data Streams no LAB 10 para consumidores independentes e replay dentro da retenção.

O caminho inicial tem menos componentes e mantém o replay histórico no S3. O caminho com Kinesis acrescenta retenção própria, leitura por posição, capacidade e custos operacionais. A promoção é avaliada quando alertas, anomalias e aplicações precisam de percursos independentes. [Arquitetura e comparação](../ARCHITECTURE.md)
