# ADR-0002: Hybrid Kafka Client Strategy (`rdkafka` + `rdkafka-sys` FFI + minimal `kafka-wire`)

## Status
Accepted

## Context
No single Rust Kafka crate implements every Kafka Admin API (e.g., `DescribeLogDirs`, `DescribeClientQuotas`, `DescribeProducers`, `ListTransactions`) alongside full production-grade TLS/SASL/OAUTHBEARER/compression support.

## Decision
1. **Primary client (`kafka-core`)**: Use `rdkafka` (`librdkafka >= 2.4` via `cmake-build`, `ssl-vendored`, `zstd`, `libz`) for message browsing, producing, and standard Admin APIs.
2. **Extended Admin APIs**: Wrap `rdkafka-sys` FFI calls safely inside `kafka-core` (`ListConsumerGroups`, `DescribeConsumerGroups`, `List/Alter/DeleteConsumerGroupOffsets`, `IncrementalAlterConfigs`, `DeleteRecords`, ACLs, `Describe/AlterUserScramCredentials`), reusing librdkafka's full TLS/SASL configuration.
3. **Minimal pure-Rust wire client (`kafka-wire`)**: Implement a focused `kafka-protocol` + `tokio-rustls` client ONLY for APIs absent from `librdkafka` (`DescribeLogDirs`, `DescribeClientQuotas`, `AlterClientQuotas`, `DescribeProducers`, `ListTransactions`, `DescribeTransactions`). Gracefully degrade when a cluster uses an unsupported auth mechanism or returns `UNSUPPORTED_VERSION` / authorization errors.

## Consequences
- Full TLS/SASL parity for core operations without duplicating security matrices.
- Features depending on `kafka-wire` degrade gracefully without blocking MVP functionality.
