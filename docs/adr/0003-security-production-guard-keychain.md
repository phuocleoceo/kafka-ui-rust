# ADR-0003: Production Guard Type-State, Non-Writing Browser & Secret Handling

## Status
Accepted

## Context
Desktop Kafka tools routinely connect simultaneously to Local, Dev, Staging, and Production clusters. Accidental mutations or creating stray consumer groups on production clusters must be prevented structurally.

## Decision
1. **Backend Type-State Read-Only Guard**: Every mutating command must acquire a `WritableCluster` handle via `cluster.writable()?`, which fails with `KafkaUiError::ReadOnlyCluster` when `read_only = true` (default ON for `Prod`).
2. **Non-Writing Message Browser**: Consumers strictly use `assign()` + `seek()` with `enable.auto.commit=false`, `enable.auto.offset.store=false`, `allow.auto.create.topics=false`, and never invoke `subscribe()` or `commit()`.
3. **Secrets Never Reach Frontend**: Passwords, passphrases, and tokens are stored in OS Keychain (`dev.kafkaui.desktop`) via `keyring` (with explicit session-only or encrypted-file fallback when no Secret Service exists — never silent plaintext). UI only receives `has_secret: bool`.
4. **Config & Log Sanitization**: Sensitive properties matching `KafkaConfigSanitizer` patterns are masked (`******`) unless referencing an external config provider `${provider:path:key}`.

## Consequences
- Compiler-enforced safety against accidental writes on read-only clusters.
- Zero stray consumer groups or committed offsets from browsing messages.
