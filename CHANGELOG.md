# Changelog

Alle wesentlichen Änderungen an diesem Projekt, neueste zuerst.
Format orientiert sich an *Keep a Changelog*, Versionierung an *Semantic Versioning*.

## [1.0.0] – 2026-11-25

Erste veröffentlichte Fassung: vollständige Buchungsstrecke mit effektiv genau-einmaliger Wirkung.

### Kern

- Hexagonale Architektur in einem Maven-Multi-Modul-Projekt (`domain`, `application`, `adapter-in-*`, `adapter-out-*`, `app`, `load-generator`); Domäne und Applikation bleiben frei von Framework-Imports, abgesichert durch ArchUnit-Regeln.
- Buchungs- und Kontoendpunkte mit Bean Validation, byte-identischem Payload-Fingerprint (SHA-256) und HTTP-Idempotenz über `UNIQUE (account_id, idempotency_key)`; `409 Conflict` bei Optimistic-Locking-Konflikt, `503` + `Retry-After` bei `lock_timeout`.
- Transactional Outbox mit Relay über `FOR UPDATE SKIP LOCKED`, Retry mit Backoff, Per-Account-Ordering und `outbox_unsent_total` als Rückstandsmessung.
- Idempotenter Projektions-Consumer mit manuellem Ack, `processed_events` via `ON CONFLICT DO NOTHING` und Dedup-Metriken nach Ablehnungsgrund.
- Avro-Events mit Schema Registry (`FULL`-Kompatibilität) und evolutioniertem `LedgerBookingEvent` v2.
- Non-Blocking Retry-Topics (`@RetryableTopic`), DLQ `ledger.events.dlq` mit erhaltenen Rohbytes und Replay-Endpunkt.
- Keycloak 26 als OIDC-Resource-Server: Rollen-Allowlist, `404`-vor-`401`-Invariante für `/admin/**`, CORS; Vue-3-SPA mit OIDC PKCE.
- Observability: Prometheus-Metriken mit geschlossener Kardinalität, JSON-Logging mit validierter `X-Correlation-Id` über HTTP → Outbox → Kafka → Consumer → DLQ-Replay, Grafana-Dashboard mit acht Panels.
- Betrieb: Kustomize `base`/`overlays`, ResourceQuota, NetworkPolicies, RollingUpdate, Pod Security Standards (`restricted`), ArgoCD-GitOps, GHCR-Images mit Cosign-Signatur und CycloneDX-SBOM.

### Nachgewiesen

- Drei Lastläufe über je 100.000 Buchungen, Invarianten in allen Läufen erfüllt (10/10 Konten, centgenau deterministisch).
- 1.064,2 Buchungen/s ohne Ressourcenlimit; 84,8 Buchungen/s innerhalb eines Budgets von 1,5 vCPU / 1,5 GiB.
- Architektur, zehn ADRs, Betriebs-Runbook und Trade-off-Dokumentation unter `docs/`.

### Hinweis zur Historie

In zwölf Arbeitsphasen entstanden und am 25.11.2026 veröffentlicht. Die öffentliche Commit-Historie beginnt mit dem Stand der Veröffentlichung.
