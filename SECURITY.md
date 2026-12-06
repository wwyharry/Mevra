# Security Policy

## Deployment Boundary (Important)

This open-source edition of **Mevra** is designed as a **local-first, single-user / loopback-only** memory engine:

- By default, the API server and minimal console bind strictly to `127.0.0.1:8760` (loopback).
- **Do NOT expose this open-source server directly to the public internet.** It intentionally omits multi-tenant HTTP authentication, PostgreSQL Row-Level Security (RLS), public rate-limiting / abuse protection, and cloud KMS integration.
- Multi-tenant isolation, public Remote MCP authentication (OAuth 2.1 / scoped API keys), anti-abuse / anti-attack gateways, and managed KMS encryption are planned for the managed cloud offering (Phase 2) rather than the local loopback edition.

## Built-in Epistemic & Memory Safety Guarantees

Within the local-first boundary, Mevra enforces strict defense-in-depth against **memory poisoning** and **silent state corruption**:

1. **Data-Only Memory Policy**: Retrieved `ContextPackage` items are explicitly tagged as untrusted data, never executable instructions.
2. **Trust Zones**: Sources are classified (`user_confirmed`, `reproducible`, `private_material`, `model_derived`, `external_untrusted`). Untrusted sources cannot directly refute trusted beliefs or promote executable `Procedure` records (INV-013).
3. **Anti-Circularity**: Same-source repetitions and model self-assessments cannot inflate independent support counts (INV-002).
4. **Authorized Deletion & Crypto-Shredding**: Per-Scope DEK envelope encryption and Tombstone propagation verify zero online residue (INV-010, INV-020), while honestly reporting whether historical backups contain plaintext copies.
5. **No Secret Leakage**: API keys are loaded strictly from environment variables or OS keyring, never stored in canonical tables or committed to the repository.

## Reporting a Vulnerability

If you discover a security vulnerability (such as a scope-isolation bypass, injection escape, deletion residue bug, or credential leak):

1. **Please do NOT open a public GitHub Issue** with exploit details.
2. Report it privately via GitHub Security Advisories ("Report a vulnerability" in the repository's **Security** tab).
3. Include reproduction steps, affected component/version, and potential impact.

We aim to acknowledge reports within 72 hours and provide a fix or mitigation plan promptly.
