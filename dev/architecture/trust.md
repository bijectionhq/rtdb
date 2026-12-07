# Trust subsystem

Spec: [trust.allium](../../spec/trust.allium) · Lean namespace: `RTDB.Trust` · Crates: `rtdb-crypto`, `rtdb-trust`, `rtdb-auth`, `rtdb-identity`, `rtdb-identity-aws`, `rtdb-tls`.

## Scope and invariants

`rtdb-crypto` owns canonical SPKI public keys, deterministic signed envelopes, AES-GCM, and HKDF-SHA256 over AWS-LC.
`rtdb-trust` owns `Principal`, `Right`/`RightSet`, capability proofs, root observations, and signing custody ports.
`rtdb-auth` owns native credentials, OIDC authentication, and rights-based capability admission against `rtdb-trust`; `read_footprint` grants metering only and never row access.
`rtdb-identity`, `rtdb-identity-aws`, and `rtdb-tls` own node certificate identity, AWS Private CA issuance, and verified rustls path validation.
No application-specific issuer topology and no Store-writer fence grant live in RTDB.
