# Trust subsystem

Spec: [trust.allium](../../spec/trust.allium) · Lean namespace: `RTDB.Trust` · Crates: `rtdb-crypto`, `rtdb-trust`, `rtdb-auth`, `rtdb-identity`, `rtdb-identity-aws`, `rtdb-tls`.

## Scope and invariants

`rtdb-crypto` owns canonical SPKI public keys, deterministic signed envelopes, AES-GCM, and HKDF-SHA256 over AWS-LC.
`rtdb-trust` owns `Principal`, `Right`/`RightSet`, capability proofs, root observations, and signing custody ports.
`rtdb-auth` owns native credentials, OIDC authentication, and rights-based capability admission against `rtdb-trust`; `read_footprint` grants metering only and never row access.
`rtdb-identity`, `rtdb-identity-aws`, and `rtdb-tls` own node certificate identity, AWS Private CA issuance, and verified rustls path validation.
`rtdb-tls` owns the runtime's one key-material format, PEM, and every certificate path validation; the runtime decodes no JKS or PKCS#12 store.
A Java keystore is converted to PEM once, offline, by the import tool, which holds the Java keystore decoder (`rtdb_source_import::java_keystore`); the host refuses a `server.ssl.keyStore` setting `rtdb.server/java-keystore`.
No application-specific issuer topology and no Store-writer fence grant live in RTDB.

## Capability chains

A chain is a COSE_Sign1 link per hop under one grant root, with exactly one signature per link: threshold roots and multi-signature links are deleted.
A leaf binds the SHA-256 of the client key's DER SubjectPublicKeyInfo.
The pool's `assignment` root is a single key whose maximum scope is the pool.
Every link of a chain under it carries an access field (Read 1, Write 2, Shape 4, Recover 8), appended to the signed link as a tenth CBOR element, never wider than its parent's.
`rtdb_trust::access::Access` narrows the leaf's rights per verb: Read keeps reads and feeds, Write keeps appends and handoff, Shape keeps feeds of the assigned interval, forks and splits, and Recover keeps lifecycle Create, Fork and Restore.
A feed-key interval leaf admits a database request only when the named database's birth feed key lies inside it.
