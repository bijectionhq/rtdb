# Trust subsystem

Spec: [trust.allium](../../spec/trust.allium) · Lean namespace: `RTDB.Trust` · Crates: `rtdb-crypto`, `rtdb-trust`, `rtdb-auth`, `rtdb-identity`, `rtdb-identity-aws`, `rtdb-tls`.

## Scope and invariants

`rtdb-crypto` owns canonical SPKI public keys, deterministic signed envelopes, AES-GCM, and HKDF-SHA256 over AWS-LC.
`rtdb-trust` owns `Principal`, `Right`/`RightSet`, capability proofs, root observations, and signing custody ports.
`rtdb-auth` owns native credentials, OIDC authentication, and rights-based capability admission against `rtdb-trust`; `read_footprint` grants metering only and never row access.
`rtdb-identity`, `rtdb-identity-aws`, and `rtdb-tls` own node certificate identity, AWS Private CA issuance, and verified rustls path validation.
`rtdb-tls` owns the runtime's one key-material format, PEM, and every certificate path validation; the runtime decodes no JKS or PKCS#12 store.
A Java keystore is converted to PEM once, offline, by `rtdb-source-import keystore`, which holds the Java keystore decoder (`rtdb_source_import::java_keystore`); the host refuses a `server.ssl.keyStore` setting `rtdb.server/java-keystore`.
No application-specific issuer topology and no Store-writer fence grant live in RTDB.

## Capability chains

A chain is a COSE_Sign1 link per hop under one grant root.
A root's rule is `Single { key }` or `Threshold(ThresholdRule)`, a k-of-n rule over 2 to 32 distinct keys, valid by construction.
The rule signs the chain's first link and every rotation of the root: one signature under a single rule, carried as its bare COSE_Sign1 bytes, and k to n by distinct keys under a threshold rule, carried as an array of two or more in ascending byte order; a duplicate signer is refused.
Each later link carries one signature by its parent's delegate.
A link's `parent_digest` is SHA-256 of the parent's signing domain, a zero byte and its deterministic CBOR content, so it does not depend on how many signatures the parent carries.
A leaf binds the SHA-256 of the client key's DER SubjectPublicKeyInfo.
The pool's `assignment` root's maximum scope is the pool.
Every link of a chain under it carries an access field (Read 1, Write 2, Shape 4, Recover 8), appended to the signed link as a tenth CBOR element, never wider than its parent's.
`rtdb_trust::access::Access` narrows the leaf's rights per verb: Read keeps reads and feeds, Write keeps appends and handoff, Shape keeps feeds of the assigned interval, forks and splits, and Recover keeps lifecycle Create, Fork, Restore and Drop.
A feed-key interval leaf admits a database request only when the named database's birth feed key lies inside it.
