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

## Node identity and client TLS

A process keeps one key for its life and obtains its certificate from the cell's issuance function; `rtdb_identity::Renewal`, one Active Object per process, renews it over the same key (24-hour certificates, inside the short-lived CA's 7-day limit) and installs each renewal into every consumer that copied the chain before it counts.
Its first attempt falls between `T_cert/3` and `5·T_cert/12`, and failures back off from 1 to 30 minutes with up to 50% jitter; both jitters are seeded by the key digest, so a pool started together spreads its renewals and a replay repeats them.
The schedule is RTDB's own (SPEC P6: hand-off precedes expiry), and `rtdb-identity` sits below `rtdb-log`, the only crate that binds Logkeeper, so it does not take `logkeeper_net`'s renewal constants; keepers renew on Logkeeper's schedule.
Known gaps, shared with Logkeeper: an established connection is not closed when its peer's certificate expires, and the resolver keeps presenting the last installed chain after it expires (the identity has no clock; the process has already handed off on `Expired`).
A node presents that same identity to its clients: `NodeIdentity::client_listener_config` resolves the current chain at each handshake, with optional possession-only client authentication and no session resumption.
`ClientDomain` is the DNS domain a cell's pools serve clients under; the issuance function (`RTDB_ISSUER_CLIENT_DOMAIN`, `PrivateCa`) and `LocalAuthority::serving` name `<pool>.<domain>` in every data pool certificate, and no control certificate.
No deployment carries a client certificate, client key or root password: clients trust the cell CA and carry a capability chain from a registered root of the pool.
Keepers verify node certificates by chain and URN, and RTDB verifies keepers' fence replies the same way (`CaIdentityVerifier` over the cell's anchors), so neither side caches the other's key and either may renew or rotate.

Before any TLS, the cell's internal ingress load balancer admits only the one `store_client` security group the deployment names, never an address range, so a workload sharing the clients' subnets but not their group (a guest-code sandbox) cannot open a connection (`aws/terraform/rtdb-cell`).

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

## Grant-root administration

A pool's roots live in its grant-root register, published only by `rtdb_trust::admin::TrustRootAdmin` (read, `RootSet::apply`, publish over the read tag).
The operator reaches it at the cell control listener: `rtdb grant-root show | register | widen | remove` opens one HTTP/2 connection there (`Dialer::dial_operator_http2`, ALPN `h2`) under a control-pool certificate and calls `rtdb.admin.v1` `ReadGrantRoots`, `RegisterGrantRoot`, `WidenGrantRoot` or `RemoveGrantRoot` (`rtdb_cell_api::root_admin::OperatorRootAdmin`, `rtdb_adapter_api::RootAdminClient`).
The control listener hands an `h2` connection to the root-admin service only for a certificate of its own cell's control pool, and each edit names the set's next version, so concurrent edits are refused rather than merged.
Bootstrap needs no stored secret: the issuance function issues the control-pool certificate to whoever holds the cell's control role (`rtdb.<cell>.control`, or a `control_principals` entry in `aws/terraform/rtdb-cell`), and that tenure is what registers a pool's first root.
A pool's own signer enters the set only through `rtdb due-signing-key`, which stages and re-opens the key through its custody before activation; a rotation signed under a root's current rule arrives as the admin request `rotate_grant_root`.

## Chain admission

pgwire and Flight SQL admit a chain under the node's trust roots whether or not `authn` has a rule for the connection, so a node whose `authn` names no account admits exactly the chains of its pool's registered roots.
