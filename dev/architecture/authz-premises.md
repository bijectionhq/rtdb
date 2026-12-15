# Authorization deployment premises

The authorization guarantee starts with a correctly authenticated identity, trusted deployment policy, and a request that enters through the protected service boundary.
A proof of the authorization decision cannot establish those external facts.
The [Trust architecture record](trust.md) describes the credential and capability checks inside RTDB.

| Boundary | What RTDB assumes | What fails if the assumption is wrong |
| --- | --- | --- |
| Identity provider and JWKS | The configured issuer controls discovery, token issuance and refresh, and UserInfo. Its signing keys and any JWKS endpoints relied on by its validators belong to that issuer, with protected private keys and timely rotation and revocation. The issuer assigns stable subjects within its own namespace. | A compromised provider or accepted signing key can assert another subject or keep a revoked identity alive. RTDB can then apply the victim's legitimate grants to an impostor. |
| TLS trust roots | The operator provisions the intended CA anchors for issuer HTTPS and cell or peer identity, and clients verify RTDB's certificates against their intended roots and server name. Trusted authorities issue only for the corresponding endpoint or workload, and endpoints protect their private keys. Capability proof of possession binds the holder key to the authenticated connection. | A substituted or overbroad root can authenticate an impersonated provider, server or peer. An attacker in that trust domain can intercept credentials or replies, substitute identity evidence, or act with an impersonated node's authority. |
| OIDC audience | The identity evidence that backs each login and renewal is for the intended RTDB client and resource. The operator configures the exact expected audience and the issuer supplies truthful client and audience evidence. | Tokens or UserInfo intended for another client or resource can be accepted as proof for RTDB. Tenant and label checks then evaluate the wrong authority even if their decision procedure is correct. |
| Operator configuration | The operator controls configuration, secrets, policy and the privileged deployment identity. Issuers, endpoint hosts, login rules, account and tenant grants, trusted roots and operator rights reflect the intended deployment. An explicit development trust rule or open attachment policy is confined to its intended trust domain. | A broad grant or unsafe login rule can authorize access that tenant isolation otherwise refuses. An administrator with control of the configuration can replace trust material or grant themselves access. |
| Health and admin listener binding | Public health probes return only fixed process-health responses. Only the stage 5 finish-block handler still requires authenticated loopback access. Deployments preserve that boundary when wiring containers, sidecars and reverse proxies, and preserve the identity and authorization required by the cell control listener. | Forwarding a loopback operator listener can invalidate the configured reachability assumption and expose a credential prompt or plaintext Basic credentials across a shared network. A route that bypasses authentication or target authorization can disclose database names and expose maintenance operations. |
| Mutual TLS and peer identity | Cell and pool verifiers use the intended anchors and validate the cell, pool and role attributes they rely on. The issuing service gives a certified workload its own identity and each endpoint keeps its private key in its custody. | A wrongly enrolled node can exercise peer or control authority for another trust domain. A copied holder key can make that holder's capability usable on another connection. |
| Trusted time | The wall clock used for capability expiry reflects the intended deployment time within the tolerance of those checks. Monotonic time is the source for OIDC token lifetime, elapsed waits and lease freshness. | An incorrect clock can accept stale credentials or refuse live credentials and delay refresh. A valid time observation still needs the applicable root and revocation observations before RTDB can admit a request. |
| Root and Control records | The trust root authority and the Control log and registers expose authenticated state and ordered versions for the configured cell. The deployment preserves the root signing custody, durability of committed updates and authenticated routes to their authorities. | A forged, lost or rolled-back root or Control observation can resurrect revoked authority, misbind an attachment or omit a required tenant decision. Loss of a usable observation can refuse or stall legitimate service. |
| Embedded assembly and FFI | The process embedding RTDB owns its assembly, workspace and memory, and supplies trusted operator configuration and ports. Code with in-process access to the host can act with the authority that host gives it. | An untrusted caller running in the host process can bypass the external listener perimeter or inspect data and keys in memory. An embedding that forwards privileged operations inherits responsibility for its own caller boundary. |
| Loopback reachability | A loopback-bound listener is reachable only by the intended local trust domain. Host networking, socket sharing, forwarding and the deployment's proxy configuration preserve that assumption. | A remote request relayed over a trusted loopback hop can enter a local-only mode. On any intentionally forwarded operator route, the relay also becomes part of the credential and confidentiality boundary. |
| Cryptographic assumptions | Signature algorithms are unforgeable under the deployed keys, hashes resist collisions where used for identity or commitment, authenticated encryption preserves ciphertext integrity and confidentiality, and key generation has sufficient entropy. | A broken primitive or predictable key invalidates the corresponding evidence for identity, capability, ciphertext or history even when the authorization decision is correct. |

The current OIDC adapter exchanges credentials with the configured provider and trusts its HTTPS UserInfo response.
It requires a configured audience and matches it against the UserInfo `aud` at login and renewal.
Discovery validates an advertised `jwks_uri` against the egress grant, while the current login path relies on the provider for token validation.
Issuer-validated binding to the intended client and resource on every login and renewal remains an open authorization obligation.

## Root authorization qualification premises

The configured issuer's authenticated introspection result identifies the exact exchanged access token and attests its current active status, issuer, authorized client, resource, and subject.
Every proof boundary trusts only the pinned issuer HTTPS path and the issuer's authorized keys for a signed access token.
The deployment supplies a trusted wall-time interval and proves continuity across restart and takeover before reusing prior evidence.
The interval's lower bound governs issuance and its upper bound governs expiry.
Process-local monotonic proof and freshness cutoffs never extend for the same evidence.
The serving process measures elapsed proof lifetime from its trusted monotonic clock and rounds elapsed time up to the credential's microsecond resolution.
Reusing a signed proof after a process restart requires the owner to establish cutoff continuity or receive fresh verified evidence.

KMS protects each deployment assignment signing key.
Authenticated root streams preserve their succession and versions, and complete authenticated Control snapshots preserve every tombstone in the same authority lineage.
The placement and keeper owners authenticate the logical pool, database birth, active generation and exact deciding predecessor.
Carried folds preserve their predecessor's revocations and receipt bindings.
The original-scope model additionally assumes each observed binding and slot is authenticated and owned by the principal and issued key for the call.
Control accepts a receipt birth request only from a live certified data node, whose authenticated ingress supplies the exact actor and issued key over the protected peer channel.
The register provider supplies authoritative point reads and atomic create-if-absent, including across simultaneous Control replicas.
The same Control row selects the exact birth and immutable Native key horizon.
A later request body supplies no evidence for retiring that row.
Installation configuration binds Local identities to the desk's actual realm and OIDC identities to their exact proved issuers.
The host assembly protects the installation lifecycle port and does not expose it independently of proved administrative admission.
Deployment grants this directory's object access to Control and excludes it from pool-role listings.

Each old owner authenticates the complete inventory of its authority, including empty scopes and recoverable backups.
Each closure attestation identifies that inventory's exact predecessor and is issued only after the owner has durably fenced it, retired it, imported it, or put its unresolved state in quarantine.
Each successor owner attests the exact installed predecessor with the required terminal and receipt imports.
Opening the active cut after restore requires authenticated replay evidence through that installed predecessor.
The provider's conditional write orders the cell's activation record across Control replicas.
A fresh cell's first Control start relies on the complete register listing: every authority record lives under its evidence family's Control register, and data-host resources and serving holders exist only under a routed birth or a published grant root.
A pool signer provisioned before that start has signed nothing usable, because no database exists before a routed birth.
Data hosts read the grant-root register as written by Control, so its stream incarnation is the active cut's successor.
The managed bucket policy grants only Control access to the cut record and denies deletion of the record and its versions for every runtime role.

For F2, the owner supplies the exact birth, authority epoch and configured grant identity through its authenticated boundary.
The compiled preimage proof covers field separation after encoding canonical authority, actor and coverage inputs.
The separation of the resulting namespace addresses assumes collision resistance for both the field digests and the final digest.

The host assembly protects its internal authority and verifies mTLS role and node claims under the configured cell anchors.
Loopback development authority depends on the OS reporting the actual listener binding and transport peer.
The cryptographic premises are signature unforgeability over canonical domain-bound messages, collision and second-preimage resistance for authenticated digests, and authenticated encryption integrity and confidentiality with sound key custody, nonce uniqueness and sufficient entropy.

## Hosted AWS keeper storage

IAM is defense in depth.
RTDB's authorization decision governs access, and the authority that issues credentials must stop issuing them for a revoked scope.
An IAM document read-back establishes the installed configuration.
The provider can still evaluate a subsequent request against an earlier revision.
An operation denied under an independently confirmed grant is retryable `Unavailable` within the operation's existing bound.
No storage port yet carries that confirmed-grant fact, so every storage denial is the definite typed storage permission refusal and is never retried.

No keeper, node or follower role may list the hint or directory prefixes.
Absence is never inferred from a read: keepers provision the epoch-zero directory head and each zone's hint root with create-only writes, and a missing key under these roles reads as a typed storage denial.
A missing provisioned object is a permanent integrity failure, never an empty directory or zone.

## Compiler call-graph coverage

Each qualification profile identifies the actual linked service target and the enabled features of each contributing workspace crate.
Qualification takes per-crate compiler exports for the profile and requires the policy to account for every workspace crate in the export.
The MIR export preserves resolved calls, typed owned arguments, callbacks constructed in the function and compiler-reported external symbols.
The authorization walk starts each listener and separately callable egress entry without inherited authority.
A call to the decision function does not admit a sibling effect.
A protected consumer must take the exact reviewed authority type by value, and that type's target remains subject to its authorization and replay laws.
A queued handoff clears the caller phase so the receiving continuation must establish authority for its own effects.
This check assumes the policy covers all configured listener installations and all terminal effects of the audited ports for that profile.
Unresolved dynamic calls, escapes to external code and unknown destructor effects require a resolved edge or a named OPEN path and block qualification by default.
External code reaches workspace code only through the trait methods of the types it is instantiated with, the closures and coroutines it is handed, the destructors of its type arguments, and trait objects.
The export models the first three as edges in the calling context, so a reviewed external crate is a leaf, and a workspace value coerced to a non-workspace trait object stays unresolved until reviewed.

## Noninterference qualification

The embedded FFI pair invokes the actual ABI in the FFI crate, which depends on Host.
Its catalog lookup counter checks work before the attached database can be opened.
The configured embedded owner opening the same name exercises that counter.
The C cursor tests also compare release of the prepared Arrow batch and cached schema with and without the producing attachment at final delivery.

The host integration tests compare client-visible outcomes with the same caller and request in two worlds that differ only in hidden rows or an invisible tenant attachment.
They compare schemas, values, counts, logical work, protocol refusals, and plain EXPLAIN.
Dedicated OPEN cases let an invisible write advance the database position and compare native and Data observations that carry cuts.
The SQL probes use PostgreSQL wire, Flight SQL, and native Query.
Data exposes typed Read rather than SQL, so the Data probes use equivalent typed row and count requests, advertised definitions, describe, logical work, and typed refusals.
Flight catalog discovery and selection are exercised through a session bound at handshake.
Direct pgwire startup, Flight handshake, native Query and Data Read each have an open cross-tenant refusal comparison.

Timing is a non-goal.
The comparison excludes elapsed service time and timer durations.
SQL system-relation identity and schema checks include the metric relations, and the numeric metrics comparison remains tracked under S3.
The harness treats a statement without an ordering clause as an unordered collection and keeps duplicate rows.
The Cell directory and sealed feed controls count actual admissions of the pool log port and use the readable retained feed as a positive control.
The probe control compares public responses across absent and failed attachments and checks that even an authenticated scrape gets HTTP 404.
