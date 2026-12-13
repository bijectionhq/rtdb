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
| Health and admin listener binding | Public health probes return only fixed process-health responses. The health operator routes are enabled on loopback with authentication. Deployments preserve that boundary when wiring containers, sidecars and reverse proxies, and preserve the identity and authorization required by the cell control listener. | Forwarding a loopback operator listener can invalidate the configured reachability assumption and expose a credential prompt or plaintext Basic credentials across a shared network. A route that bypasses authentication or target authorization can disclose database names and expose maintenance operations. |

The current OIDC adapter exchanges credentials with the configured provider and trusts its HTTPS UserInfo response.
It checks the optional UserInfo `aud` against the configured audience when one is present.
Discovery validates an advertised `jwks_uri` against the egress grant, while the current login path relies on the provider for token validation.
Issuer-validated binding to the intended client and resource on every login and renewal remains an open authorization obligation.

## Noninterference qualification

The host integration tests compare client-visible outcomes with the same caller and request in two worlds that differ only in hidden rows or an invisible tenant attachment.
They compare schemas, values, counts, logical work, protocol refusals, and plain EXPLAIN.
The SQL probes use PostgreSQL wire, Flight SQL, and native Query.
Data exposes typed Read rather than SQL, so the Data probes use equivalent typed row and count requests, advertised definitions, describe, logical work, and typed refusals.
Flight catalog discovery and selection are exercised through a session bound at handshake.
Direct pgwire startup, Flight handshake, native Query and Data Read each have an open cross-tenant refusal comparison.

Timing is a non-goal.
The comparison excludes elapsed service time and timer durations.
SQL system-relation identity and schema checks include the metric relations, and the numeric metrics comparison remains tracked under S3.
The harness treats a statement without an ordering clause as an unordered collection and keeps duplicate rows.
