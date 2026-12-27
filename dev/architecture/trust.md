# Trust subsystem

Spec: [trust.allium](../../spec/trust.allium) · Lean namespace: `RTDB.Trust` · Crates: `rtdb-crypto`, `rtdb-trust`, `rtdb-auth`, `rtdb-identity`, `rtdb-identity-aws`, `rtdb-tls`.

## Scope and invariants

The [authorization deployment premises](authz-premises.md) record the external trust assumptions and the consequences of violating them.
The [receipt-scope model](../../verification/rtdb/RTDB/Trust/ReceiptScope.lean) describes the root authorization cut's original-birth selection and exact retry rules.
The model holds the first Native horizon with the birth and requires ordered time strictly beyond that horizon from the original owner before clearing a retired receipt binding.
The [authorization call graph](../../verification/authz/README.md) checks compiled constructor sites alongside authority consumption and protected effects.
Client entrypoints can reach only reviewed client Permit constructors, and host maintenance minting is reachable only from host entrypoints.
The cell's [peer lifecycle read authority](read.md#answer-release-authority) admits reads inside the consumer of the exact request and grants no client release.
Session and held-delivery waits pass the previously admitted placement into the catalog's reopen monitor.
The monitor follows a reopen of that placement through a same-writer roll.
Bound session waits also check current credential and Read authority before entering the monitor.
The compiled recorded-write decision (`authorize_recorded_write`) selects the typed revocation verdict only when the authenticated event and current authority observation match the recorded provenance.
It assumes authenticated Control and receipt observations and models one full issued key at a time.

The AWS Private CA issuer and AWS HTTPS credential providers use the same outbound Smithy transport as storage and CloudWatch.
`rtdb_identity_aws::network::Aws` composes every AWS use of a process from one environment snapshot (pc-d29 slice 1).
It selects one closed credential source (`RTDB_AWS_CREDENTIALS`), acquires its first credential before any service client exists, and reuses that provider for refresh with no ambient chain.
`aws-config` is linked without `credentials-process`, so an executable profile, direct or nested, is refused while the profile chain is resolved.
Each service client receives an `rtdb_outbound::AwsScope` cut from the configured origin ceiling to its own service and region; ECS and EC2 credentials use RTDB's own typed metadata exchanges.
Their HTTPS trust comes from explicitly configured PEM anchors under exact Infrastructure grants.
Those grants also govern the AWS clients RTDB provides for Logkeeper's storage and segment-key custody.
The signed function URL has a separate HTTPS origin and trust bundle, and the cell CA anchors validate the node certificates returned by the issuer.
EC2 and ECS metadata use a typed Infrastructure target outside URL admission.
OIDC discovery and issuer-advertised endpoints use an HTTPS External grant scoped to the issuer host and configured endpoint hosts.
The configured issuer supplies the anchors for every exchange.
`rtdb_auth`'s private `IssuerExchange` binds that egress scope and anchor set once when the provider opens; discovery and every discovered token, introspection, UserInfo, JWKS and device endpoint become admitted `IssuerEndpoint`s, and no request site chooses a destination or TLS settings (pc-d29 slice 3).
The outbound transport admits the entire resolution before dialing, bounds response bytes and leaves redirects to the caller.
The pool reuses a connection within its admitted grant, origin and TLS settings once its response body is consumed.
Process composition passes each configured OTLP endpoint independently to `rtdb_outbound::binding::bind`.
Each exporter receives a POST port with the endpoint, protobuf media type, transport trust, timeout and response limit already bound.
Each destination owns its connection pool, including when a plaintext development endpoint is explicitly configured.
An invalid trace binding disables tracing.
Malformed metrics modules refuse configuration, including HTTPS without explicit anchors and plaintext with anchors.
The passive OTLP delivery function retries only through the original bound port and retains the budgeted payload until the last byte reference drops.

`rtdb-crypto` owns canonical SPKI public keys, deterministic signed envelopes, AES-GCM, and HKDF-SHA256 over AWS-LC.
`rtdb-trust` owns `Right`/`RightSet`, capability proofs, root observations, and signing custody ports.
`AdmittedCapability::observed_roots` returns a capability-bound observation with the resolved leaf-root generation and both register positions from one freshness-validated snapshot.
A root observation is fresh for `ROOT_SET_REFRESH` after its read began, counted through a host suspend (`rtdb_effects::HeldSince`), so a host that wakes later admits and signs nothing until it reads the roots again.
A write also passes a fence of data at its decision: `AdmissionRoots::require_current` (`rtdb_writer::writer::admission_roots`) refuses a Permit that was given under an earlier root set than the writer's node observes then.
Lean `RTDB.Trust.RootStaleness` states both bounds.
Rotation, removal and supersession are visible at the positions of their respective registers, while freshness and leaf expiry limit the use of an observation.
`rtdb_domain::principal_revocation` owns the passive cell-scoped terminal principal fold shared by Control observations and ordered admission.
The fold identifies new rows at the deciding predecessor in principal order and refuses conflicting row identities.
A row that is held never changes. The snapshot of Control and the ordered fold in a database's log take each row by one step, `RevocationRows::take`.
If one row cannot be read, is missing between two scans or disagrees with its key, the whole snapshot is unavailable, and nobody is admitted from it.
The answer is `unavailable` and not "revoked", because nobody knows what the row says.
Within one register assembly, each complete Control scan must preserve every identical row in the latest accepted snapshot for its cell.
The assembly serializes the comparison and acceptance, so completion of an older scan cannot remove a tombstone accepted while it was waiting.
Equal snapshots share the accepted value.
The database ordering task owns discovery and append order.
A passive Control read runs as a readiness input to the writer, which uses the next unassigned position for newly observed rows.
The authenticated TxBatch either carries an application decision with its trust rows or carries trust rows alone.
The database checkpoint preserves each row and its first local position across compaction, and rewind preserves the pre-rewind fold.
Holder work uses that ordered fold and can continue while discovery is pending.
`rtdb-trust` owns `Principal`: the account or admitted capability that acts, its configured policy, its rights and its stable actor.
It opens no connection, so an embedded database links it without `rtdb-auth`.
`rtdb-auth` owns native credentials, login rules, OIDC authentication and capability admission against `rtdb-trust`, and forms the principal of the account it proved.
A provider proof is renewed through the `CredentialRefresh` port of `rtdb-trust`, which `rtdb-auth` implements.
User-list and OIDC account logins require an explicit matching authentication rule.
OIDC startup requires a configured audience, a finite maximum proof age, a byte-exact issuer identifier and a pinned introspection endpoint.
Login and renewal submit the exact exchanged token to authenticated introspection, which must confirm active status, issuer, client, audience and subject.
UserInfo, when advertised, must agree on subject and audience.
Signed compact tokens require the access-token type and an RS256 signature under a matching key from the pinned issuer JWKS.
The verified issuer, client, audience and subject must agree with the token status and issuer configuration.
The monotonic cutoff is the earliest exchanged lifetime, configured proof deadline and validated issuer expiry.
The verified signed issuance time also bounds proof age.
The same token cannot renew beyond its existing cutoff.
Verified login results keep their renewable proof through configured admission, capability admission and watch subscription renewal.
A configured OIDC principal retains its renewable provider proof.
A head read, a page of a watch, a reply to a write and a page of a publication ask for the account again once the answer is ready, as a data read does.
`protocol::renewed::Renewed` is the only way to a release of the directory, of a feed and of a sealed page, and one release spends it.
RTDB hears of an account that its provider withdrew only when it renews the proof, so the last page leaves at most `maxProofAgeSeconds` and 30 seconds after the withdrawal.
The 30 seconds are the window of an answer that was already released.
The setting has no default and takes 1 to 86400 seconds, so up to 24 hours can be set.
All that came from one login shares its proof: many subscriptions make one request to the provider, and a refusal of that proof says nothing of a later login.
A refused renewal ends the answer at once.
A provider that gives no answer is not a withdrawal: a read is refused as unavailable, and a watch keeps its page back and asks once a second for up to two minutes, then ends as unavailable.
No page leaves in that time on any path, a retry or a new connection included.
A database token authenticates its own subject until its exclusive expiry.
A receipt namespace is an opaque `rtdb_trust::receipt_namespace::OwnerId`, and neither Trust nor the ledger knows which account, subject or key it stands for.
The receipt owner is derived from the verified subject or the configured account and incarnation.
A `!UserList` account is `rtdb_auth::LocalAccount { password, incarnation }`; a proved local `AccountIdentity` carries its incarnation, and `receipt_owner::Owner::LocalAccount` encodes name and incarnation, so a reassigned name is another key space while a password change is not.
`TenantSelector::Local` and `TenantMember::Local` carry that incarnation too, so tenant audiences, fence lineages, permit provenance and Control birth-binding owners name the person and never the name.
A record names its actor by one opaque `rtdb_domain::tenant::ActorKey` in place of the selector: the digest of the assigned key for a holder, and for a local or OIDC account SHA-256 over `rtdb.authz/account-key/v1`, one zero byte and the whole identity (`TenantSelector::actor_key`).
A tenant audience admits an opaque key that an account in it derives (`TenantSelectors::admits`).
Every decoder requires it and none falls back to the name; a local name without an incarnation is no tenant member and no stable actor.
`AuthConfig::policy_digest` binds every local account's incarnation beside the configured grant ids, and refuses a grant to a name the configuration does not list. A node outside a cell refuses it when it decodes its configuration.
A configured account has no rights on a database unless its grants name that database or include an explicit wildcard.
The decoder reads an optional erase flag beside access on each database grant.
It defaults to false and enters the policy digest through its own right bit.
`control: true` does not imply Erase. Beside an `access` that reads it adds the footprint read, because the kernel asks for the retained and restorable floors of its own database on the route of its account.
`config/stated_grant.rs` decides the rights of a grant and refuses one that contradicts itself, such as `erase: true` without all labels.
A `TRUST` rule gives a name without a proof the rights of that account, except what asks for a proved one: Erase, lifecycle orders, a raise of the history floor and the place in a tenant audience. The rule must state its `remoteAddress`, and `!OpenIdConnect` refuses it, because its grants belong to proved subjects.
On a cell node every configured decision holds only at the grant-root stream position that recorded the node's policy digest as the cell's latest revision (`PoolRoots::configured_position`).
A node whose digest differs is refused `rtdb.authz/configuration-drift` (`ForbiddenKind::ConfigurationDrift`, `ERROR_KIND_FORBIDDEN_CONFIGURATION_DRIFT`, Data `Refusal.configuration_drift`), a definite refusal clients alert on and do not retry; a stream with no recorded revision is `rtdb.multi/grant-roots`, unavailable.
The deployment makes drift impossible by construction: `rtdb-cell` renders its one `configured_access` input into Control's `configuredAccess` and into the contract that it passes to its pools, which every node, home or member, takes as its engine `authn` (the launcher appends it after any engine secret, so a secret cannot replace it).
UserList membership SQL is compiled at configuration load and contributes its expanded grants to the recorded policy digest.
Client SQL `GRANT` and `REVOKE` refuse before binding and leave those grants untouched.
An operation without a row filter requires unrestricted reader scope after checking the required right, of a capability as of a configured account.
Public-only grants and selected label grants receive the same typed `Unsupported(row-visibility)` refusal at that boundary.
Session admission, exact replicas, owner feeds and sealed reads use the admitted scope to enforce the grant's visibility.
Client admission also checks the database attachment's tenant policy.
The immutable birth or ordered first publication owns the tenant audience.
An attachment holds the resolved tenant fact as an immutable value for its lifetime.
A missing or hidden tenant fact denies admission.
A bearer matches the cell and stable subject authenticated by the issuer.
The tenant check intersects the configured name grant or the capability's coverage, rights and validity.
Trust checks database capability uses against the attachment's exact birth key, database id and logical pool, with all requested rights required together.
Session admission and Data binding use that same check.
Trust constructs a non-cloneable capability decision bound to the exact database target and required rights.
Data and Session retain the bound decision and re-admit the same use before subsequent protected phases, with root positions covering the original observation.
This capability decision currently covers root registers and credential expiry.
The terminal Control snapshot and ordered predecessor evidence remain separate cutover work.
Exact-replica enrollment provides the authenticated cell, logical pool, database birth and immutable publication audience.
Pgwire authenticates and admits the database before it checks the requested installation.
Flight's initial placement and Native's named catalog lookup use Session's admitted name resolver.
The hosted Data catalog and the Cell pool resolver return the same missing-binding response whether a database is absent or its tenant policy excludes the caller.
Native compares the enrollment with the read attachment's database id, birth key and logical pool before opening a read.
Session checks the publication audience for every exact replica reader, and a token requires the enrolled cell as well as the shared exact database check.
Cell-heads reads and pool attachments use the same policy for a database birth.
Capability Route and sealed-feed admission check the proved member against the published audience before reading protected route or archive evidence.
An authenticated member check also precedes a departure lookup that may disclose a destination.
Pool readers receive the same typed Gone refusal for an absent name and a denied attachment.
The process probe listener accepts unauthenticated GETs for started, alive and ready.
The probe source receives only the listener shutdown token and returns fixed process status independent of attachments.
The listener starts serving with the role and readiness ends when the listener starts draining.
The listener has no scrape route, even for an authenticated loopback caller.
Only configured push exporters publish metrics.
`read_footprint` grants metering only.
The retired `assert-reader-scope` right is refused in rights masks and names.
`rtdb-identity`, `rtdb-identity-aws`, and `rtdb-tls` own node certificate identity, AWS Private CA issuance, and verified rustls path validation.
`rtdb-tls` owns PEM key-material loading and the certificate path validation used by RTDB's node identity and outbound HTTPS client.
No application-specific issuer topology and no Store-writer fence grant live in RTDB.

## What Trust does not interpret

An application that embeds RTDB owns its principals, its grants, the authority of what its handlers do and its delegation policies.
Trust checks storage access: a verified right on an exact database birth.
One value of the caller crosses that boundary, and Trust carries it without reading it:

| Value | Made by | What Trust does with it |
|---|---|---|
| `receipt_namespace::OwnerId` | `rtdb_trust::principal::receipt_owner` | It is the namespace of the owner's receipts. Trust knows no account, subject or key behind it. |

A committed write is never judged again.
Its record says who admitted it, and an application that must not act on the work of a revoked actor reads that and decides for itself.

Trust still holds more than coarse storage access.
The access bits name lifecycle operations and copy publication binds a client's consent to the requested birth.

## Node identity and client TLS

A process keeps one key for its life and obtains its certificate from the cell's issuance function; `rtdb_identity::Renewal`, one Active Object per process, renews it over the same key (24-hour certificates, inside the short-lived CA's 7-day limit) and installs each renewal into every consumer that copied the chain before it counts.
Its first attempt falls between `T_cert/3` and `5·T_cert/12`, and failures back off from 1 to 30 minutes with up to 50% jitter; both jitters are seeded by the key digest, so a pool started together spreads its renewals and a replay repeats them.
RTDB's renewal schedule follows SPEC P6, which requires hand-off before expiry.
Keepers use Logkeeper's renewal schedule.
RTDB mutual TLS peers reauthenticate on every connection and stop using the channel at the earliest expiry in the presented chain.
The passive network decorator supplies a per-end fault plan to Logkeeper’s `SimWire` below TLS.
A stalled write consults the plan again before any byte can reach the peer.
The transport contract case `delayed_write_reconsults_before_passing_any_byte` schedules a sever there and observes EOF without a prefix.

The transport pairs the wall sample with ticks on both sides and derives the deadline from the earlier tick.
It counts the same lifetime through a host suspend from before the wall sample, so a channel that slept past its peer's certificate closes at the wake even if the wall clock was stepped back.
Once a protected read, write, flush or shutdown observes a terminal clock sample, every subsequent I/O poll on that handshake refuses.
Terminal closure wakes the other I/O direction even if its monotonic timer has yet to reach the deadline.
`rtdb_identity::network_caps::CellAdmission` admits every Cell peer listener and dialer stream to a `CellChannel` that holds the verified same-cell peer and the handshake's single terminal lifetime; Cell handlers and peer extensions receive only that channel.
`OperatorAdmission` authenticates a named operator on a separate socket and supplies the certified name, cell, public key digest and chain cutoff to `OperatorActor::from_handshake`.
Control advances that Permit at each dispatch, receipt, owner effect and reply release under the accepted terminal revocations.
Identity issues separate job and cache capabilities over the existing dedicated mutual TLS endpoints.
Each listener admits the data pool's certified member class, which covers both nodes and workers.
Each dial proves the membership-selected process and any advertised writer key at the same paired verification sample.
The job and cache dispatchers recheck the channel before acting on a decoded frame and use protected I/O for the reply.
A decoded reply must still pass the channel's lifetime check at the requester.
The resolver presents the installed chain, and the process hands off before the installed identity expires.
A node presents that same identity to its clients: `NodeIdentity::client_listener_config` resolves the current chain at each handshake, with optional possession-only client authentication and no session resumption.
AWS IAM attests the caller's task role and account.
The home account alone may name Control, and a member role must name a pool in its own account namespace.
The issuer reads the caller's durable cell account record before issuing or renewing and proceeds only when it observes Open.
A storage denial of that read, or of the pool's PoolDomain read, is the definite typed `rtdb.storage/permission-denied` refusal, answered 403 and never retried; the issuer never lists to turn a denial into absence.
Closure affects subsequent admission observations, and a previously issued certificate expires under the usual certificate lifetime.

A certificate names `{node, cell, pool}` and, for a read follower or a stateless analytical reader alone, its role (`rtdb_identity::PoolRole`, `urn:rtdb:role:follower` or `urn:rtdb:role:analytical-reader`, from the task role `rtdb.<cell>.<pool>.follower` or `.analytical`); the issuance function decides the role from the caller's task role, so no process takes it from its configuration (Pass M; the deploy lane reverses the "never a role" rule for this one role, recorded in DEVIATIONS).
The right to write is stated, never inferred: a data-pool certificate carries `urn:logkeeper:role:writer` for a member and `urn:logkeeper:role:reader` for the two reading roles, and one that states neither, both or the wrong one is refused at decode (`pool_role::stated`).
Verus `pool_role` states these decisions: a role is read only from exactly the names that its own certificate has, and a node or a worker runs only under a certificate that states the writer's access (`only_a_member_runs_a_writer`).
The processes of the reserved pools `control`, `ingress` and `keepers` have kinds of their own (`PoolRole::of_pool`), so no check for `PoolRole::Member` admits them, and `NodeIdentity::member` gives them no right to write.
A data-pool certificate also carries `urn:logkeeper:scope:<d>` for its storage domain, and RTDB, as Logkeeper, reads no identity from one that lacks it.
The local authority names the domain `local` where the subject names none.
It states its Logkeeper access once, `urn:logkeeper:role:writer` for a pool member and `urn:logkeeper:role:reader` for a follower or an analytical reader, and a keeper refuses one that states none.
The keeper transport checks this domain against the node's key home before it opens.
The follower role stays in the RTDB URI namespace when the subject uses Logkeeper's node, cluster, group and scope URIs.
The issuer reads the create-only `PoolDomain` record for the authenticated role's pool on every issue and renewal.
It refuses signing on missing or unreadable evidence or when the read binding differs from `RTDB_ISSUER_STORAGE_DOMAIN`.
The CA's API-passthrough template uses the issuer's names, and the control, ingress, and keeper certificates carry no scope SAN.
RTDB reserves control and ingress and checks the pool kind both when it issues a certificate and when it assembles a Logkeeper client.
Logkeeper reserves keepers and derives a data caller only from a named scope and an explicit reader or writer role.
A control or ingress certificate states neither and gives no Logkeeper caller.
Logkeeper's `San` and `Sans` write and read every `urn:logkeeper:` name, so `rtdb-identity` has no parser of its own for them.
It reads the rest, which is one RTDB role or nothing, and maps the typed names onto its narrower ones.
A keeper authenticates with the configured home-account EC2 instance role and submits a signed PKCS #10 CSR with one `urn:logkeeper:zone:<id>` URI read from IMDS `placement/availability-zone-id`.
The issuer reads the caller's EC2 instance ID from the authenticated role session and checks the requested ID against `DescribeInstances` in the issuer's region through a pinned AWS transport grant.
The issuer derives the keeper node UUID from the account, region and instance, and stamps the node, cluster, `keepers` group and one matching zone URI itself.
Renewal repeats the same attestation against the instance's fixed placement and leaves the node ID and zone unchanged.
The keeper launcher uses IMDSv2 to obtain the AZ ID and credentials for the cell's EC2-only instance role.
It signs the request to the RTDB issuer function URL and authenticates that endpoint with its configured HTTPS anchors.
The instance role's two Lambda actions are confined to the issuer URL and IMDSv2 role credentials from a home-region instance.
Bootstrap persists the issuer's node UUID and verifies the returned certificate's cell trust chain, key and complete SAN set before serving.
Renewal repeats those checks over the same key and local AZ ID before atomically installing the certificate.
Zone claims from other roles, ambiguous claims, account-local AZ names, and claims inconsistent with EC2 placement are typed issuance refusals.
`ClientDomain` is the DNS domain a cell serves clients under.
The issuance function and `LocalAuthority::serving` name `<pool>.<domain>` in data pool certificates and `*.<domain>` in the home account's ingress certificate.
Pgwire and direct pool listeners use `rtdb_net::tls::validation::optional_client_possession` to prove the client's in-memory key.
On the edge's single TLS port, a ClientHello must offer exactly one protocol.
The edge splices `postgresql` unchanged to the advertised front of a member of the SNI pool.
Only `h2` terminates under the ingress wildcard.
The cell HTTP/2 ingress also verifies the client certificate's issuer and scope using the client trust configuration of its own certified cell.
The certificate's URI SANs name the cell and each authorized pool.
[Capability metadata](../../rust/crates/trust/src/capability.rs) defines the header name and encoded value budget for clients, ingress and feed registrations.
The selected pool still admits each protected RPC's capability chain against the TLS client key.
Keepers verify node certificates by chain and URN, and RTDB verifies keepers' fence replies the same way (`CaIdentityVerifier` over the cell's anchors), so neither side caches the other's key and either may renew or rotate.
Two sets of anchors decide two questions.
`deployment.trust` decides who may connect and judges every reply of this moment, and `deployment.cloud.retiredTrust` adds former CAs, each with the time it was retired, for retained evidence alone.
A former CA belongs in `retiredTrust` on every process of the cell and never stays in `deployment.trust`.
The verifier keeps the two questions apart: `now()` judges a fresh keeper reply under the live CAs only, and its `kept_*` methods judge retained evidence under both sets.
`EvidenceVerifier` in `rtdb-deploy` holds both and is the only reader of the second set, which never enters an identity, a TLS configuration or an operator check.
It accepts a signature under a retired CA only if its stated time is no later than the retirement, so a live signature under a retired CA is refused.
Logkeeper's `CaEvidenceVerifier` judges both sets and refuses at the start a retirement in the future or before the CA's own `notBefore`, a CA named twice and one whose key is still live.
No signature binds the stated time, so the list does not protect against a leaked key: write access to the registers and buckets does.
When no configured CA certifies the signer of refused evidence, the process log names the CA once and says that a retired CA belongs in the retired list and never back in the trust bundle.
`rtdb_identity::cell_authority::CellAuthority` is the same judgement for a client of a cell, which has no deployment to read.
It takes two PEM lists: today's CAs, and every CA that certified evidence the cell still retains.
The first alone judges a reply of this moment, and the second judges retained evidence.
A second list that omits one of today's CAs is refused.
It is Logkeeper's `EvidenceVerifier` over `CaIdentityVerifier`, so a client passes it to `WriterSegment::decode_history` and to `rtdb_adapter_api::evidence`, and reads no `urn:logkeeper:` name itself.
The client knows no time of retirement, so unlike a node it accepts a former CA for any time that the signer states.
Keepers judge predecessor evidence and their pool's directory under their bundle and a list of retired CAs, which RTDB's keeper module does not set ([why](logkeeper-verifier-split.md)).

### Store network admission

`StoreIngressAdmitsOnlyTheStoreClientGroup` applies where the client opens TCP 5432.
In the serving VPC, the internal NLB admits only the cell's `store_client` group.
The cell creates that group alongside the NLB so it follows the serving VPC and starts with no members or unrelated permissions.
The deployment attaches the exported group only to authorized client interfaces.
The ingress task admits traffic and health checks only from the NLB group.

The deployment contract includes Store clients elsewhere in the trusted transit domain.
The serving VPC can belong to a member account, and the transit topology includes peered gateways across which [security group references do not work](https://docs.aws.amazon.com/vpc/latest/tgw/tgw-vpc-attachments.html).
Neither a shared DNS zone nor a route grants Store access.
A remote client instead joins the single `store_client` group created alongside its VPC's PrivateLink interface endpoint.
That endpoint enforces group membership before forwarding to the same NLB.
[AWS evaluates PrivateLink traffic at the NLB by client IP](https://docs.aws.amazon.com/elasticloadbalancing/latest/network/load-balancer-security-groups.html), so the cell disables that evaluation for PrivateLink traffic alone when it provisions the service.
The service permits requests only from named provisioning roles and requires separate cell acceptance of each endpoint created by `rtdb-cell/modules/store-endpoint`.
The deployment must control group attachment, endpoint changes and acceptance in both accounts for the life of the connection.
Removing a role's [endpoint service permission](https://docs.aws.amazon.com/vpc/latest/privatelink/configure-endpoint-service.html) leaves existing connections intact, so revocation includes deleting the endpoint or rejecting its connection.

## Database credentials

On gRPC and Flight SQL a TLS client can use the configured local account named by mtls- followed by its public key digest in lowercase hex.
The standard Authorization bearer field carries a single unpadded base64url COSE Sign1 credential.
The cell issuer signs the subject, target coverage, rights, issuance and expiration directly.
The verifier checks its signature, cell, pool, key version, lifetime and target.
The maximum lifetime is five minutes.
A pool signer issues only thirty-second tickets for an exact database birth.

Configured database roles provide read, read and write, handoff, or denial.
Control and erase require explicit grants.
A READ role can list qualified tables in tables.
Only typed reads with explicit allowed predicates can use this role.
Other endpoints require their own database-wide authority.

Application delegation and row or label authorization belong to the application kernel.
Request digests, stored events, receipts and change pages omit client authorization evidence.
A feed uses its opening principal for all interests.

## Footprint reads

`RetainedFootprint`, `TableStorageTotals`, `RetainedFloor` and `RestorableFloors` ask the audience of each database, as every read of its rows does.
A `Coverage::Cell` grant alone therefore tells nothing about a database of another tenant.

A deployment can restrict census readers to its configured issuer.
Do not list `assignment` for the sake of one client: every leaf below that root with `ReadFootprint` would read every tenant.

A caller with the right to footprints is refused `Unauthorized { outside_footprint_audience }` for a database outside its audience, for one that its grant does not cover and for one that does not exist.
`RetainedFootprint` and `TableStorageTotals` answer one entry for each named database, in request order, so a refused database is told and no partial sum passes for the whole.
A database that the grant covers in a pool outside its pool ceiling is refused `Unauthorized { outside_pool_ceiling }`, and the pool is not named.

## Whole-cell route grants

`RouteChanges` and `RouteSnapshot` ask no audience, because a router has to know every id.
Read on the whole cell is their only proof.
Such a grant reveals the id of every database of every tenant in the cell, the pool of each one, when it was claimed, moved or ended, how many there are, and which pools are closed.
It reveals no name and no row, and `Coverage::Database` or a key interval never reaches it.
It belongs to a router that the operator runs, never to a tenant.

## Signing custody

Genesis sets the verification key for signed database credentials.
A pool holds its signing key in custody and publishes verification material for database evidence.
The signing monitor also observes the configured policy digest and refuses stale observations.

## Operator identity

The [operator plane](control-plane.md#network-planes) terminates at Control.
Operators are their own identity class, distinct from every process identity.
The issuance function certifies an operator from its IAM role `rtdb.<cell>.operator.<name>` with one `urn:rtdb:operator:<cell>/<name>` URI, under the same cell CA and certificate lifetime as process identities, and only for the home account.
An operator name uses one to 64 lowercase ASCII letters, digits, underscores or hyphens.
The names `node`, `worker` and `follower` stay reserved to the process roles of a data pool named `operator`.
The operator leaf has client authentication usage only.
An operator certificate names no pool, node or storage domain, and a process certificate never names an operator.
The control process's operator listener admits only operator certificates of its own cell, and `rtdb_trust::operator::authorize` admits each operator RPC for that named operator into a `Permit` bound to the request's typed target, effect and digest.
The receipt and audit principal is `operator.<cell>.<name>`.
The terminal revocation digest is SHA-256 over `rtdb.authz/operator/v1`, one zero byte, the eight-byte big-endian cell length, the cell bytes and the name bytes.
Revocation follows the name across key changes and certificate renewals.

### Recorded authority

The operator interface has no principal revocation or issuer management calls.
The internal policy snapshot still carries terminal principal records used by the writer.
## Opaque scope isolation

RTDB knows no information-flow policy.
Labels as a policy, clearances, families of readers and what may be told to whom belong to the kernel of the caller, which decides them before it calls RTDB.
RTDB holds two mechanical invariants over bytes that the caller chose, and it compares those bytes for equality and nothing else.

**Rows by scope.**
A table can declare a tag column (`ScopeTagColumn`), and the cell of a row in it is the row's `ScopeTag`.
Every read takes a `ScopeFilter`, and there is no read without one: `Scoped` admits the rows whose tag is in its `ScopeSet`, `PublicOnly` admits only tables without a tag column, and `Unrestricted` admits every row.
A row without a tag, or with an empty one, in a table with a tag column is admitted by `Unrestricted` alone.
`RowAccess::admits` is the one membership test, and `scope::reach` proves it.
A filter can only be narrowed (`ScopeFilter::narrow_to_read_labels`), and narrowing admits no row that the wider filter did not.

A row outside the filter is not returned, and the reply does not depend on it.
The operators of a request charge their `Workspace` only for admitted rows, so neither its refusal nor `Workspace::peak` tells of another row.
Statistics, routers and counts that follow from every row of a place are opened only where the filter admits the whole place (`reader_reach`), and `AccessPredicate` withholds from a plan receipt what follows from data in any other read.
A write to state that has no tag, such as a fence or a global, needs every scope (`scope_ceiling`).
A decision that would rest on rows outside its `DecisionScope` refuses before it reads one ([Protected row authority](#protected-row-authority)).

**Keys by identity.**
A row can carry erasure units, and `KeyId` is the opaque identity of one: the digest of the bytes that the caller chose.
An erase closes `KeyId`s, and a single-compartment cold object seals under a keyring that is derived from its `KeyId` (`rtdb_keys::compartment`).
RTDB does not ask what or whom a unit stands for.

| Type in `rtdb-value` | Meaning |
| --- | --- |
| `scope::ScopeTag`, `scope::ScopeSet` | The bytes that a row carries, and a set of them |
| `scope::ScopeGrant` | The scopes that a caller may read, and those that it may write |
| `scope::ScopeFilter` | What a read admits |
| `scope::DecisionScope` | What a transaction decision reads and writes under |
| `scope::ScopeTagColumn` | The column of a table that holds the tag |
| `key_id::KeyId` | The identity that an erase closes |

`ScopeTag` and `ScopeSet` are aliases of byte vectors and their sets, so the compiler does not keep a tag apart from other bytes.
The wire and the stored formats still say `visibility` for the tag column, `label` for a tag and `DISALLOWED_BY_DISCLOSURE` for a plan that the filter refuses.

## Database roles

A configured role grants database access or names the tables readable by typed requests.
Table grants require explicit predicates for all referenced tables and confer no database-wide rights.
### What a caller is told of its rights

`Principal::holdings` is all that a caller holds before it names a target, and `rtdb_grpc::caller` tells it to that caller in the `Capabilities` of `rtdb.v1` and of `rtdb.data.v1`.
It holds the grants of an account by database, or the rights, the reach and the lifecycle orders of a capability. Nobody is told of another caller.
`all_places` is true exactly where the reader scope is unrestricted, so a grant of all labels without ReadProtected is not enough.
A right that waits for a birth is listed apart, because the caller has it only where a birth names it.
A node whose configured policy the cell did not record refuses an account here too, since it refuses every other call of that account.
The answer admits nothing: each call is judged again. The grant to administer databases belongs to the host's `DatabaseAdminAuthority` and is not in it.

### Original receipt disclosure

The pool node rechecks the principal's tenant admission and write authority against the original birth.
A fresh quorum round must cover the first claim in that log.
The recorded slot fixes the lookup coordinates while current visibility governs projection.
Control reclaims the actor's binding and the node rechecks disclosure before returning the result.

## Text in logs

A process's log outlives the erasure of a row, so no log line can quote one.
The shell rule `plaintext-egress` refuses a log line that prints an error's text, and any `main` that does not first install the panic hook of `rtdb_effects::panics`.
The rule reads names in the source.
An error held under a name that it does not list passes it, and so does an enum whose text quotes a value.
A proposal, not built: split `Anomaly` into a code that can be printed and a message type without `Display` or `Debug`, so that only the code that answers a caller can read the text and the compiler replaces the rule.

Some ends of a process never reach the hook, and print this:
- A failed allocation prints its size, and a stack overflow prints the name of the thread.
- A second panic during an unwind reaches the hook and then aborts. A panic inside the hook itself prints its own text, and the hook formats only the place, the thread and the stack.
- The C code of `aws-lc`, `ring`, `zstd` and `mimalloc`, and the C library, can abort with a message of their own. A C assertion prints its source text, file and line, and an allocator an address or a size. Their sources were not read for this.
- A core dump would hold everything. Every `rtdb` command and the identity issuer turn it off before they read an argument (`rtdb_effects::core_dumps`), and stop if they cannot. An embedded engine leaves the setting to its program, unless the plaintext cache is on.
