------------------ MODULE IdentityAndMembershipConcurrency ------------------
\* Cell membership agent lifecycle, gossip & dispatch probe coalescing,
\* serialized route appender commit/retire/drain, terminal principal revocation
\* snapshots, mTLS network capability renewal, trust-root rotation/following,
\* OIDC/AWS credential refresh, and identity issuer concurrency protocol for:
\* rust/crates/cell-membership (dispatch.rs, membership.rs, membership/agent.rs,
\*   membership/gossip.rs),
\* rust/crates/cell-records (records.rs, records/receipt_clock.rs,
\*   records/routes/appender.rs, records/terminal_principal_revocations.rs),
\* rust/crates/identity (network_caps/cell.rs, network_caps/members.rs, renewal.rs),
\* rust/crates/trust (trust_roots.rs, trust_roots/follower.rs),
\* rust/crates/deploy (aws_credentials/refresh.rs, providers.rs),
\* rust/crates/auth (oidc.rs, password.rs),
\* and rust/crates/identity-issuer (main.rs).
EXTENDS Naturals, FiniteSets

CONSTANTS Members, MaxVersion

VARIABLES
  memberState,    \* Membership agent state: "joining", "live", "withdrawing", "ended".
  memberLeaseGen, \* Monotonic lease renewal generation per member.
  appenderState,  \* Serialized route appender state: "idle", "committing", "drained".
  drainRequested, \* Whether route appender drain/retirement has been requested.
  trustVersion,   \* Current cell/pool trust-root version.
  credVersion,    \* Trust version under which each member's credential was issued.
  credValid,      \* Whether each member's current credential/grant is valid.
  revocationSnap, \* Latest complete terminal principal revocation snapshot version.
  probeInFlight   \* Whether a coalesced dispatch/membership probe is running.

vars == <<memberState, memberLeaseGen, appenderState, drainRequested, trustVersion, credVersion, credValid, revocationSnap, probeInFlight>>

MemberStates == {"joining", "live", "withdrawing", "ended"}
AppenderStates == {"idle", "committing", "drained"}

TypeOK ==
  /\ memberState \in [Members -> MemberStates]
  /\ memberLeaseGen \in [Members -> 0..MaxVersion]
  /\ appenderState \in AppenderStates
  /\ drainRequested \in BOOLEAN
  /\ trustVersion \in 1..MaxVersion
  /\ credVersion \in [Members -> 0..MaxVersion]
  /\ credValid \in [Members -> BOOLEAN]
  /\ revocationSnap \in 0..MaxVersion
  /\ probeInFlight \in BOOLEAN

Init ==
  /\ memberState = [m \in Members |-> "joining"]
  /\ memberLeaseGen = [m \in Members |-> 0]
  /\ appenderState = "idle"
  /\ drainRequested = FALSE
  /\ trustVersion = 1
  /\ credVersion = [m \in Members |-> 0]
  /\ credValid = [m \in Members |-> FALSE]
  /\ revocationSnap = 0
  /\ probeInFlight = FALSE

EnterMember(m) ==
  /\ memberState[m] = "joining"
  /\ ~drainRequested
  /\ memberState' = [memberState EXCEPT ![m] = "live"]
  /\ memberLeaseGen' = [memberLeaseGen EXCEPT ![m] = 1]
  /\ credVersion' = [credVersion EXCEPT ![m] = trustVersion]
  /\ credValid' = [credValid EXCEPT ![m] = TRUE]
  /\ UNCHANGED <<appenderState, drainRequested, trustVersion, revocationSnap, probeInFlight>>

RenewMemberLease(m) ==
  /\ memberState[m] = "live"
  /\ memberLeaseGen[m] < MaxVersion
  /\ memberLeaseGen' = [memberLeaseGen EXCEPT ![m] = @ + 1]
  /\ UNCHANGED <<memberState, appenderState, drainRequested, trustVersion, credVersion, credValid, revocationSnap, probeInFlight>>

RenewCredential(m) ==
  /\ memberState[m] = "live"
  /\ credVersion' = [credVersion EXCEPT ![m] = trustVersion]
  /\ credValid' = [credValid EXCEPT ![m] = TRUE]
  /\ UNCHANGED <<memberState, memberLeaseGen, appenderState, drainRequested, trustVersion, revocationSnap, probeInFlight>>

\* Observing a trust-root rotation immediately invalidates previously admitted grants.
RotateTrustRoot ==
  /\ trustVersion < MaxVersion
  /\ trustVersion' = trustVersion + 1
  /\ credValid' = [m \in Members |-> FALSE]
  /\ UNCHANGED <<memberState, memberLeaseGen, appenderState, drainRequested, credVersion, revocationSnap, probeInFlight>>

ObserveRevocationSnapshot ==
  /\ revocationSnap < trustVersion
  /\ revocationSnap' = trustVersion
  /\ UNCHANGED <<memberState, memberLeaseGen, appenderState, drainRequested, trustVersion, credVersion, credValid, probeInFlight>>

StartProbe ==
  /\ ~probeInFlight
  /\ probeInFlight' = TRUE
  /\ UNCHANGED <<memberState, memberLeaseGen, appenderState, drainRequested, trustVersion, credVersion, credValid, revocationSnap>>

FinishProbe ==
  /\ probeInFlight
  /\ probeInFlight' = FALSE
  /\ UNCHANGED <<memberState, memberLeaseGen, appenderState, drainRequested, trustVersion, credVersion, credValid, revocationSnap>>

BeginAppenderCommit ==
  /\ ~drainRequested
  /\ appenderState = "idle"
  /\ appenderState' = "committing"
  /\ UNCHANGED <<memberState, memberLeaseGen, drainRequested, trustVersion, credVersion, credValid, revocationSnap, probeInFlight>>

FinishAppenderCommit ==
  /\ appenderState = "committing"
  /\ appenderState' = "idle"
  /\ UNCHANGED <<memberState, memberLeaseGen, drainRequested, trustVersion, credVersion, credValid, revocationSnap, probeInFlight>>

RequestAppenderDrain ==
  /\ ~drainRequested
  /\ appenderState # "drained"
  /\ drainRequested' = TRUE
  /\ UNCHANGED <<memberState, memberLeaseGen, appenderState, trustVersion, credVersion, credValid, revocationSnap, probeInFlight>>

CompleteAppenderDrain ==
  /\ drainRequested
  /\ appenderState = "idle"
  /\ appenderState' = "drained"
  /\ UNCHANGED <<memberState, memberLeaseGen, drainRequested, trustVersion, credVersion, credValid, revocationSnap, probeInFlight>>

BeginWithdraw(m) ==
  /\ memberState[m] = "live"
  /\ memberState' = [memberState EXCEPT ![m] = "withdrawing"]
  /\ credValid' = [credValid EXCEPT ![m] = FALSE]
  /\ UNCHANGED <<memberLeaseGen, appenderState, drainRequested, trustVersion, credVersion, revocationSnap, probeInFlight>>

ForeignDisplace(m) ==
  /\ memberState[m] \in {"joining", "live"}
  /\ memberState' = [memberState EXCEPT ![m] = "ended"]
  /\ credValid' = [credValid EXCEPT ![m] = FALSE]
  /\ UNCHANGED <<memberLeaseGen, appenderState, drainRequested, trustVersion, credVersion, revocationSnap, probeInFlight>>

FinishWithdraw(m) ==
  /\ memberState[m] = "withdrawing"
  /\ memberState' = [memberState EXCEPT ![m] = "ended"]
  /\ credValid' = [credValid EXCEPT ![m] = FALSE]
  /\ UNCHANGED <<memberLeaseGen, appenderState, drainRequested, trustVersion, credVersion, revocationSnap, probeInFlight>>

Next ==
  \/ RotateTrustRoot
  \/ ObserveRevocationSnapshot
  \/ StartProbe
  \/ FinishProbe
  \/ BeginAppenderCommit
  \/ FinishAppenderCommit
  \/ RequestAppenderDrain
  \/ CompleteAppenderDrain
  \/ (\E m \in Members :
        \/ EnterMember(m)
        \/ RenewMemberLease(m)
        \/ RenewCredential(m)
        \/ BeginWithdraw(m)
        \/ ForeignDisplace(m)
        \/ FinishWithdraw(m))

Spec ==
  /\ Init
  /\ [][Next]_vars
  /\ WF_vars(FinishAppenderCommit \/ CompleteAppenderDrain)
  /\ \A m \in Members : WF_vars(FinishWithdraw(m))
  /\ WF_vars(FinishProbe)

\* Safety invariants.
ValidCredMatchesCurrentTrust ==
  \A m \in Members : credValid[m] => (memberState[m] = "live" /\ credVersion[m] = trustVersion)

EndedMemberInvalid ==
  \A m \in Members : memberState[m] \in {"withdrawing", "ended"} => ~credValid[m]

RevocationWithinTrust ==
  revocationSnap <= trustVersion

DrainedAppenderRequested ==
  appenderState = "drained" => drainRequested

\* Temporal safety & liveness properties.
MonotonicVersions ==
  [][trustVersion' >= trustVersion /\ revocationSnap' >= revocationSnap /\
     \A m \in Members : memberLeaseGen'[m] >= memberLeaseGen[m]]_vars

EndedIsTerminal ==
  [][\A m \in Members : memberState[m] = "ended" => memberState'[m] = "ended"]_vars

WithdrawCompletes ==
  \A m \in Members : (memberState[m] = "withdrawing") ~> (memberState[m] = "ended")

AppenderDrainCompletes ==
  drainRequested ~> (appenderState = "drained")
=============================================================================
