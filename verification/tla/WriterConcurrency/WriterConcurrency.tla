-------------------------- MODULE WriterConcurrency --------------------------
\* Writer pipeline concurrency beyond Turns and Handover for rust/crates/writer:
\* parallel speculative preparation and read tasks beside in-flight batches
\* (pipeline/writer.rs::prepare_work, pipeline/writer/decisions.rs),
\* flush cut preparation & kept-evidence measurement (pipeline/flush.rs,
\* pipeline/kept_evidence.rs), append claim driving/polling and linearizable
\* confirmed-prefix checks (pipeline/writer/append.rs, confirmed.rs),
\* and erasure hold stream settlement (pipeline/erasure/hold.rs).
EXTENDS Naturals

CONSTANTS MaxGen, MaxClaims

VARIABLES
  gen,             \* Current writer head generation.
  withdrawn,       \* Whether this writer has withdrawn from serving.
  prepState,       \* Speculative preparation state: "idle", "preparing", or "ready".
  prepGen,         \* Generation at which the current preparation started.
  cutState,        \* Flush cut state: "idle", "preparing", or "flushing".
  activeClaims,    \* Append claims currently driven in flight.
  committedClaims, \* Append claims committed in order.
  confirmedPrefix, \* Linearizable confirmed prefix for reads.
  orderState,      \* One WriterHandle::order crossing the input FIFO.
  holdSettling     \* Whether an erasure hold stream settlement is active.

core == <<gen, withdrawn, prepState, prepGen, cutState, activeClaims, committedClaims, confirmedPrefix, holdSettling>>

vars == <<core, orderState>>

PrepStates == {"idle", "preparing", "ready"}
CutStates == {"idle", "preparing", "flushing"}

Terminal == {"unsent", "unanswered", "answered"}

TypeOK ==
  /\ orderState \in {"idle", "reserved", "offered", "waiting", "replied"} \cup Terminal
  /\ gen \in 1..MaxGen
  /\ withdrawn \in BOOLEAN
  /\ prepState \in PrepStates
  /\ prepGen \in 1..MaxGen
  /\ cutState \in CutStates
  /\ activeClaims \in 0..MaxClaims
  /\ committedClaims \in 0..MaxClaims
  /\ confirmedPrefix \in 0..MaxClaims
  /\ holdSettling \in BOOLEAN

Init ==
  /\ orderState = "idle"
  /\ gen = 1
  /\ withdrawn = FALSE
  /\ prepState = "idle"
  /\ prepGen = 1
  /\ cutState = "idle"
  /\ activeClaims = 0
  /\ committedClaims = 0
  /\ confirmedPrefix = 0
  /\ holdSettling = FALSE

StartPrepare ==
  /\ ~withdrawn
  /\ prepState = "idle"
  /\ prepState' = "preparing"
  /\ prepGen' = gen
  /\ UNCHANGED <<gen, withdrawn, cutState, activeClaims, committedClaims, confirmedPrefix, holdSettling>>

FinishPrepare ==
  /\ prepState = "preparing"
  /\ prepState' = IF (~withdrawn /\ prepGen = gen) THEN "ready" ELSE "idle"
  /\ UNCHANGED <<gen, withdrawn, prepGen, cutState, activeClaims, committedClaims, confirmedPrefix, holdSettling>>

ConsumePrepared ==
  /\ ~withdrawn
  /\ prepState = "ready"
  /\ prepGen = gen
  /\ activeClaims + committedClaims < MaxClaims
  /\ prepState' = "idle"
  /\ activeClaims' = activeClaims + 1
  /\ UNCHANGED <<gen, withdrawn, prepGen, cutState, committedClaims, confirmedPrefix, holdSettling>>

InvalidateHead ==
  /\ ~withdrawn
  /\ gen < MaxGen
  /\ gen' = gen + 1
  /\ prepState' = "idle"
  /\ UNCHANGED <<withdrawn, prepGen, cutState, activeClaims, committedClaims, confirmedPrefix, holdSettling>>

DriveClaim ==
  /\ ~withdrawn
  /\ activeClaims + committedClaims < MaxClaims
  /\ activeClaims' = activeClaims + 1
  /\ UNCHANGED <<gen, withdrawn, prepState, prepGen, cutState, committedClaims, confirmedPrefix, holdSettling>>

ResolveClaimCommit ==
  /\ ~withdrawn
  /\ activeClaims > 0
  /\ committedClaims < MaxClaims
  /\ activeClaims' = activeClaims - 1
  /\ committedClaims' = committedClaims + 1
  /\ UNCHANGED <<gen, withdrawn, prepState, prepGen, cutState, confirmedPrefix, holdSettling>>

ResolveClaimAbort ==
  /\ activeClaims > 0
  /\ activeClaims' = activeClaims - 1
  /\ UNCHANGED <<gen, withdrawn, prepState, prepGen, cutState, committedClaims, confirmedPrefix, holdSettling>>

ConfirmPrefix ==
  /\ ~withdrawn
  /\ confirmedPrefix < committedClaims
  /\ confirmedPrefix' = committedClaims
  /\ UNCHANGED <<gen, withdrawn, prepState, prepGen, cutState, activeClaims, committedClaims, holdSettling>>

BeginCutPrep ==
  /\ ~withdrawn
  /\ cutState = "idle"
  /\ cutState' = "preparing"
  /\ UNCHANGED <<gen, withdrawn, prepState, prepGen, activeClaims, committedClaims, confirmedPrefix, holdSettling>>

StartCutFlush ==
  /\ ~withdrawn
  /\ cutState = "preparing"
  /\ cutState' = "flushing"
  /\ UNCHANGED <<gen, withdrawn, prepState, prepGen, activeClaims, committedClaims, confirmedPrefix, holdSettling>>

FinishCut ==
  /\ cutState \in {"preparing", "flushing"}
  /\ cutState' = "idle"
  /\ UNCHANGED <<gen, withdrawn, prepState, prepGen, activeClaims, committedClaims, confirmedPrefix, holdSettling>>

StartHoldSettle ==
  /\ ~withdrawn
  /\ ~holdSettling
  /\ holdSettling' = TRUE
  /\ UNCHANGED <<gen, withdrawn, prepState, prepGen, cutState, activeClaims, committedClaims, confirmedPrefix>>

FinishHoldSettle ==
  /\ holdSettling
  /\ holdSettling' = FALSE
  /\ UNCHANGED <<gen, withdrawn, prepState, prepGen, cutState, activeClaims, committedClaims, confirmedPrefix>>

Withdraw ==
  /\ ~withdrawn
  /\ withdrawn' = TRUE
  /\ prepState' = "idle"
  /\ UNCHANGED <<gen, prepGen, cutState, activeClaims, committedClaims, confirmedPrefix, holdSettling>>

DrainProgress ==
  \/ ResolveClaimAbort
  \/ FinishCut
  \/ FinishHoldSettle

CoreNext ==
  \/ StartPrepare
  \/ FinishPrepare
  \/ ConsumePrepared
  \/ InvalidateHead
  \/ DriveClaim
  \/ ResolveClaimCommit
  \/ ConfirmPrefix
  \/ BeginCutPrep
  \/ StartCutFlush
  \/ StartHoldSettle
  \/ Withdraw
  \/ DrainProgress

\* Preparation may finish after withdrawal. The close check precedes the
\* send, so a close between them can leave the sender in the channel buffer.
OrderStep ==
  /\ UNCHANGED core
  /\ \/ /\ orderState = "reserved"
        /\ orderState' = IF withdrawn THEN "unsent" ELSE "offered"
     \/ /\ orderState = "offered"
        /\ orderState' = "waiting"
     \/ /\ orderState = "waiting" /\ withdrawn
        /\ orderState' = "unanswered"
     \/ /\ orderState = "replied"
        /\ orderState' = "answered"

Next ==
  \/ /\ CoreNext
     /\ UNCHANGED orderState
  \/ /\ ~withdrawn
     /\ UNCHANGED core
     /\ \/ /\ orderState = "idle"
           /\ orderState' = "reserved"
        \/ /\ orderState = "waiting"
           /\ orderState' = "replied"
  \/ OrderStep

Spec ==
  /\ Init
  /\ [][Next]_vars
  /\ WF_vars(DrainProgress /\ UNCHANGED orderState)
  /\ WF_vars(OrderStep)

\* A queued reply takes priority over closure, even when both are ready.
ReplyWins == (orderState = "replied") ~> (orderState = "answered")
CloseReleasesCaller == (withdrawn /\ orderState # "idle") ~> (orderState \in Terminal)
SentIsNeverUnsent == [][(orderState \in {"offered", "waiting", "replied"}) => (orderState' # "unsent")]_vars

\* Safety invariants.
PreparedMatchesGeneration ==
  prepState = "ready" => (~withdrawn /\ prepGen = gen)

ConfirmedWithinCommitted ==
  confirmedPrefix <= committedClaims

ClaimsBounded ==
  activeClaims + committedClaims <= MaxClaims

WithdrawnHasNoReadyPrep ==
  withdrawn => prepState # "ready"

\* Temporal safety & liveness properties.
NoCommitAfterWithdrawal ==
  [][withdrawn => committedClaims' = committedClaims]_vars

WithdrawnDrains ==
  withdrawn ~> (activeClaims = 0 /\ cutState = "idle" /\ ~holdSettling)
=============================================================================
