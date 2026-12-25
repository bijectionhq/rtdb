--------------------------- MODULE CellConcurrency ---------------------------
\* Cell runtime concurrency protocol for rust/crates/cell beyond AttachTurns and Passes:
\* agent residency, admission control, mover, key/store watches (agent/*, store_admission.rs,
\* node_dues.rs), per-database lifecycle turns, birth/fork/seat-wake/cut-view/handoff/follower
\* coordination (lifecycle/*, seat.rs, cut_views.rs, databases.rs, handoff.rs, followers.rs,
\* head_access/route_view.rs), region recovery shipping/buckets/enrollment (lifecycle/region_recovery/*),
\* and peer/edge ingress framing (peer.rs, peer/idle_owner.rs, edge/ingress.rs).
EXTENDS Naturals, FiniteSets

CONSTANTS Dbs, MaxSeats, MaxEpoch

VARIABLES
  nodeState,        \* Node lifecycle state: "serving", "draining", or "drained".
  seatState,        \* Per-database seat state: "parked", "waking", "serving", or "parking".
  seatEpoch,        \* Monotonic activation epoch per database seat.
  turnHeld,         \* Exclusive per-database lifecycle turn lock.
  boundTasks,       \* Seat-bound background tasks that must cancel before parking finishes.
  prewarming,       \* Whether a successor handoff pre-warm is running for this seat.
  recoveryShipping  \* Whether a region recovery shipping/bucket pass is active.

vars == <<nodeState, seatState, seatEpoch, turnHeld, boundTasks, prewarming, recoveryShipping>>

NodeStates == {"serving", "draining", "drained"}
SeatStates == {"parked", "waking", "serving", "parking"}
ActiveSeats == Cardinality({d \in Dbs : seatState[d] \in {"waking", "serving", "parking"}})

TypeOK ==
  /\ nodeState \in NodeStates
  /\ seatState \in [Dbs -> SeatStates]
  /\ seatEpoch \in [Dbs -> 0..MaxEpoch]
  /\ turnHeld \in [Dbs -> BOOLEAN]
  /\ boundTasks \in [Dbs -> 0..1]
  /\ prewarming \in [Dbs -> BOOLEAN]
  /\ recoveryShipping \in BOOLEAN

Init ==
  /\ nodeState = "serving"
  /\ seatState = [d \in Dbs |-> "parked"]
  /\ seatEpoch = [d \in Dbs |-> 0]
  /\ turnHeld = [d \in Dbs |-> FALSE]
  /\ boundTasks = [d \in Dbs |-> 0]
  /\ prewarming = [d \in Dbs |-> FALSE]
  /\ recoveryShipping = FALSE

AdmitWake(d) ==
  /\ nodeState = "serving"
  /\ seatState[d] = "parked"
  /\ ~turnHeld[d]
  /\ ActiveSeats < MaxSeats
  /\ seatEpoch[d] < MaxEpoch
  /\ seatState' = [seatState EXCEPT ![d] = "waking"]
  /\ turnHeld' = [turnHeld EXCEPT ![d] = TRUE]
  /\ seatEpoch' = [seatEpoch EXCEPT ![d] = @ + 1]
  /\ UNCHANGED <<nodeState, boundTasks, prewarming, recoveryShipping>>

SeatReady(d) ==
  /\ seatState[d] = "waking"
  /\ turnHeld[d]
  /\ seatState' = [seatState EXCEPT ![d] = "serving"]
  /\ turnHeld' = [turnHeld EXCEPT ![d] = FALSE]
  /\ boundTasks' = [boundTasks EXCEPT ![d] = 1]
  /\ prewarming' = [prewarming EXCEPT ![d] = FALSE]
  /\ UNCHANGED <<nodeState, seatEpoch, recoveryShipping>>

StartLifecycleTurn(d) ==
  /\ nodeState = "serving"
  /\ seatState[d] \in {"parked", "serving"}
  /\ ~turnHeld[d]
  /\ turnHeld' = [turnHeld EXCEPT ![d] = TRUE]
  /\ UNCHANGED <<nodeState, seatState, seatEpoch, boundTasks, prewarming, recoveryShipping>>

FinishLifecycleTurn(d) ==
  /\ turnHeld[d]
  /\ seatState[d] # "waking"
  /\ turnHeld' = [turnHeld EXCEPT ![d] = FALSE]
  /\ UNCHANGED <<nodeState, seatState, seatEpoch, boundTasks, prewarming, recoveryShipping>>

StartPrewarm(d) ==
  /\ nodeState = "serving"
  /\ seatState[d] = "serving"
  /\ ~prewarming[d]
  /\ prewarming' = [prewarming EXCEPT ![d] = TRUE]
  /\ UNCHANGED <<nodeState, seatState, seatEpoch, turnHeld, boundTasks, recoveryShipping>>

AbortPrewarm(d) ==
  /\ prewarming[d]
  /\ prewarming' = [prewarming EXCEPT ![d] = FALSE]
  /\ UNCHANGED <<nodeState, seatState, seatEpoch, turnHeld, boundTasks, recoveryShipping>>

BeginPark(d) ==
  /\ seatState[d] = "serving"
  /\ ~turnHeld[d]
  /\ seatState' = [seatState EXCEPT ![d] = "parking"]
  /\ prewarming' = [prewarming EXCEPT ![d] = FALSE]
  /\ UNCHANGED <<nodeState, seatEpoch, turnHeld, boundTasks, recoveryShipping>>

CancelBoundTasks(d) ==
  /\ seatState[d] = "parking"
  /\ boundTasks[d] > 0
  /\ boundTasks' = [boundTasks EXCEPT ![d] = 0]
  /\ UNCHANGED <<nodeState, seatState, seatEpoch, turnHeld, prewarming, recoveryShipping>>

FinishPark(d) ==
  /\ seatState[d] = "parking"
  /\ boundTasks[d] = 0
  /\ seatState' = [seatState EXCEPT ![d] = "parked"]
  /\ UNCHANGED <<nodeState, seatEpoch, turnHeld, boundTasks, prewarming, recoveryShipping>>

StartRecoveryShip ==
  /\ nodeState = "serving"
  /\ ~recoveryShipping
  /\ recoveryShipping' = TRUE
  /\ UNCHANGED <<nodeState, seatState, seatEpoch, turnHeld, boundTasks, prewarming>>

FinishRecoveryShip ==
  /\ recoveryShipping
  /\ recoveryShipping' = FALSE
  /\ UNCHANGED <<nodeState, seatState, seatEpoch, turnHeld, boundTasks, prewarming>>

StartDrain ==
  /\ nodeState = "serving"
  /\ nodeState' = "draining"
  /\ UNCHANGED <<seatState, seatEpoch, turnHeld, boundTasks, prewarming, recoveryShipping>>

FinishDrain ==
  /\ nodeState = "draining"
  /\ ActiveSeats = 0
  /\ \A d \in Dbs : ~turnHeld[d]
  /\ ~recoveryShipping
  /\ nodeState' = "drained"
  /\ UNCHANGED <<seatState, seatEpoch, turnHeld, boundTasks, prewarming, recoveryShipping>>

DrainProgress ==
  \/ (\E d \in Dbs :
        \/ SeatReady(d)
        \/ FinishLifecycleTurn(d)
        \/ BeginPark(d)
        \/ CancelBoundTasks(d)
        \/ FinishPark(d))
  \/ FinishRecoveryShip
  \/ FinishDrain

Next ==
  \/ StartRecoveryShip
  \/ StartDrain
  \/ (\E d \in Dbs : AdmitWake(d) \/ StartLifecycleTurn(d) \/ StartPrewarm(d) \/ AbortPrewarm(d))
  \/ DrainProgress

Spec == Init /\ [][Next]_vars /\ WF_vars(DrainProgress)

\* Safety invariants.
AdmissionWithinCapacity ==
  ActiveSeats <= MaxSeats

ParkedHasNoBoundTasks ==
  \A d \in Dbs : seatState[d] = "parked" => (boundTasks[d] = 0 /\ ~prewarming[d])

WakingHoldsTurn ==
  \A d \in Dbs : seatState[d] = "waking" => turnHeld[d]

DrainedHasNoWork ==
  nodeState = "drained" =>
    (ActiveSeats = 0 /\ ~recoveryShipping /\ \A d \in Dbs : ~turnHeld[d] /\ boundTasks[d] = 0)

\* Temporal safety & liveness properties.
EpochMonotone ==
  [][\A d \in Dbs : seatEpoch'[d] >= seatEpoch[d]]_vars

DrainCompletes ==
  (nodeState = "draining") ~> (nodeState = "drained")
=============================================================================
