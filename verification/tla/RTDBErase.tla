---- MODULE RTDBErase ----
EXTENDS Integers

CONSTANT Mutation
VARIABLE state

Delay == 6
Lease == 3
Skew == 1
Budget == Delay - Lease - 2 * Skew
LastSample == 7
LastTick == LastSample + Delay + Skew
FirstSettlement == 1
LaterSettlement == 2
LocalWall == state.now - Skew

Init ==
    \E reader \in {"old", "lagging", "fork"}:
        state = [now |-> 0, stage |-> "empty", sampled |-> 0,
                 timely |-> FALSE, deadline |-> 0, reader |-> reader,
                 leaseFrom |-> -Lease, sawArm |-> FALSE, sawDeadline |-> 0,
                 applied |-> FALSE, inheritanceWriter |-> "none",
                 rotated |-> FALSE, clipped |-> FALSE,
                 granted |-> FALSE, destroyed |-> FALSE, settlementRevision |-> 0,
                 receipt |-> FALSE, receiptRevision |-> 0,
                 lateDisclosure |-> FALSE, wasArmed |-> FALSE, crashAvailable |-> TRUE,
                 laterApplied |-> FALSE]

Tick ==
    /\ state.now < IF state.stage = "confirmed" THEN LastTick ELSE LastSample
    /\ state' = [state EXCEPT !.now = @ + 1]

Sample ==
    /\ state.stage = "empty" \/ (state.stage = "proposed" /\ ~state.timely)
    /\ state' = [state EXCEPT !.stage = "sampled", !.sampled = state.now]

Publish ==
    LET candidate == state.sampled - Skew + Delay IN
    /\ state.stage = "sampled"
    /\ state' = [state EXCEPT !.stage = "proposed",
                 !.timely = state.now - state.sampled <= Budget,
                 !.wasArmed = TRUE,
                 !.deadline = IF @ < candidate THEN candidate ELSE @]

Confirm ==
    /\ state.stage = "proposed"
    /\ state.timely \/ Mutation = "arm_untimed"
    /\ state' = [state EXCEPT !.stage = "confirmed"]

Renew ==
    /\ state' = [state EXCEPT !.leaseFrom = state.now,
                 !.sawArm = state.deadline > 0, !.sawDeadline = state.deadline]

Restart ==
    /\ state.crashAvailable
    /\ state' = [state EXCEPT !.crashAvailable = FALSE, !.leaseFrom = -Lease,
                 !.sawArm = FALSE, !.sawDeadline = 0,
                 !.stage = IF state.stage = "confirmed" THEN "confirmed"
                           ELSE IF state.deadline > 0 THEN "proposed" ELSE "empty",
                 !.timely = state.stage = "confirmed",
                 !.deadline = IF Mutation = "restart_forgets_arm" THEN 0 ELSE @]

Advance ==
    /\ state.stage = "confirmed"
    /\ ~state.receipt
    /\ ~state.laterApplied
    /\ state' = [state EXCEPT !.laterApplied = TRUE,
                 !.deadline = IF Mutation = "advance_forgets_arm" THEN 0 ELSE @]

Pull ==
    /\ state.reader = "fork"
    /\ state.deadline > 0
    /\ state.inheritanceWriter = "none"
    /\ state' = [state EXCEPT !.inheritanceWriter =
                   IF Mutation = "inherit_by_push" THEN "parent" ELSE "child"]

Apply ==
    /\ ~state.applied
    /\ state.reader /= "fork" \/ state.inheritanceWriter = "child"
    /\ state' = [state EXCEPT !.applied = TRUE]

Withheld ==
    /\ state.sawArm
    /\ LocalWall >= state.sawDeadline
    /\ \/ state.reader = "old"
       \/ state.reader = "fork" /\ ~state.applied
       \/ state.reader = "lagging" /\ ~state.applied /\ Mutation /= "gate_ignores_unapplied"

Disclose ==
    /\ state.now - state.leaseFrom < Lease
    /\ ~state.clipped
    /\ state.reader = "old" \/ ~state.applied
    /\ ~Withheld
    /\ state.stage = "confirmed"
    /\ state.now >= state.deadline + Skew
    /\ state' = [state EXCEPT !.lateDisclosure = TRUE]

Rotate ==
    /\ state.deadline > 0
    /\ ~state.rotated
    /\ state' = [state EXCEPT !.rotated = TRUE]

Clip ==
    /\ state.rotated
    /\ state.stage = "confirmed"
    /\ LocalWall >= state.deadline
    /\ ~state.clipped
    /\ state' = [state EXCEPT !.clipped = TRUE]

Grant ==
    /\ \/ state.clipped
       \/ Mutation = "grant_before_clip"
       \/ /\ Mutation = "destroy_a_lease_early"
          /\ state.rotated
          /\ state.stage = "confirmed"
          /\ LocalWall + Lease >= state.deadline
    /\ ~state.granted
    /\ state' = [state EXCEPT !.granted = TRUE]

ConfirmDestruction ==
    /\ state.granted
    /\ ~state.destroyed
    /\ state' = [state EXCEPT !.destroyed = TRUE]

RecordSettlement ==
    /\ state.destroyed
    /\ state.settlementRevision = 0
    /\ state' = [state EXCEPT !.settlementRevision = FirstSettlement]

Destroy == ConfirmDestruction \/ RecordSettlement

ReplaySettlement ==
    /\ state.settlementRevision = FirstSettlement
    /\ state' = [state EXCEPT !.settlementRevision =
                 IF Mutation = "settlement_overwritten" THEN LaterSettlement ELSE @]

Receipt ==
    /\ state.settlementRevision > 0
    /\ ~state.receipt
    /\ state' = [state EXCEPT !.receipt = TRUE, !.receiptRevision = state.settlementRevision]

NextAt(applied) ==
    Tick \/ (applied > 0 /\ Sample) \/ Publish \/ Confirm \/ Renew \/ Restart \/ Advance \/ Pull \/ Apply \/
    Disclose \/ Rotate \/ Clip \/ Grant \/ Destroy \/ ReplaySettlement \/ Receipt

FairAt(applied) ==
    WF_state(Tick) /\ WF_state(applied > 0 /\ Sample) /\ WF_state(Publish) /\
    WF_state(Confirm) /\ WF_state(Apply) /\ WF_state(Rotate) /\ WF_state(Clip) /\
    WF_state(Grant) /\ WF_state(Destroy) /\ WF_state(Receipt)

Next == NextAt(1)
Fair == FairAt(1)

Spec == Init /\ [][Next]_state /\ Fair

TypeOK ==
    /\ state.now \in 0..LastTick
    /\ state.stage \in {"empty", "sampled", "proposed", "confirmed"}
    /\ state.sampled \in 0..LastSample
    /\ state.deadline \in 0..(LastSample + Delay)
    /\ state.reader \in {"old", "lagging", "fork"}
    /\ state.leaseFrom \in (-Lease)..LastTick
    /\ state.sawDeadline \in 0..(LastSample + Delay)
    /\ state.timely \in BOOLEAN
    /\ state.sawArm \in BOOLEAN
    /\ state.applied \in BOOLEAN
    /\ state.inheritanceWriter \in {"none", "child", "parent"}
    /\ state.rotated \in BOOLEAN
    /\ state.clipped \in BOOLEAN
    /\ state.granted \in BOOLEAN
    /\ state.destroyed \in BOOLEAN
    /\ state.settlementRevision \in 0..LaterSettlement
    /\ state.receipt \in BOOLEAN
    /\ state.receiptRevision \in 0..LaterSettlement
    /\ state.lateDisclosure \in BOOLEAN
    /\ state.wasArmed \in BOOLEAN
    /\ state.crashAvailable \in BOOLEAN
    /\ state.laterApplied \in BOOLEAN

NoForeignLedgerWrites == state.inheritanceWriter /= "parent"
CanAcknowledge == state.stage = "confirmed"
NoLateDisclosure == ~state.lateDisclosure
ColdHoldReadable ==
    (/\ state.reader = "old"
     /\ state.stage = "confirmed"
     /\ LocalWall < state.deadline
     /\ state.now - state.leaseFrom < Lease)
    => ~state.clipped /\ ~state.destroyed
KeySafe == state.granted => state.rotated /\ state.clipped
ReceiptSettled == state.receipt =>
    /\ state.granted
    /\ state.destroyed
    /\ state.receiptRevision = FirstSettlement
    /\ state.settlementRevision = state.receiptRevision
NoLostCleanup == state.wasArmed /\ ~state.receipt => state.deadline > 0
EventuallyComplete == (state.deadline > 0) ~> state.receipt

====
