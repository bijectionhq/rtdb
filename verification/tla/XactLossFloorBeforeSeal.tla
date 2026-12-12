------------------- MODULE XactLossFloorBeforeSeal -------------------
EXTENDS Integers
CONSTANT Mutation
VARIABLES bound, target, open, holderDebt, joinedTime, floor, barrier, survivorReported, verified, sealed
VARIABLE scenario
original == <<bound, target, open, holderDebt, joinedTime, floor, barrier, survivorReported, verified, sealed>>
vars == <<original, scenario>>

Normal(v) == IF v \in {2, 4, 6} THEN v - 1 ELSE v
Cap(v, x) == IF v < x THEN v ELSE x - 1

OriginalInit ==
    /\ bound \in 1..7
    /\ target \in 3..7
    /\ open \in {4, 8}
    /\ holderDebt \in {2, 8}
    /\ joinedTime \in 1..8
    /\ floor = 0
    /\ ~barrier
    /\ ~survivorReported
    /\ ~verified
    /\ ~sealed

InstallFloor ==
    /\ floor = 0
    /\ ~barrier
    /\ LET capped == IF Mutation = "IgnoreOpenXact" THEN target ELSE Cap(target, open)
       IN floor' = IF Mutation = "SkipFixedPoint" THEN capped ELSE Normal(capped)
    /\ UNCHANGED <<bound, target, open, holderDebt, joinedTime, barrier, survivorReported, verified, sealed>>

PublishIntent ==
    /\ ~barrier
    /\ floor # 0
    /\ barrier' = TRUE
    /\ UNCHANGED <<bound, target, open, holderDebt, joinedTime, floor, survivorReported, verified, sealed>>

SurvivorRegisters ==
    /\ ~survivorReported
    /\ survivorReported' = TRUE
    /\ UNCHANGED <<bound, target, open, holderDebt, joinedTime, floor, barrier, verified, sealed>>

Preflight ==
    /\ ~verified
    /\ floor # 0
    /\ (barrier \/ Mutation = "ReadBeforeBarrier")
    /\ (survivorReported \/ Mutation = "ReadBeforeSurvivor")
    /\ (bound >= floor \/ Mutation = "SkipFloor")
    /\ (holderDebt > floor \/ Mutation = "IgnoreLostHolderDebt")
    /\ (joinedTime >= floor \/ Mutation = "SkipJoinedTime")
    /\ (Mutation # "RequireAboveFloor" \/ bound > floor)
    /\ verified' = TRUE
    /\ UNCHANGED <<bound, target, open, holderDebt, joinedTime, floor, barrier, survivorReported, sealed>>

Seal ==
    /\ ~sealed
    /\ (verified \/ Mutation = "SealBeforePreflight")
    /\ sealed' = TRUE
    /\ UNCHANGED <<bound, target, open, holderDebt, joinedTime, floor, barrier, survivorReported, verified>>

OriginalNext == InstallFloor \/ PublishIntent \/ SurvivorRegisters \/ Preflight \/ Seal

\* X.32: A has sealed. B may report without a seat, seal, or
\* refute the loss. A refuted B's final read supplies the missed Held.
HeldVersion == 4
RootCandidate == 7
EvidenceReady ==
    scenario.outcome \in {"Sealed", "Refuted"}
      /\ (scenario.barredReport \/ scenario.outcome = "Sealed" \/ scenario.fencedRead)

OutcomeStep ==
    /\ scenario.kind = "Evidence"
    /\ scenario.outcome \in {"Pending", "Unreachable"}
    /\ scenario.declared = 0
    /\ \E outcome \in {"Unreachable", "Refuted", "Sealed"} :
        scenario' = [scenario EXCEPT !.outcome = outcome]

BarredReport ==
    /\ scenario.kind = "Evidence"
    /\ ~scenario.barredReport
    /\ scenario.declared = 0
    /\ scenario' = [scenario EXCEPT !.barredReport = TRUE]

ReadFenced ==
    /\ scenario.kind = "Evidence"
    /\ scenario.outcome = "Refuted"
    /\ ~scenario.fencedRead
    /\ scenario' = [scenario EXCEPT !.fencedRead = TRUE]

Declare ==
    /\ scenario.kind = "Evidence"
    /\ scenario.declared = 0
    /\ EvidenceReady
    /\ LET sawHeld == scenario.barredReport \/ scenario.fencedRead
               skipSurvivor == scenario.outcome # "Sealed" /\ Mutation = "PresumeBarredLost"
       IN scenario' = [scenario EXCEPT !.declared =
              IF scenario.hasHeld /\ sawHeld /\ ~skipSurvivor THEN HeldVersion - 1 ELSE RootCandidate]

DeclaredBoundCoversSurvivorHelds ==
    (scenario.kind = "Evidence" /\ scenario.declared # 0 /\ scenario.outcome # "Sealed" /\ scenario.hasHeld)
      => scenario.declared < HeldVersion

\* X.33: both lost parties have an issued bound durable in Home. A root
\* can keep a share at v only when that owner's fold record is included.
PublishRoot ==
    /\ scenario.kind = "Roots"
    /\ \E owner \in {"Coordinator", "Holder"} :
        /\ scenario.roots[owner] = 0
        /\ scenario' = [scenario EXCEPT !.roots[owner] =
              IF scenario.folded[owner] \/ Mutation = "FrontierPastOpenFold"
              THEN RootCandidate ELSE HeldVersion - 1]

RootBelowOpenFold ==
    scenario.kind = "Roots" =>
    \A owner \in {"Coordinator", "Holder"} :
        ~scenario.folded[owner] => scenario.roots[owner] < HeldVersion

ScenarioInit ==
    \/ scenario = [kind |-> "Original"]
    \/ \E hasHeld \in BOOLEAN : scenario = [kind |-> "Evidence", hasHeld |-> hasHeld,
           outcome |-> "Pending", barredReport |-> FALSE, fencedRead |-> FALSE, declared |-> 0]
    \/ \E folded \in [{"Coordinator", "Holder"} -> BOOLEAN] :
           scenario = [kind |-> "Roots", folded |-> folded,
                        roots |-> [owner \in {"Coordinator", "Holder"} |-> 0]]

Init ==
    /\ OriginalInit
    /\ ScenarioInit
    /\ (scenario.kind # "Original" => <<bound, target, open, holderDebt, joinedTime>> = <<7, 7, 8, 8, 8>>)

Next ==
    \/ /\ scenario.kind = "Original"
       /\ OriginalNext
       /\ UNCHANGED scenario
    \/ /\ (OutcomeStep \/ BarredReport \/ ReadFenced \/ Declare \/ PublishRoot)
       /\ UNCHANGED original

Spec == Init /\ [][Next]_vars

FloorFixedPoint == Normal(floor) = floor
FloorBelowOpenXact == floor < open
PreflightRequiresBarrier == verified => barrier
PreflightRequiresSurvivor == verified => survivorReported
SealRequiresPreflight == sealed => verified
SealRespectsHistoryFloor == sealed => Normal(bound) >= floor
SealRespectsJoinedTime == sealed => joinedTime >= floor
SealRespectsLostHolderDebt == sealed => floor < holderDebt
PreflightAcceptsTheExactFloor ==
    (barrier /\ survivorReported /\ ~verified /\ bound = floor /\ floor < holderDebt /\ floor <= joinedTime)
    => ENABLED Preflight
==========================================================================
