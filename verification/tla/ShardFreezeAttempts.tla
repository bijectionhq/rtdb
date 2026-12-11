------------------------- MODULE ShardFreezeAttempts -------------------------
EXTENDS Naturals, Integers, FiniteSets

CONSTANT Bug
VARIABLES scenario, step, held, owner, durable, receipt, open, committed, resolved, admitted, accepts
vars == <<scenario, step, held, owner, durable, receipt, open, committed, resolved, admitted, accepts>>

Cases == {"Client", "K12", "Other", "Newer", "Attemptless", "Missing", "Birth"}
RetryCase == scenario \in {"Client", "K12"}
Key(attempt) == IF Bug = "ReplayFreeze" THEN 1 ELSE attempt

Init ==
    /\ scenario \in Cases
    /\ step = "start"
    /\ held = CASE scenario = "Other" -> 1
                 [] scenario = "Newer" -> 2
                 [] scenario = "Attemptless" -> -1
                 [] OTHER -> 0
    /\ owner = IF scenario = "Other" THEN "other" ELSE "C"
    /\ durable = held # 0
    /\ receipt = {}
    /\ open = 1
    /\ committed = FALSE
    /\ resolved = FALSE
    /\ admitted = scenario # "Birth"
    /\ accepts = FALSE

FirstFreeze ==
    /\ RetryCase /\ step = "start"
    /\ step' = "first"
    /\ held' = 1 /\ durable' = TRUE /\ receipt' = {Key(1)}
    /\ open' = IF Bug = "DoubleRun" THEN 2 ELSE open
    /\ UNCHANGED <<scenario, owner, committed, resolved, admitted, accepts>>

Clear ==
    /\ RetryCase /\ step = "first"
    /\ step' = "cleared"
    /\ held' = 0 /\ durable' = FALSE
    /\ UNCHANGED <<scenario, owner, receipt, open, committed, resolved, admitted, accepts>>

Retry ==
    /\ RetryCase /\ step = "cleared"
    /\ step' = "retry"
    /\ IF Key(2) \in receipt
       THEN UNCHANGED <<held, durable, receipt>>
       ELSE /\ held' = 2 /\ durable' = TRUE /\ receipt' = receipt \cup {Key(2)}
    /\ UNCHANGED <<scenario, owner, open, committed, resolved, admitted, accepts>>

Decide ==
    /\ RetryCase /\ step = "retry"
    /\ step' = "done" /\ open' = 0
    /\ committed' = (held = 2 /\ durable)
    /\ resolved' = (scenario = "K12" /\ committed' /\ Bug # "SkipK12")
    /\ UNCHANGED <<scenario, held, owner, durable, receipt, admitted, accepts>>

RewriteOther ==
    /\ scenario = "Other" /\ step = "start"
    /\ step' = "done"
    /\ IF Bug = "RewriteOther" THEN (held' = 2 /\ owner' = "C") ELSE UNCHANGED <<held, owner>>
    /\ UNCHANGED <<scenario, durable, receipt, open, committed, resolved, admitted, accepts>>

StaleClear ==
    /\ scenario = "Newer" /\ step = "start"
    /\ step' = "done"
    /\ held' = IF Bug = "ClearByPlan" THEN 0 ELSE held
    /\ UNCHANGED <<scenario, owner, durable, receipt, open, committed, resolved, admitted, accepts>>

AttemptlessDecision ==
    /\ scenario = "Attemptless" /\ step = "start"
    /\ step' = "done"
    /\ committed' = (Bug = "IgnoreAttempt")
    /\ UNCHANGED <<scenario, held, owner, durable, receipt, open, resolved, admitted, accepts>>

Replay ==
    /\ scenario = "Missing" /\ step = "start"
    /\ step' = "done"
    /\ accepts' = (Bug = "AllowMissing")
    /\ UNCHANGED <<scenario, held, owner, durable, receipt, open, committed, resolved, admitted>>

Birth ==
    /\ scenario = "Birth" /\ step = "start"
    /\ step' = "done"
    /\ admitted' = (Bug # "SkipBirth")
    /\ UNCHANGED <<scenario, held, owner, durable, receipt, open, committed, resolved, accepts>>

Done == step = "done" /\ UNCHANGED vars
Next == FirstFreeze \/ Clear \/ Retry \/ Decide \/ RewriteOther \/ StaleClear \/ AttemptlessDecision \/ Replay \/ Birth \/ Done
Spec == Init /\ [][Next]_vars

OneLiveRun == open <= 1
FreezeDurableBeforeDecision == (RetryCase /\ step \in {"retry", "done"}) => (held = 2 /\ durable)
OtherCoordinatorCannotRewrite == scenario = "Other" => (held = 1 /\ owner = "other")
ExactAttemptDecision == committed => held = 2
ClearKeepsNewerFreeze == scenario = "Newer" => held = 2
MemberResolutionRequired == (scenario = "K12" /\ step = "done") => resolved
MissingAttemptRefused == scenario = "Missing" => ~accepts
BirthAdmitsAnchorAttempts == (scenario = "Birth" /\ step = "done") => admitted
=============================================================================
