--------------------------- MODULE RecoveryReplay --------------------------
EXTENDS Integers

CONSTANTS
    \* @type: Str;
    Mutation
VARIABLES
    \* @type: Int;
    head,
    \* @type: Int;
    floor,
    \* @type: Int;
    selected,
    \* @type: Int;
    previous,
    \* @type: Str;
    phase,
    \* @type: Int;
    observedFloor,
    \* @type: Int;
    tailFloor,
    \* @type: Bool;
    refreshed

Vars == <<head, floor, selected, previous, phase, observedFloor, tailFloor, refreshed>>
NextOffset(block) == 2 * block + 1

CoversSuffix(through, retainedFloor) == retainedFloor <= through + 1

VerifiedBases(announces, retainedFloor, knownHead, target) ==
    {ann \in announces:
        /\ CoversSuffix(ann.through, retainedFloor)
        /\ ann.through < ann.at
        /\ retainedFloor <= ann.at
        /\ ann.at <= knownHead
        /\ ann.through <= target
        /\ target <= knownHead}

FoldReplayInit == [cut |-> 0, acked |-> 0, floor |-> 1]

FoldReplayApply(state, result, knownHead, at) ==
    /\ at = state.cut + 1
    /\ at <= knownHead
    /\ at >= state.floor
    /\ result = [state EXCEPT !.cut = at]

FoldReplayInstall(state, result, announces, knownHead, target) ==
    /\ target >= state.acked
    /\ VerifiedBases(announces, state.floor, knownHead, target) # {}
    /\ result = [state EXCEPT !.cut = target]

FoldReplayAck(state, result, knownHead, at, readbackMatches) ==
    /\ readbackMatches
    /\ at \in 1..state.cut
    /\ at <= knownHead
    /\ result = [state EXCEPT !.acked = IF at > state.acked THEN at ELSE state.acked]

FoldReplayTrim(state, result, announces, knownHead, newFloor) ==
    /\ newFloor > state.floor
    /\ VerifiedBases(announces, newFloor, knownHead, knownHead) # {}
    /\ result = [state EXCEPT !.floor = newFloor]

Init ==
    /\ head = 0
    /\ floor = 0
    /\ selected = -1
    /\ previous = -1
    /\ phase = "list"
    /\ observedFloor = -1
    /\ tailFloor = -1
    /\ refreshed = FALSE

Publish ==
    /\ head < 2
    /\ head' = head + 1
    /\ UNCHANGED <<floor, selected, previous, phase, observedFloor, tailFloor, refreshed>>

TrimPrefix ==
    /\ floor < NextOffset(head)
    /\ floor' = NextOffset(head)
    /\ UNCHANGED <<head, selected, previous, phase, observedFloor, tailFloor, refreshed>>

Discover ==
    /\ phase = "list"
    /\ selected' \in 0..head
    /\ phase' = "probe"
    /\ UNCHANGED <<head, floor, previous, observedFloor, tailFloor, refreshed>>

Probe ==
    /\ phase = "probe"
    /\ observedFloor' = floor
    /\ phase' = IF CoversSuffix(2 * selected, floor) \/ Mutation = "skip_probe"
                THEN "ready"
                ELSE IF Mutation = "fail_fast" THEN "refused" ELSE "refresh"
    /\ refreshed' = FALSE
    /\ UNCHANGED <<head, floor, selected, previous, tailFloor>>

Refresh ==
    /\ phase = "refresh"
    /\ \E listed \in 0..head:
        IF listed > selected \/ (Mutation = "retry_same" /\ listed = selected)
        THEN /\ selected' = listed
             /\ previous' = selected
             /\ phase' = "probe"
        ELSE /\ phase' = "refused"
             /\ UNCHANGED <<selected, previous>>
    /\ refreshed' = TRUE
    /\ UNCHANGED <<head, floor, observedFloor, tailFloor>>

OpenTail ==
    /\ phase = "ready"
    /\ phase' = IF CoversSuffix(2 * selected, floor) \/ Mutation = "trust_probe" THEN "opened" ELSE "lost"
    /\ tailFloor' = floor
    /\ UNCHANGED <<head, floor, selected, previous, observedFloor, refreshed>>

Next == Publish \/ TrimPrefix \/ Discover \/ Probe \/ Refresh \/ OpenTail
Spec == Init /\ [][Next]_Vars

ObservedAdmission == phase \in {"ready", "opened", "lost"} => NextOffset(selected) >= observedFloor
OnlyNewerCheckpointsRetried == previous < selected \/ phase = "list"
RefreshBeforeRefusing == phase = "refused" => refreshed
TailStartCovered == phase = "opened" => NextOffset(selected) >= tailFloor

ReplaySafe == ObservedAdmission /\ OnlyNewerCheckpointsRetried /\ RefreshBeforeRefusing /\ TailStartCovered

NeverOpenedReplacement == ~(phase = "opened" /\ previous >= 0)
NeverLostAfterProbe == phase # "lost"

=============================================================================
