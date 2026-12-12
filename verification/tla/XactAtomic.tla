------------------------------- MODULE XactAtomic -------------------------------
CONSTANT Mutation
VARIABLES reserved, oldAsk, earlierGrant, moved, guard, decision, terminal
vars == <<reserved, oldAsk, earlierGrant, moved, guard, decision, terminal>>

Holder == "Holder"
Guard == "Guard"

Init ==
    /\ reserved = {}
    /\ oldAsk \in BOOLEAN
    /\ earlierGrant \in BOOLEAN
    /\ moved \in {"None", "Before", "After"}
    /\ guard = "Pending"
    /\ decision = "Pending"
    /\ terminal = "Pending"

Reserve ==
    /\ reserved = {}
    /\ reserved' = IF Mutation = "ReserveGuard" THEN {Holder, Guard} ELSE {Holder}
    /\ UNCHANGED <<oldAsk, earlierGrant, moved, guard, decision, terminal>>

AnswerAsk ==
    /\ oldAsk
    /\ oldAsk' = FALSE
    /\ UNCHANGED <<reserved, earlierGrant, moved, guard, decision, terminal>>

SettleEarlier ==
    /\ earlierGrant
    /\ earlierGrant' = FALSE
    /\ UNCHANGED <<reserved, oldAsk, moved, guard, decision, terminal>>

ReadGuard ==
    /\ reserved # {}
    /\ guard = "Pending"
    /\ (~oldAsk \/ Mutation = "IgnoreOldAsk")
    /\ (~earlierGrant \/ Mutation = "IgnoreEarlierGrant")
    /\ guard' = IF (moved = "Before" /\ Mutation # "IgnoreMoved")
                   \/ (moved = "After" /\ Mutation = "FollowFutureMove") THEN "Moved" ELSE "Read"
    /\ UNCHANGED <<reserved, oldAsk, earlierGrant, moved, decision, terminal>>

Decide ==
    /\ decision = "Pending"
    /\ guard # "Pending"
    /\ decision' = IF guard = "Read" THEN "Commit" ELSE "Refuse"
    /\ UNCHANGED <<reserved, oldAsk, earlierGrant, moved, guard, terminal>>

Fence ==
    /\ reserved # {}
    /\ decision = "Pending"
    /\ decision' = "Void"
    /\ UNCHANGED <<reserved, oldAsk, earlierGrant, moved, guard, terminal>>

Pull ==
    /\ Holder \in reserved
    /\ decision # "Pending"
    /\ terminal = "Pending"
    /\ terminal' = decision
    /\ UNCHANGED <<reserved, oldAsk, earlierGrant, moved, guard, decision>>

Spec == Init /\ [][Reserve \/ AnswerAsk \/ SettleEarlier \/ ReadGuard \/ Decide \/ Fence \/ Pull]_vars
MarkOwed == IF Mutation = "ListGuard" /\ reserved # {} THEN reserved \cup {Guard} ELSE reserved
GuardHasNoReservation == Guard \notin reserved
GuardOwesNoMark == Guard \notin MarkOwed
GuardReadsDurableOwner == guard = "Read" => ~oldAsk /\ ~earlierGrant /\ moved # "Before"
FutureMoveDoesNotRefuse == moved = "After" => guard # "Moved"
TerminalMatchesDecision == terminal # "Pending" => terminal = decision
=============================================================================
