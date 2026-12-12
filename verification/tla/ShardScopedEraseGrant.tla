------------------------------ MODULE ShardScopedEraseGrant ------------------------------
EXTENDS Naturals

CONSTANT Bug
VARIABLES turn, attempted, copied, young, ticket, v, written, held, checked, reasked
vars == <<turn, attempted, copied, young, ticket, v, written, held, checked, reasked>>

Init ==
    /\ ~turn /\ ~attempted /\ ~copied
    /\ young \in BOOLEAN
    /\ ticket = 0 /\ ~v /\ ~written /\ ~held /\ checked = 0 /\ ~reasked

Ask ==
    /\ ticket = 0
    /\ turn' /\ ticket' = 1
    /\ UNCHANGED <<attempted, copied, young, v, written, held, checked, reasked>>

Freeze ==
    /\ ~attempted
    /\ (turn \/ Bug = "FreezeBeforeTurn")
    /\ attempted'
    /\ checked' = IF turn THEN checked ELSE 1
    /\ UNCHANGED <<turn, copied, young, ticket, v, written, held, reasked>>

Copy ==
    /\ attempted /\ ~copied
    /\ copied'
    /\ UNCHANGED <<turn, attempted, young, ticket, v, written, held, checked, reasked>>

Allocate ==
    /\ turn /\ attempted /\ ~v
    /\ (copied \/ Bug = "SkipCopy")
    /\ (young \/ Bug = "SkipAge")
    /\ v' /\ checked' = IF copied /\ young THEN checked ELSE 2
    /\ UNCHANGED <<turn, attempted, copied, young, ticket, written, held, reasked>>

Write ==
    /\ v /\ ~written
    /\ written'
    /\ UNCHANGED <<turn, attempted, copied, young, ticket, v, held, checked, reasked>>

Hold ==
    /\ v /\ ~held
    /\ (written \/ Bug = "EarlyHold")
    /\ held'
    /\ UNCHANGED <<turn, attempted, copied, young, ticket, v, written, checked, reasked>>

Failover ==
    /\ ticket = 1 /\ ~reasked
    /\ ticket' = 2 /\ ~turn'
    /\ UNCHANGED <<attempted, copied, young, v, written, held, checked, reasked>>

OldTicket ==
    /\ ticket = 2 /\ ~reasked
    /\ reasked' = (Bug # "RefuseUnknown")
    /\ checked' = IF reasked' THEN checked ELSE 3
    /\ turn' = reasked'
    /\ UNCHANGED <<attempted, copied, young, ticket, v, written, held>>

Next == Ask \/ Freeze \/ Copy \/ Allocate \/ Write \/ Hold \/ Failover \/ OldTicket
Spec == Init /\ [][Next]_vars

TurnBeforeFreeze == checked # 1
YoungCompleteFreezeBeforeAllocation == checked # 2
DurableBeforeHold == held => written
UnknownTicketReasks == checked # 3
============================================================================================
