---------------------------- MODULE ScopeSettlementInput ----------------------------
EXTENDS FiniteSets

CONSTANTS PurgeOnly, CheckBeforeWrite, UseEraseOwner
Inputs == {"purge", "discharge"}
VARIABLES durable, checked, owner, advanced, prefixAdvanced, matchedOwner
vars == <<durable, checked, owner, advanced, prefixAdvanced, matchedOwner>>

Init ==
    /\ durable = {} /\ checked = {} /\ owner = "receiver"
    /\ advanced = {} /\ ~prefixAdvanced /\ ~matchedOwner

Write(input) ==
    /\ input \notin durable
    /\ durable' = durable \cup {input}
    /\ UNCHANGED <<checked, owner, advanced, prefixAdvanced, matchedOwner>>

Recheck(input) ==
    /\ input \notin checked /\ (input \in durable \/ CheckBeforeWrite)
    /\ checked' = checked \cup {input}
    /\ IF durable = Inputs /\ (~PurgeOnly \/ input = "purge") THEN
           /\ advanced' = advanced \cup {IF UseEraseOwner THEN "giver" ELSE owner}
           /\ prefixAdvanced' = TRUE
       ELSE UNCHANGED <<advanced, prefixAdvanced>>
    /\ UNCHANGED <<durable, owner, matchedOwner>>

OwnerReads ==
    /\ durable = Inputs /\ ~matchedOwner
    /\ matchedOwner' = TRUE
    /\ UNCHANGED <<durable, checked, owner, advanced, prefixAdvanced>>

Spec == Init /\ [][(\E input \in Inputs : Write(input) \/ Recheck(input)) \/ OwnerReads]_vars
EveryOwnerAdvancedOrSeesReceipt ==
    durable = Inputs /\ checked = Inputs => prefixAdvanced /\ (owner \in advanced \/ matchedOwner)

=============================================================================
