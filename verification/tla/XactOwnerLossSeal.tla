---- MODULE XactOwnerLossSeal ----
CONSTANT Mutation
VARIABLES head, answered, readBack
vars == <<head, answered, readBack>>

Init ==
    /\ head = "Open"
    /\ ~answered
    /\ readBack = "Unread"

InstallFence ==
    /\ head = "Open"
    /\ head' = "Fenced"
    /\ UNCHANGED <<answered, readBack>>

LostSeal ==
    /\ head = "Open"
    /\ head' \in {"NamedLoss", "OtherLoss"}
    /\ UNCHANGED <<answered, readBack>>

Reconcile ==
    /\ ~answered
    /\ (head = "NamedLoss"
        \/ (Mutation = "AcceptOtherSuccessor" /\ head = "OtherLoss")
        \/ (Mutation = "InferFromFence" /\ head = "Fenced"))
    /\ answered' = TRUE
    /\ UNCHANGED <<head, readBack>>

ReadSealedLoss ==
    /\ readBack = "Unread"
    /\ readBack' =
        CASE head \in {"NamedLoss", "OtherLoss"} -> head
          [] head = "Fenced" /\ Mutation = "ReadFenceAsLoss" -> "NamedLoss"
          [] OTHER -> "NoLoss"
    /\ UNCHANGED <<head, answered>>

ProjectOwnerReceipt ==
    /\ ~answered
    /\ (readBack = "NamedLoss" \/ (Mutation = "ProjectOtherSuccessor" /\ readBack = "OtherLoss"))
    /\ answered' = TRUE
    /\ UNCHANGED <<head, readBack>>

Spec == Init /\ [][InstallFence \/ LostSeal \/ Reconcile \/ ReadSealedLoss \/ ProjectOwnerReceipt]_vars
AnswerOnlyNamedLoss == answered => head = "NamedLoss"
ReadOnlySealedSuccessor == readBack \in {"NamedLoss", "OtherLoss"} => readBack = head
====
