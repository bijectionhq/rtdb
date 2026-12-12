---- MODULE XactOwnerLossSeal ----
CONSTANT Mutation
VARIABLES head, answered
vars == <<head, answered>>

Init ==
    /\ head = "Open"
    /\ ~answered

InstallFence ==
    /\ head = "Open"
    /\ head' = "Fenced"
    /\ UNCHANGED answered

LostSeal ==
    /\ head = "Open"
    /\ head' \in {"NamedLoss", "OtherLoss"}
    /\ UNCHANGED answered

Reconcile ==
    /\ ~answered
    /\ (head = "NamedLoss"
        \/ (Mutation = "AcceptOtherSuccessor" /\ head = "OtherLoss")
        \/ (Mutation = "InferFromFence" /\ head = "Fenced"))
    /\ answered' = TRUE
    /\ UNCHANGED head

Spec == Init /\ [][InstallFence \/ LostSeal \/ Reconcile]_vars
AnswerOnlyNamedLoss == answered => head = "NamedLoss"
====
