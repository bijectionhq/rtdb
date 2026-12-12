------------------------------ MODULE XactVoidRun ------------------------------
EXTENDS Naturals, Sequences
CONSTANT Mutation
VARIABLES stream, wanted, index, result
vars == <<stream, wanted, index, result>>

Void1 == [kind |-> "Void", v |-> 1, epoch |-> 2]
Void2 == [kind |-> "Void", v |-> 2, epoch |-> 3]
Other == [kind |-> "Data", v |-> 0, epoch |-> 3]
Control == [kind |-> "Control", v |-> 0, epoch |-> 2]

Init ==
    /\ stream \in {<<>>, <<Void1>>, <<Void1, Void2>>, <<Void1, Control, Void2>>,
                   <<Void1, Control, Other>>, <<Void1, Other, Void2>>}
    /\ wanted \in {1, 2}
    /\ index = 1
    /\ result = "Scanning"

Scan ==
    /\ result = "Scanning"
    /\ IF index > Len(stream)
          THEN /\ result' = IF Mutation = "UnfinishedIsAbsent" THEN "Absent" ELSE "Wait"
               /\ UNCHANGED index
          ELSE LET frame == stream[index] IN
               /\ result' = CASE Mutation = "FirstEpochOnly" /\ frame.epoch > 2 -> "Wait"
                               [] frame.kind = "Void" /\ frame.v = wanted -> "Void"
                               [] frame.kind = "Data" /\ Mutation # "ScanAfterRun" -> "Absent"
                               [] OTHER -> "Scanning"
               /\ index' = index + 1
    /\ UNCHANGED <<stream, wanted>>

Spec == Init /\ [][Scan]_vars

HasEnd == \E i \in 1..Len(stream): stream[i].kind = "Data"
VoidInRun ==
    \E i \in 1..Len(stream):
        /\ stream[i].kind = "Void"
        /\ stream[i].v = wanted
        /\ \A j \in 1..(i - 1): stream[j].kind # "Data"

RunScopedVoid == result = "Void" => VoidInRun
OnlyEndedRunIsAbsent == result = "Absent" => HasEnd /\ ~VoidInRun
NoMissedVoid == result \in {"Wait", "Absent"} => ~VoidInRun
=============================================================================
