------------------------------ MODULE XactFencedDigest ------------------------------
CONSTANT Mutation
VARIABLES reports, retained, plan
vars == <<reports, retained, plan>>

Plan(kind, digest) == [kind |-> kind, digest |-> digest]

Init ==
    /\ reports \in {{}, {1}, {2}, {1, 2}}
    /\ retained \in {0, 1, 2}
    /\ plan = Plan("Unread", 0)

Build ==
    /\ plan.kind = "Unread"
    /\ plan' =
         CASE Mutation = "DigestFromMark" -> Plan("Void", 0)
           [] retained # 0 /\ reports \subseteq {retained} -> Plan("Retained", retained)
           [] retained # 0 -> Plan("Mismatch", 0)
           [] reports = {} -> IF Mutation = "LeaveNeverHeldUndecided" THEN Plan("Pending", 0) ELSE Plan("NeverHeld", 0)
           [] reports = {1} -> Plan("Void", IF Mutation = "PlaceholderDigest" THEN 0 ELSE 1)
           [] reports = {2} -> Plan("Void", 2)
           [] Mutation = "IgnoreDigestMismatch" -> Plan("Void", 1)
           [] OTHER -> Plan("Mismatch", 0)
    /\ UNCHANGED <<reports, retained>>

Spec == Init /\ [][Build]_vars

ConvergesWithNoEvidence ==
    (plan.kind # "Unread" /\ retained = 0 /\ reports = {}) => plan.kind = "NeverHeld"

VoidUsesHeld == plan.kind = "Void" => retained = 0 /\ reports = {plan.digest}

RetainedAgrees == plan.kind = "Retained" => retained = plan.digest /\ reports \subseteq {plan.digest}
=============================================================================
