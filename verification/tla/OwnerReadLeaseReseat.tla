----------------------------- MODULE OwnerReadLeaseReseat ----------------------
EXTENDS Naturals
CONSTANT Mutation
VARIABLES elapsed, renewedOld, advanced, reading, predecessorReadAt
vars == <<elapsed, renewedOld, advanced, reading, predecessorReadAt>>
Ttl == 2
RateMargin == 1
SchedulingMargin == 1
Ready == Ttl + RateMargin + SchedulingMargin
Sent == 0
Received == 1

PredecessorRead ==
    /\ elapsed >= Received
    /\ elapsed < (IF Mutation = "FromReply" THEN Received ELSE Sent) + Ttl
    /\ predecessorReadAt' = elapsed
    /\ UNCHANGED <<elapsed, renewedOld, advanced, reading>>

Init == /\ elapsed = 0 /\ ~renewedOld /\ ~advanced /\ ~reading /\ predecessorReadAt = Sent
Tick == /\ elapsed < Ready /\ elapsed' = elapsed + 1
        /\ UNCHANGED <<renewedOld, advanced, reading, predecessorReadAt>>
Read == /\ ~reading /\ reading' = TRUE /\ UNCHANGED <<elapsed, renewedOld, advanced, predecessorReadAt>>
RenewOld == /\ Mutation = "RenewOld" /\ renewedOld' = TRUE
            /\ UNCHANGED <<elapsed, advanced, reading, predecessorReadAt>>
Advance ==
    /\ elapsed >= (CASE Mutation = "NoWait" -> 0 [] Mutation = "NoSkew" -> Ttl + SchedulingMargin [] OTHER -> Ready)
    /\ advanced' = TRUE
    /\ UNCHANGED <<elapsed, renewedOld, reading, predecessorReadAt>>

Spec == Init /\ [][Tick \/ Read \/ RenewOld \/ Advance \/ PredecessorRead]_vars
NoRetentionWhilePredecessorMayRead == advanced => elapsed >= Ready
PredecessorCannotRenew == ~renewedOld
NewSeatCanRead == ~reading => ENABLED Read
ReaderMeasuresFromSend == predecessorReadAt < Sent + Ttl
=============================================================================
