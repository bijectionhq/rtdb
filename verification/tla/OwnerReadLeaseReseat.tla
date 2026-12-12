----------------------------- MODULE OwnerReadLeaseReseat ----------------------
EXTENDS Naturals
CONSTANT Mutation
VARIABLES elapsed, renewedOld, advanced, reading
vars == <<elapsed, renewedOld, advanced, reading>>
Ttl == 2
Skew == 1
Ready == Ttl + Skew

Init == /\ elapsed = 0 /\ ~renewedOld /\ ~advanced /\ ~reading
Tick == /\ elapsed < Ready /\ elapsed' = elapsed + 1
        /\ UNCHANGED <<renewedOld, advanced, reading>>
Read == /\ ~reading /\ reading' = TRUE /\ UNCHANGED <<elapsed, renewedOld, advanced>>
RenewOld == /\ Mutation = "RenewOld" /\ renewedOld' = TRUE
            /\ UNCHANGED <<elapsed, advanced, reading>>
Advance ==
    /\ elapsed >= (CASE Mutation = "NoWait" -> 0 [] Mutation = "NoSkew" -> Ttl [] OTHER -> Ready)
    /\ advanced' = TRUE
    /\ UNCHANGED <<elapsed, renewedOld, reading>>

Spec == Init /\ [][Tick \/ Read \/ RenewOld \/ Advance]_vars
NoRetentionWhilePredecessorMayRead == advanced => elapsed >= Ready
PredecessorCannotRenew == ~renewedOld
NewSeatCanRead == ~reading => ENABLED Read
=============================================================================
