------------------- MODULE XactFenceSealOrder -------------------

CONSTANT Mutation
VARIABLES barrier, sealed, barredGrant, barredRegister
vars == <<barrier, sealed, barredGrant, barredRegister>>

Init ==
    /\ barrier = FALSE
    /\ sealed = FALSE
    /\ barredGrant = FALSE
    /\ barredRegister = FALSE

PublishIntent ==
    /\ ~barrier
    /\ barrier' = TRUE
    /\ UNCHANGED <<sealed, barredGrant, barredRegister>>

Seal ==
    /\ ~sealed
    /\ (barrier \/ Mutation = "SealFirst")
    /\ sealed' = TRUE
    /\ UNCHANGED <<barrier, barredGrant, barredRegister>>

TryOldGrant ==
    /\ barrier
    /\ barredGrant' = (Mutation = "AllowOldGrant")
    /\ UNCHANGED <<barrier, sealed, barredRegister>>

TryOldRegistration ==
    /\ barrier
    /\ barredRegister' = (Mutation = "AllowOldRegistration")
    /\ UNCHANGED <<barrier, sealed, barredGrant>>

Next == PublishIntent \/ Seal \/ TryOldGrant \/ TryOldRegistration
Spec == Init /\ [][Next]_vars

SealRequiresBarrier == sealed => barrier
BarsOldGrant == ~barredGrant
BarsOldRegistration == ~barredRegister

================================================================
