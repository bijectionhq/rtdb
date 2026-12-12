------------------------------ MODULE OwnerPageHandoff ------------------------------
EXTENDS Integers

CONSTANTS AllowBoundaryAsOwnerPage, AllowForeignTime, AllowOwedMark, DefaultUntimed, AllowPastTerminal, AllowWrongOpen
Giver == 1
Receiver == 2
Handoff == 3
NoTime == -1
Terminal == Handoff - 2

VARIABLES through, pageOwner, witness, frameOwner, frameAt, frameTime,
          judgeTop, ownerSealed, ownerGrant, fenced, retired, hint, straddles, accepted, time
vars == <<through, pageOwner, witness, frameOwner, frameAt, frameTime,
          judgeTop, ownerSealed, ownerGrant, fenced, retired, hint, straddles, accepted, time>>

Init ==
    /\ through \in {Handoff - 1, Handoff}
    /\ pageOwner \in {Giver, Receiver}
    /\ witness \in {"none", "frame", "mark"}
    /\ frameOwner \in {Giver, Receiver}
    /\ frameAt \in 1..Handoff
    /\ frameTime \in {NoTime, 1, 2}
    /\ judgeTop \in {Handoff - 1, Handoff}
    /\ ownerSealed \in 1..Handoff
    /\ ownerGrant \in 1..judgeTop
    /\ fenced \in BOOLEAN
    /\ retired \in BOOLEAN
    /\ hint \in {0, Giver, Receiver}
    /\ straddles \in BOOLEAN
    /\ accepted = FALSE
    /\ time = NoTime

Verify ==
    /\ ~accepted
    /\ pageOwner = Giver
    /\ (((hint = 0 \/ hint = pageOwner) /\ ~straddles) \/ AllowWrongOpen)
    /\ through <= judgeTop
    /\ through < Handoff \/ AllowBoundaryAsOwnerPage
    /\ (fenced \/ ownerSealed >= (IF ownerGrant <= through THEN ownerGrant ELSE through))
    /\ CASE witness = "none" -> time' = NoTime
         [] witness = "frame" -> /\ frameAt <= through
                                 /\ frameOwner = pageOwner \/ AllowForeignTime
                                 /\ ~retired \/ frameAt <= Terminal \/ AllowPastTerminal
                                 /\ frameTime # NoTime \/ DefaultUntimed
                                 /\ time' = IF frameTime = NoTime THEN 0 ELSE frameTime
         [] witness = "mark" -> /\ through = judgeTop
                                /\ ownerSealed >= ownerGrant \/ AllowOwedMark
                                /\ time' = 2
    /\ accepted' = TRUE
    /\ UNCHANGED <<through, pageOwner, witness, frameOwner, frameAt, frameTime, judgeTop, ownerSealed, ownerGrant, fenced, retired, hint, straddles>>

Spec == Init /\ [][Verify]_vars
GiverPagePrecedesBoundary == accepted => through < Handoff
OpenNamesOneOwner == accepted => (hint = 0 \/ hint = pageOwner) /\ ~straddles
TimeHasAuthenticatedSource == accepted =>
    CASE witness = "none" -> time = NoTime
      [] witness = "frame" -> /\ frameOwner = pageOwner /\ frameAt <= through
                              /\ ~retired \/ frameAt <= Terminal
                              /\ frameTime # NoTime /\ time = frameTime
      [] witness = "mark" -> through = judgeTop /\ ownerSealed >= ownerGrant /\ time = 2

=============================================================================
