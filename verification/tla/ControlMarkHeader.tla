------------------------- MODULE ControlMarkHeader -------------------------
EXTENDS Integers

CONSTANTS OmitMarkTime, IndexControl, RejectPhysicalRegression, ForgetSuccessorFloor

NoTime == 0
Times == 1..3
Max(a, b) == IF a >= b THEN a ELSE b
VARIABLES floor, clock, homeTime, headerTime, grantFloor, successorTime, recordedBatch, accepted, phase
vars == <<floor, clock, homeTime, headerTime, grantFloor, successorTime, recordedBatch, accepted, phase>>

Init ==
    /\ floor \in {NoTime} \cup Times
    /\ clock \in {NoTime} \cup Times
    /\ homeTime \in Times
    /\ floor = NoTime \/ homeTime <= floor
    /\ headerTime = NoTime
    /\ grantFloor = floor
    /\ successorTime = NoTime
    /\ recordedBatch = NoTime
    /\ accepted = FALSE
    /\ phase = 0

SealMark ==
    /\ phase = 0
    /\ headerTime' = IF OmitMarkTime THEN NoTime ELSE Max(floor, clock)
    /\ grantFloor' = Max(floor, clock)
    /\ recordedBatch' = IF IndexControl THEN headerTime' ELSE NoTime
    /\ phase' = 1
    /\ UNCHANGED <<floor, clock, homeTime, accepted, successorTime>>

OpenLaterHomeFrame ==
    /\ phase = 1
    /\ accepted' = ~RejectPhysicalRegression \/ headerTime <= homeTime
    /\ phase' = 2
    /\ UNCHANGED <<floor, clock, homeTime, headerTime, grantFloor, successorTime, recordedBatch>>

ResumeAndGrant ==
    /\ phase = 2
    /\ LET resumed == IF ForgetSuccessorFloor THEN floor ELSE headerTime
       IN successorTime' = Max(1, resumed)
    /\ phase' = 3
    /\ UNCHANGED <<floor, clock, homeTime, headerTime, grantFloor, recordedBatch, accepted>>

Spec == Init /\ [][SealMark \/ OpenLaterHomeFrame \/ ResumeAndGrant]_vars
MarkSealsItsLineTime == phase >= 1 => headerTime = Max(floor, clock)
LaterGrantsCoverMarkTime == /\ (phase >= 1 => grantFloor >= headerTime)
                           /\ (phase = 3 => successorTime >= headerTime)
ControlDoesNotSetBatchTime == recordedBatch = NoTime
ControlInterleaveIsAccepted == phase >= 2 => accepted
=============================================================================
