------------------------- MODULE ControlMarkHeader -------------------------
EXTENDS Integers

CONSTANTS OmitMarkTime, IndexControl, RejectPhysicalRegression

NoTime == 0
Times == 1..3
VARIABLES floor, homeTime, headerTime, recordedBatch, accepted, phase
vars == <<floor, homeTime, headerTime, recordedBatch, accepted, phase>>

Init ==
    /\ floor \in {NoTime} \cup Times
    /\ homeTime \in Times
    /\ floor = NoTime \/ homeTime <= floor
    /\ headerTime = NoTime
    /\ recordedBatch = NoTime
    /\ accepted = FALSE
    /\ phase = 0

SealMark ==
    /\ phase = 0
    /\ headerTime' = IF OmitMarkTime THEN NoTime ELSE floor
    /\ recordedBatch' = IF IndexControl THEN headerTime' ELSE NoTime
    /\ phase' = 1
    /\ UNCHANGED <<floor, homeTime, accepted>>

OpenLaterHomeFrame ==
    /\ phase = 1
    /\ accepted' = ~RejectPhysicalRegression \/ headerTime <= homeTime
    /\ phase' = 2
    /\ UNCHANGED <<floor, homeTime, headerTime, recordedBatch>>

Spec == Init /\ [][SealMark \/ OpenLaterHomeFrame]_vars
MarkSealsItsLineTime == phase >= 1 => headerTime = floor
ControlDoesNotSetBatchTime == recordedBatch = NoTime
ControlInterleaveIsAccepted == phase = 2 => accepted
=============================================================================
