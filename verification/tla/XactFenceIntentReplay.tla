------------------- MODULE XactFenceIntentReplay -------------------
EXTENDS Integers

CONSTANT Mutation
VARIABLES epoch, intent, checkpoint, phase, admitted, ownLog
vars == <<epoch, intent, checkpoint, phase, admitted, ownLog>>

Init ==
    /\ epoch = 1
    /\ intent = 1
    /\ checkpoint = 0
    /\ phase = "Folded"
    /\ admitted = FALSE
    /\ ownLog \in BOOLEAN

PublishCheckpoint ==
    /\ phase = "Folded"
    /\ checkpoint' = IF Mutation = "LoseHomeLogIntent" /\ ~ownLog THEN 0 ELSE intent
    /\ phase' = "Checkpoint"
    /\ UNCHANGED <<epoch, intent, admitted, ownLog>>

Reopen ==
    /\ phase = "Checkpoint"
    /\ intent' = IF Mutation = "ForgetIntent" THEN 0 ELSE checkpoint
    /\ phase' = "Reopened"
    /\ UNCHANGED <<epoch, checkpoint, admitted, ownLog>>

Register ==
    /\ phase = "Reopened"
    /\ admitted' = intent # epoch \/ Mutation = "IgnoreIntent"
    /\ phase' = "Registered"
    /\ UNCHANGED <<epoch, intent, checkpoint, ownLog>>

ReplaceEpoch ==
    /\ phase = "Registered"
    /\ epoch' = 2
    /\ intent' = 0
    /\ phase' = "Reopened"
    /\ admitted' = FALSE
    /\ UNCHANGED <<checkpoint, ownLog>>

Next == PublishCheckpoint \/ Reopen \/ Register \/ ReplaceEpoch
Spec == Init /\ [][Next]_vars

OldEpochRegistrationBarred == epoch = 1 => ~admitted

===================================================================
