------------------- MODULE XactFenceIntentReplay -------------------
EXTENDS Integers

CONSTANT Mutation
VARIABLES epoch, intent, checkpoint, phase, admitted
vars == <<epoch, intent, checkpoint, phase, admitted>>

Init ==
    /\ epoch = 1
    /\ intent = 1
    /\ checkpoint = 0
    /\ phase = "Folded"
    /\ admitted = FALSE

PublishCheckpoint ==
    /\ phase = "Folded"
    /\ checkpoint' = intent
    /\ phase' = "Checkpoint"
    /\ UNCHANGED <<epoch, intent, admitted>>

Reopen ==
    /\ phase = "Checkpoint"
    /\ intent' = IF Mutation = "ForgetIntent" THEN 0 ELSE checkpoint
    /\ phase' = "Reopened"
    /\ UNCHANGED <<epoch, checkpoint, admitted>>

Register ==
    /\ phase = "Reopened"
    /\ admitted' = intent # epoch \/ Mutation = "IgnoreIntent"
    /\ phase' = "Registered"
    /\ UNCHANGED <<epoch, intent, checkpoint>>

ReplaceEpoch ==
    /\ phase = "Registered"
    /\ epoch' = 2
    /\ intent' = 0
    /\ phase' = "Reopened"
    /\ admitted' = FALSE
    /\ UNCHANGED checkpoint

Next == PublishCheckpoint \/ Reopen \/ Register \/ ReplaceEpoch
Spec == Init /\ [][Next]_vars

OldEpochRegistrationBarred == epoch = 1 => ~admitted

===================================================================
