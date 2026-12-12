-------------------------- MODULE XactCutoverProjection --------------------------
EXTENDS Integers
CONSTANT Mutation
VARIABLES projected, owners, scanned
vars == <<projected, owners, scanned>>

Checkpoint == {"StartingOwner"}
HomeSuffix == {"NewOwner", "MergedGiver"}
OtherStream == {"ForeignOwner"}
CoveredHistory == {"PreviouslyRemovedOwner"}

Init ==
    /\ ~projected
    /\ owners = Checkpoint
    /\ scanned = {}

Project ==
    /\ ~projected
    /\ projected' = TRUE
    /\ owners' = CASE Mutation = "SkipSuffix" -> Checkpoint
                   [] Mutation = "AcceptForeign" -> Checkpoint \cup HomeSuffix \cup OtherStream
                   [] Mutation = "ReplayCovered" -> Checkpoint \cup HomeSuffix \cup CoveredHistory
                   [] OTHER -> Checkpoint \cup HomeSuffix
    /\ UNCHANGED scanned

OpenOwners ==
    /\ projected /\ scanned = {}
    /\ scanned' = IF Mutation = "OpenCheckpointRoster" THEN Checkpoint ELSE owners
    /\ UNCHANGED <<projected, owners>>

Spec == Init /\ [][Project \/ OpenOwners]_vars
ScansInstalledOwners == projected => HomeSuffix \subseteq owners
OnlyInstalledRoster == projected => owners \subseteq (Checkpoint \cup HomeSuffix)
OpensProjectedRoster == scanned # {} => scanned = owners
==============================================================================
