-------------------------- MODULE XactCutoverProjection --------------------------
EXTENDS Integers
CONSTANT Mutation
VARIABLES projected, owners
vars == <<projected, owners>>

Checkpoint == {"StartingOwner"}
HomeSuffix == {"NewOwner", "MergedGiver"}
OtherStream == {"ForeignOwner"}
CoveredHistory == {"PreviouslyRemovedOwner"}

Init ==
    /\ ~projected
    /\ owners = Checkpoint

Project ==
    /\ ~projected
    /\ projected' = TRUE
    /\ owners' = CASE Mutation = "SkipSuffix" -> Checkpoint
                   [] Mutation = "AcceptForeign" -> Checkpoint \cup HomeSuffix \cup OtherStream
                   [] Mutation = "ReplayCovered" -> Checkpoint \cup HomeSuffix \cup CoveredHistory
                   [] OTHER -> Checkpoint \cup HomeSuffix

Spec == Init /\ [][Project]_vars
ScansInstalledOwners == projected => HomeSuffix \subseteq owners
OnlyInstalledRoster == projected => owners \subseteq (Checkpoint \cup HomeSuffix)
==============================================================================
