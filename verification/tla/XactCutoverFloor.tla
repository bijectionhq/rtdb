------------------- MODULE XactCutoverFloor -------------------
EXTENDS Integers
CONSTANT Mutation
VARIABLES homeRoot, ownerRoot, ownerDatabaseMatches, floor, pin, cut, admitted
vars == <<homeRoot, ownerRoot, ownerDatabaseMatches, floor, pin, cut, admitted>>

Marker == 4
Minimum == 5
RootVersionsCover == homeRoot >= Marker /\ ownerRoot >= Marker
HasRoots == RootVersionsCover /\ ownerDatabaseMatches
SafeToRaise == pin = 0 \/ pin >= Minimum

Init ==
    /\ homeRoot \in {3, Marker}
    /\ ownerRoot \in {3, Marker}
    /\ ownerDatabaseMatches \in BOOLEAN
    /\ floor \in {3, Minimum}
    /\ pin \in {0, 3, Minimum}
    /\ cut \in 3..Minimum
    /\ admitted = "None"

PublishRoots ==
    /\ admitted = "None"
    /\ ~HasRoots
    /\ (SafeToRaise \/ floor >= Minimum)
    /\ homeRoot' = Marker
    /\ ownerRoot' = IF Mutation = "SkipIdleOwner" THEN ownerRoot ELSE Marker
    /\ ownerDatabaseMatches' = TRUE
    /\ UNCHANGED <<floor, pin, cut, admitted>>

Raise ==
    /\ admitted = "None"
    /\ floor < Minimum
    /\ (HasRoots \/ Mutation = "RaiseBeforeRoots")
    /\ (SafeToRaise \/ Mutation = "IgnorePin")
    /\ floor' = Minimum
    /\ UNCHANGED <<homeRoot, ownerRoot, ownerDatabaseMatches, pin, cut, admitted>>

Admit ==
    /\ admitted = "None"
    /\ \/ /\ (HasRoots \/ Mutation = "IgnoreRoots")
          /\ (floor >= Minimum \/ Mutation = "IgnoreFloor")
          /\ admitted' = "Write"
       \/ /\ (cut >= Minimum \/ Mutation = "ReadBelowMinimum")
          /\ admitted' = "Read"
       \/ /\ (HasRoots \/ Mutation = "DPrimeBeforeRoots"
                  \/ (RootVersionsCover /\ Mutation = "DPrimeForeignRoot"))
          /\ admitted' = "Birth"
    /\ UNCHANGED <<homeRoot, ownerRoot, ownerDatabaseMatches, floor, pin, cut>>

RootPublication == [][((PublishRoots /\ ~HasRoots) => ownerRoot' >= Marker)]_vars

Spec == Init /\ [][PublishRoots \/ Raise \/ Admit]_vars
WriteRequiresCompletedCutover == admitted = "Write" => HasRoots /\ floor >= Minimum
ReadsRespectCutover == admitted = "Read" => cut >= Minimum
BirthRequiresRoots == admitted = "Birth" => HasRoots
RaiseRequiresRoots == [][((floor < Minimum /\ floor' >= Minimum) => HasRoots)]_vars
RaiseRespectsPins == [][((floor < Minimum /\ floor' >= Minimum) => SafeToRaise)]_vars
==========================================================================
