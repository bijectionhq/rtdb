------------------- MODULE XactCutoverFloor -------------------
EXTENDS Integers
CONSTANT Mutation
VARIABLES homeRoot, ownerRoot, ownerDatabaseMatches, floor, annex, pin, cut, admitted
vars == <<homeRoot, ownerRoot, ownerDatabaseMatches, floor, annex, pin, cut, admitted>>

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
    /\ annex \in {3, floor}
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
    /\ UNCHANGED <<floor, annex, pin, cut, admitted>>

Raise ==
    /\ admitted = "None"
    /\ floor < Minimum
    /\ (HasRoots \/ Mutation = "RaiseBeforeRoots")
    /\ (SafeToRaise \/ Mutation = "IgnorePin")
    /\ floor' = Minimum
    /\ UNCHANGED <<homeRoot, ownerRoot, ownerDatabaseMatches, annex, pin, cut, admitted>>

PublishAdmissionFloor ==
    /\ admitted = "None"
    /\ annex < floor
    /\ annex' = floor
    /\ UNCHANGED <<homeRoot, ownerRoot, ownerDatabaseMatches, floor, pin, cut, admitted>>

Admit ==
    /\ admitted = "None"
    /\ \/ /\ (HasRoots \/ Mutation = "IgnoreRoots")
          /\ (floor >= Minimum \/ Mutation = "IgnoreFloor")
          /\ (annex >= Minimum \/ Mutation \in {"IgnoreFloor", "IgnoreAnnex"})
          /\ admitted' = "Write"
       \/ /\ (cut >= (IF Mutation = "ReadAtMarker" THEN Marker ELSE Minimum) \/ Mutation = "ReadBelowMinimum")
          /\ admitted' = "Read"
       \/ /\ (HasRoots \/ Mutation = "DPrimeBeforeRoots"
                  \/ (RootVersionsCover /\ Mutation = "DPrimeForeignRoot"))
          /\ admitted' = "Birth"
    /\ UNCHANGED <<homeRoot, ownerRoot, ownerDatabaseMatches, floor, annex, pin, cut>>

RootPublication == [][((PublishRoots /\ ~HasRoots) => ownerRoot' >= Marker)]_vars

Spec == Init /\ [][PublishRoots \/ Raise \/ PublishAdmissionFloor \/ Admit]_vars
WriteRequiresCompletedCutover == admitted = "Write" => HasRoots /\ floor >= Minimum
WriteRequiresAdmissionFloor == admitted = "Write" => annex >= Minimum
ReadsRespectCutover == admitted = "Read" => cut >= Minimum
FoldedCutCheck == cut >= floor /\ (IF Mutation = "RejectMarker" THEN cut > Marker ELSE cut >= Marker)
FoldedCutRespectsMarker == FoldedCutCheck => cut >= Marker
FoldedCutKeepsMarkerEquality == (cut = Marker /\ floor < Minimum) => FoldedCutCheck
BirthRequiresRoots == admitted = "Birth" => HasRoots
RaiseRequiresRoots == [][((floor < Minimum /\ floor' >= Minimum) => HasRoots)]_vars
RaiseRespectsPins == [][((floor < Minimum /\ floor' >= Minimum) => SafeToRaise)]_vars
==========================================================================
