------------------------- MODULE XactCutoverSnapshot -------------------------
CONSTANT Mutation
VARIABLES prepared, requested, encoded, accepted, checked
vars == <<prepared, requested, encoded, accepted, checked>>

Init ==
    /\ prepared \in BOOLEAN
    /\ requested \in BOOLEAN
    /\ encoded = "Pending"
    /\ accepted = FALSE
    /\ checked = FALSE

Publish ==
    /\ encoded = "Pending"
    /\ encoded' = IF (prepared /\ requested) \/ Mutation = "MarkNeverPrepared"
                  THEN "Checked" ELSE "Unchecked"
    /\ UNCHANGED <<prepared, requested, accepted, checked>>

Open ==
    /\ encoded # "Pending"
    /\ ~accepted
    /\ (prepared \/ encoded = "Unchecked" \/ Mutation = "MarkNeverPrepared")
    /\ accepted' = TRUE
    /\ checked' = (encoded = "Checked" \/ Mutation = "OpenUncheckedAsChecked")
    /\ UNCHANGED <<prepared, requested, encoded>>

Spec == Init /\ [][Publish \/ Open]_vars
CutoverMarkerIsPlacedOnly == encoded = "Checked" => prepared
UncheckedStaysUnchecked == (accepted /\ checked) => encoded = "Checked"
=============================================================================
