------------------------------ MODULE XactCutoverOpen ------------------------------
CONSTANT Mutation
VARIABLES placed, cached, mode, clean, opened, scanned, publishes

vars == <<placed, cached, mode, clean, opened, scanned, publishes>>

Init ==
    /\ placed \in BOOLEAN
    /\ cached \in BOOLEAN
    /\ (cached => placed)
    /\ mode \in {"ReadOnly", "Sealed", "Writable"}
    /\ clean \in BOOLEAN
    /\ opened = "Pending"
    /\ scanned = FALSE
    /\ publishes = FALSE

Open ==
    /\ opened = "Pending"
    /\ LET mustScan == placed /\ ~cached
           scanNow == mustScan /\ (Mutation # "SkipReadScan" \/ mode = "Writable")
           passed == ~scanNow \/ clean
       IN
           /\ scanned' = scanNow
           /\ opened' = IF passed /\ ~(Mutation = "RequireReaderMarker" /\ mode # "Writable" /\ mustScan)
                        THEN "Admitted" ELSE "Refused"
           /\ publishes' = scanNow /\ clean /\ (mode = "Writable" \/ Mutation = "WriteFromReader")
    /\ UNCHANGED <<placed, cached, mode, clean>>

Spec == Init /\ [][Open]_vars

UnmarkedOpenScans == opened = "Admitted" /\ placed /\ ~cached => scanned /\ clean
CleanReaderOpens == opened # "Pending" /\ mode # "Writable" /\ clean => opened = "Admitted"
MarkerOnlyForWritable == publishes => mode = "Writable" /\ placed /\ ~cached /\ scanned /\ clean
WritableOpenPublishes == opened = "Admitted" /\ mode = "Writable" /\ placed /\ ~cached => publishes
=============================================================================
