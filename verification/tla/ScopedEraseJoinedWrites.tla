------------------------------ MODULE ScopedEraseJoinedWrites ------------------------------
EXTENDS Naturals
CONSTANT Bug
VARIABLES phase, eraseGranted, writeVersion, eraseVersion, writeAppends, together
vars == <<phase, eraseGranted, writeVersion, eraseVersion, writeAppends, together>>

Init ==
    /\ phase = "ask"
    /\ ~eraseGranted
    /\ writeVersion = 0 /\ eraseVersion = 0 /\ writeAppends = 0
    /\ ~together

Grant ==
    /\ phase = "ask"
    /\ eraseGranted' \in BOOLEAN
    /\ phase' = "append"
    /\ writeVersion' = 1
    /\ eraseVersion' = IF eraseGranted' THEN 2 ELSE 0
    /\ UNCHANGED <<writeAppends, together>>

Append ==
    /\ phase = "append"
    /\ phase' = IF eraseGranted THEN "done" ELSE "retry"
    /\ writeAppends' = IF ~eraseGranted /\ Bug = "DropJoined" THEN 0 ELSE 1
    /\ together' = eraseGranted /\ Bug # "SeparateAppend"
    /\ UNCHANGED <<eraseGranted, writeVersion, eraseVersion>>

TryAgain ==
    /\ phase = "retry"
    /\ phase' = "done"
    /\ eraseGranted'
    /\ eraseVersion' = 3
    /\ writeAppends' = IF Bug = "RepeatJoined" THEN writeAppends + 1 ELSE writeAppends
    /\ UNCHANGED <<writeVersion, together>>

Next == Grant \/ Append \/ TryAgain
Spec == Init /\ [][Next]_vars

JoinedSettledExactlyOnce == phase \in {"retry", "done"} => writeAppends = 1
FramedBatchContiguous == phase = "done" /\ eraseVersion = 2 => together /\ eraseVersion = writeVersion + 1
DeferredGrantPlain == phase = "retry" => ~eraseGranted /\ eraseVersion = 0
============================================================================================
