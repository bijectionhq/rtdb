----------------------------- MODULE MarkTimeFloor -----------------------------
EXTENDS Integers, Sequences

CONSTANT UseLeaseAsTime

VARIABLES line, leaseTime, marked, timeFloor
vars == <<line, leaseTime, marked, timeFloor>>

NoTime == -1
AtLine(v) ==
    LET timed == {i \in 1..v : line[i] # NoTime}
    IN IF timed = {} THEN NoTime
       ELSE CHOOSE t \in 0..3 :
           \E i \in timed : /\ t = line[i]
                            /\ \A j \in timed : j <= i

Init ==
    /\ line = <<>>
    /\ leaseTime = 3
    /\ marked = 0
    /\ timeFloor = NoTime

Grant ==
    /\ Len(line) < 4
    /\ \E t \in NoTime..leaseTime :
        /\ (t = NoTime \/ t >= AtLine(Len(line)))
        /\ line' = Append(line, t)
    /\ UNCHANGED <<leaseTime, marked, timeFloor>>

Mark ==
    /\ marked' = Len(line)
    /\ timeFloor' = IF UseLeaseAsTime THEN leaseTime ELSE AtLine(marked')
    /\ UNCHANGED <<line, leaseTime>>

Next == Grant \/ Mark
Spec == Init /\ [][Next]_vars

MarkCarriesItsLineTime == timeFloor = AtLine(marked)

===============================================================================
