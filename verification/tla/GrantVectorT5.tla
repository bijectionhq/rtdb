----------------------------- MODULE GrantVectorT5 -----------------------------
EXTENDS Integers

CONSTANT Mutant
VARIABLES top, seen, known, gap, durable, reply
vars == <<top, seen, known, gap, durable, reply>>

Init ==
    /\ top = 5
    /\ seen = 5
    /\ known = 5
    /\ durable = 5
    /\ gap = FALSE
    /\ reply = "none"

Grant ==
    /\ top < 10
    /\ top' = top + 1
    /\ UNCHANGED <<seen, known, gap, durable, reply>>

Land ==
    /\ durable < top
    /\ durable' = durable + 1
    /\ UNCHANGED <<top, seen, known, gap, reply>>

Receive ==
    /\ \E from \in 0..top :
        /\ seen' = IF from = 0 \/ from = seen THEN top ELSE 0
        /\ known' = IF seen' = 0 THEN 0 ELSE top
        /\ gap' = seen' = 0
    /\ UNCHANGED <<top, durable, reply>>

Ask ==
    /\ \E asked \in 5..top : reply' =
           IF (~gap \/ Mutant = "UseGap") /\
              ((seen >= asked /\ known <= durable) \/ Mutant = "GuessComplete")
           THEN IF durable >= asked THEN "complete" ELSE "unsafe"
           ELSE IF Mutant = "GuessIncomplete" THEN "incomplete" ELSE "home"
    /\ UNCHANGED <<top, seen, known, gap, durable>>

Next == Grant \/ Land \/ Receive \/ Ask
Spec == Init /\ [][Next]_vars

T5 == reply \notin {"unsafe", "incomplete"}

===============================================================================
