------------------------------ MODULE ReservationBookR40 -----------------------------
EXTENDS Naturals

CONSTANT Mutation
VARIABLE s

OldTurns == 1..2
Giver == "giver"
Kept == "kept"
Receiver == "receiver"
Phases == {"open", "closed", "carried", "moved"}
NoRestart == "none"

\* Two projections share a trace: conversion at first Prepare, then a later
\* Place that moves one cell of a two-cell footprint while keeping its peer.
Init ==
    \E capacity \in 0..2 :
        s = [ capacity |-> capacity,
              prepared |-> FALSE, converted |-> [i \in {} |-> i], lapsed |-> {},
              phase |-> "open", issued |-> FALSE, answered |-> FALSE,
              memory |-> {}, disk |-> {}, carry |-> FALSE, carryDisk |-> FALSE,
              recovering |-> NoRestart, restarted |-> FALSE,
              verdict |-> "none", overtaken |-> FALSE, rivalAnswered |-> FALSE ]

Prepare ==
    /\ ~s.prepared
    /\ s' = [s EXCEPT
               !.prepared = TRUE,
               !.converted = [i \in 1..s.capacity |->
                   IF Mutation = "ReverseConversion" THEN 13 - i ELSE 10 + i],
               !.lapsed = OldTurns \ (1..s.capacity)]

Owners == {Kept, IF s.phase = "moved" THEN Receiver ELSE Giver}

Intake(owner) ==
    /\ owner \in Owners
    /\ owner # s.recovering
    /\ (owner # Giver \/ s.phase = "open")

Issue ==
    /\ s.prepared
    /\ ~s.issued
    /\ s' = [s EXCEPT !.issued = TRUE]

Reserve(owner) ==
    /\ s.issued
    /\ owner \notin s.memory
    /\ (Intake(owner)
        \/ (Mutation = "LateIntake" /\ owner = Giver /\ s.phase = "carried"
            /\ s.recovering # Giver))
    /\ s' = [s EXCEPT !.memory = @ \cup {owner}]

AnswerTicket ==
    /\ s.issued
    /\ ~s.answered
    /\ (Owners \subseteq s.memory
        \/ (Mutation = "EarlyTicket" /\ Owners \cap s.memory # {}))
    /\ s' = [s EXCEPT !.answered = TRUE]

CloseIntake ==
    /\ s.prepared
    /\ s.phase = "open"
    /\ s' = [s EXCEPT !.phase = "closed"]

TakeCarry ==
    /\ s.phase = "closed"
    /\ s.recovering # Giver
    /\ s' = [s EXCEPT !.phase = "carried", !.carry = Giver \in s.memory,
                      !.carryDisk = Giver \in s.disk]

Place ==
    /\ s.phase = "carried"
    /\ s.recovering # Giver
    /\ s' = [s EXCEPT !.phase = "moved",
               !.memory = (@ \ {Giver}) \cup (IF s.carry THEN {Receiver} ELSE {}),
               !.disk = (@ \ {Giver}) \cup (IF s.carryDisk THEN {Receiver} ELSE {})]

Restart(owner) ==
    /\ owner \in Owners
    /\ ~s.restarted
    /\ s' = [s EXCEPT !.recovering = owner, !.restarted = TRUE,
                      !.memory = @ \ {owner},
                      !.phase = IF owner = Giver /\ @ = "carried" THEN "closed" ELSE @]

Recover ==
    /\ s.recovering # NoRestart
    /\ s' = [s EXCEPT !.recovering = NoRestart,
               !.memory = IF s.recovering \in s.disk \/ s.memory \cap Owners # {}
                          THEN @ \cup {s.recovering} ELSE @]

Judge(owner, overlaps) ==
    /\ s.answered
    /\ s.verdict = "none"
    /\ owner \in Owners
    /\ (owner # s.recovering \/ Mutation = "SkipRecovery")
    /\ LET defer == overlaps /\ owner \in s.memory
       IN s' = [s EXCEPT !.verdict = IF defer THEN "defer" ELSE "allow",
                         !.overtaken = overlaps /\ ~defer]

Persist(owner) ==
    /\ s.verdict = "defer"
    /\ Intake(owner)
    /\ owner \in s.memory \ s.disk
    /\ s' = [s EXCEPT !.disk = @ \cup {owner}]

AnswerRival ==
    /\ s.verdict # "none"
    /\ ~s.rivalAnswered
    /\ (s.verdict = "allow" \/ Owners \subseteq s.disk
        \/ (Mutation = "PartialDurability" /\ s.disk # {}))
    /\ s' = [s EXCEPT !.rivalAnswered = TRUE]

ConversionPreservesOrder ==
    /\ (s.prepared => DOMAIN s.converted \cup s.lapsed = OldTurns)
    /\ DOMAIN s.converted \cap s.lapsed = {}
    /\ \A earlier, later \in DOMAIN s.converted :
           earlier < later => s.converted[earlier] < s.converted[later]

AnsweredTurnAvailable ==
    s.answered => (Owners \ {s.recovering}) \subseteq s.memory

LocalMatchesCentral == ~s.overtaken

ConflictDurableEverywhere ==
    s.rivalAnswered /\ s.verdict = "defer" => Owners \subseteq s.disk

Next ==
    \/ Prepare \/ Issue \/ AnswerTicket \/ CloseIntake \/ TakeCarry \/ Place \/ Recover \/ AnswerRival
    \/ \E owner \in {Giver, Kept, Receiver} : Reserve(owner) \/ Restart(owner) \/ Persist(owner)
    \/ \E owner \in Owners, overlaps \in BOOLEAN : Judge(owner, overlaps)

Spec == Init /\ [][Next]_s

=====================================================================================
