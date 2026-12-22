----------------------------- MODULE ActorDrive -----------------------------
\* The loop of rtdb_effects::actor::drive over the exported transitions of a core.
\* An actor's own module says what arrives, when, and what the running effects answer.
EXTENDS Naturals, FiniteSets

CONSTANTS Start, Transitions
VARIABLES core, running

Effects == UNION {{t.started[i] : i \in DOMAIN t.started} : t \in Transitions}

Occurrences(effect, started) == Cardinality({i \in DOMAIN started : started[i] = effect})

Init == core = Start /\ running = [effect \in Effects |-> 0]

\* One turn: the core takes message, the answered effects end, and the started ones run.
Turn(message, answered) ==
  \E t \in Transitions :
    /\ t.from = core
    /\ t.message = message
    /\ core' = t.to
    /\ running' = [effect \in Effects |->
         running[effect] + Occurrences(effect, t.started) - IF effect \in answered THEN 1 ELSE 0]

Arrive(message) == Turn(message, {})

Answer(effect, message) == running[effect] > 0 /\ Turn(message, {effect})
=============================================================================
