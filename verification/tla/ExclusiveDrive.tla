--------------------------- MODULE ExclusiveDrive ---------------------------
\* The loop of rtdb_effects::actor::drive_exclusive over the exported states of a core.
\* An actor's own module says which sources are ready, and what an act can answer.
EXTENDS Naturals

CONSTANTS Start, States
\* The number of the state.
VARIABLE core

Here == States[core]
Is == Here.is
Ended == Here.ended
Acts == Here.acts

Init == core = Start

Turn(source, message) ==
  \E t \in Here.steps : t.source = source /\ t.message = message /\ core' = t.to

Listens(source) == \E h \in Here.hears : h.source = source

\* The driver hears source while the sources in ready are ready: no one of them has a place before it.
First(source, ready) ==
  \E h \in Here.hears :
    /\ h.source = source
    /\ \A other \in Here.hears : other.source \in ready => h.rank <= other.rank

Hear(source, message, ready) == First(source, ready) /\ Turn(source, message)

Answer(act, message) == act \in Acts /\ Turn("act", message)
=============================================================================
