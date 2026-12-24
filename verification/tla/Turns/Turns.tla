------------------------------- MODULE Turns -------------------------------
\* The writer of one database: Writer::run in rust/crates/writer/src/pipeline/writer.rs.
\* TurnsTransitions is written by the step that ships (writer/turns.rs).
EXTENDS Naturals, TurnsTransitions

CONSTANT Defect
\* ready: the sources that are ready. cut: the flush cut in flight, and left: how many steps it takes after this one.
\* held: a control waits for the next turn. asked: the one control was sent. heard: the source of the upkeep that runs.
VARIABLES core, ready, cut, left, pressure, held, asked, heard

vars == <<core, ready, cut, left, pressure, held, asked, heard>>
Drive == INSTANCE ExclusiveDrive

\* The sources that a clock makes ready.
Timed == {"revocations", "idle_cut", "relief", "seed_turn", "recovery", "reclaim"}

Init ==
  /\ Drive!Init /\ ready = {} /\ cut = "idle" /\ left = 0 /\ pressure = FALSE
  /\ held = FALSE /\ asked = FALSE /\ heard = "none"

\* Submissions never need to cease.
Submit == "input" \notin ready /\ ready' = ready \cup {"input"} /\ UNCHANGED <<core, cut, left, pressure, held, asked, heard>>
Ask ==
  /\ ~asked /\ asked' = TRUE /\ ready' = ready \cup {"controls"}
  /\ UNCHANGED <<core, cut, left, pressure, held, heard>>
\* A step of the cut that has ended blocks intake (CutTask::blocks_intake).
\* While the writer keeps the end of a step, no step runs: the next one begins in Writer::cut_ended.
EndStep ==
  /\ cut # "idle" /\ heard # "cut" /\ "cut" \notin ready /\ ready' = ready \cup {"cut"} /\ cut' = "blocking"
  /\ UNCHANGED <<core, left, pressure, held, asked, heard>>
\* Time passes only while the writer has nothing to hear, because every wait is much longer than a turn.
Wake ==
  /\ \A source \in ready : ~Drive!Listens(source)
  /\ \E source \in Timed : Drive!Listens(source) /\ ready' = ready \cup {source}
  /\ UNCHANGED <<core, cut, left, pressure, held, asked, heard>>

Seen == IF Defect = "never-blocks" /\ cut = "blocking" THEN "beside" ELSE cut
Plan ==
  /\ IF held
       THEN Drive!Answer("plan", [kind |-> "queued"])
       ELSE \E seed \in BOOLEAN :
              Drive!Answer("plan", [kind |-> "planned", gates |-> [cut |-> Seen, pressure |-> pressure, seed_due |-> seed]])
  /\ held' = FALSE /\ UNCHANGED <<ready, cut, left, pressure, asked, heard>>

Hears(source, kind) == source \in ready /\ Drive!Hear(source, [kind |-> kind], ready) /\ ready' = ready \ {source}
Hear ==
  /\ \/ Hears("revocations", "submission") /\ UNCHANGED <<held, heard>>
     \/ Hears("input", "submission") /\ UNCHANGED <<held, heard>>
     \/ Hears("controls", "control") /\ held' = TRUE /\ UNCHANGED heard
     \/ \E source \in (Timed \ {"revocations"}) \cup {"cut"} :
          Hears(source, "upkeep") /\ heard' = source /\ UNCHANGED held
  /\ UNCHANGED <<cut, left, pressure, asked>>

\* A turn may begin a cut where none is in flight.
MayBegin ==
  \/ UNCHANGED <<cut, left>>
  \/ cut = "idle" /\ cut' = "beside" /\ left' = 1

Dispatch ==
  /\ \/ Drive!Answer("dispatch", [kind |-> "done"])
     \/ Drive!Answer("dispatch", [kind |-> "writer_ended"])
  /\ MayBegin /\ pressure' \in BOOLEAN /\ UNCHANGED <<ready, held, asked, heard>>

Keep ==
  /\ Drive!Answer("keep", [kind |-> "done"])
  /\ IF heard # "cut" THEN MayBegin
     ELSE IF left = 0 THEN cut' = "idle" /\ UNCHANGED left
     ELSE cut' = "beside" /\ left' = left - 1
  /\ heard' = "none" /\ pressure' \in BOOLEAN /\ UNCHANGED <<ready, held, asked>>

Turn == Plan \/ Hear \/ Dispatch \/ Keep
Next == Submit \/ Ask \/ EndStep \/ Wake \/ Turn

\* Every turn ends at some time, and every step of a cut.
Spec == Init /\ [][Next]_vars /\ WF_vars(Turn) /\ WF_vars(EndStep)

SubmissionIsTaken == "input" \in ready ~> ("input" \notin ready \/ Drive!Ended)
\* Also while submissions never cease: the end of a step stops them for one turn.
CutIsFinished == "cut" \in ready ~> ("cut" \notin ready \/ Drive!Ended)
\* A writer that takes no submission waits for its cut.
NeverDeaf == Drive!Is.phase = "listening" => Drive!Listens("input") \/ Drive!Listens("cut")
=============================================================================
