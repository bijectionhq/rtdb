----------------------------- MODULE Supervision -----------------------------
\* The supervisor of one process: HostDriver::run in rust/crates/host/src/driver.rs.
\* SupervisionTransitions is written by the step that ships (driver/supervision.rs).
EXTENDS Naturals, SupervisionTransitions

CONSTANT Defect
\* ready: the sources that are ready. Components end all the time.
\* asked: what the process's handle asked for first. drained: the drain ended.
VARIABLES core, ready, asked, drained

vars == <<core, ready, asked, drained>>
Drive == INSTANCE ExclusiveDrive

Init == Drive!Init /\ ready = {} /\ asked = "nothing" /\ drained = FALSE

Bound == "ready" \notin ready /\ ready' = ready \cup {"ready"} /\ UNCHANGED <<core, asked, drained>>
Ask(what) ==
  /\ asked = "nothing" /\ asked' = what /\ ready' = ready \cup {"commands"}
  /\ UNCHANGED <<core, drained>>
AskExit == "exit" \notin ready /\ ready' = ready \cup {"exit"} /\ UNCHANGED <<core, asked, drained>>

Hears(source, message) ==
  /\ source \in ready \cup {"components"}
  /\ Drive!Hear(source, message, ready \cup {"components"})
  /\ UNCHANGED <<ready, asked, drained>>

Component ==
  \/ Hears("components", [kind |-> "component_ended"])
  \/ Hears("components", [kind |-> "stop", cause |-> "failed"])

Hear ==
  \/ Hears("ready", [kind |-> "ready"])
  \/ Hears("ready", [kind |-> "stop", cause |-> "failed"])
  \/ /\ asked = "shutdown" \/ (asked = "kill" /\ Defect = "kill-drains")
     /\ Defect # "deaf" /\ Hears("commands", [kind |-> "shutdown"])
  \/ asked = "kill" /\ Hears("commands", [kind |-> "stop", cause |-> "killed"])
  \/ Hears("exit", [kind |-> "stop", cause |-> "requested"])

Answer ==
  \/ /\ Drive!Answer("drain", [kind |-> "drain_ended"])
     /\ drained' = TRUE /\ UNCHANGED <<ready, asked>>
  \/ Drive!Answer("stop", [kind |-> "all_stopped"]) /\ UNCHANGED <<ready, asked, drained>>

Turn == Hear \/ Answer
Next == Bound \/ Ask("shutdown") \/ Ask("kill") \/ AskExit \/ Component \/ Turn

\* The drain has a bound, and every component stops at some time. Nothing says that a component ever ends by itself.
Spec == Init /\ [][Next]_vars /\ WF_vars(Turn)

KillNeverDrains == asked = "kill" => Drive!Is.phase # "draining"
DrainedMeansDrained == Drive!Is.cause = "drained" <=> (drained /\ Drive!Is.phase \in {"stopping", "stopped"})
\* A command or an exit request goes before the end of any component.
AskedStops == (ready \cap {"commands", "exit"} # {}) ~> Drive!Ended
\* A process stops for the cause that it heard first.
OneCause == [][Drive!Is.cause # "none" => (Drive!Is.cause)' = Drive!Is.cause]_vars
=============================================================================
