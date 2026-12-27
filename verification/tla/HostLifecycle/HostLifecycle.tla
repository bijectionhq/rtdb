---------------------------- MODULE HostLifecycle ----------------------------
\* Multi-component host process lifecycle for rust/crates/host:
\* reactor binding/join (reactors.rs), component startup (process.rs, control.rs,
\* follower.rs, worker.rs, runtime.rs, and node_assembly.rs of rtdb-engine), health listener
\* readiness and graceful connection drain (health.rs), and bounded second-key-bucket
\* probing (second_key_bucket.rs).
EXTENDS Naturals, FiniteSets

CONSTANTS Components, MaxConnections, MaxProbes

VARIABLES
  phase,          \* Host lifecycle phase.
  reactorsBound,  \* Whether reactor listeners/shards are bound.
  running,        \* Active host components.
  healthServing,  \* Whether the health readiness listener admits probes.
  activeConns,    \* In-flight HTTP/gRPC connections being drained.
  probesInFlight, \* In-flight second-key-bucket liveness probes.
  shutdownAsked   \* Whether shutdown/cancellation has been requested.

vars == <<phase, reactorsBound, running, healthServing, activeConns, probesInFlight, shutdownAsked>>

Phases == {"starting", "binding", "ready", "draining", "stopping", "stopped"}

TypeOK ==
  /\ phase \in Phases
  /\ reactorsBound \in BOOLEAN
  /\ running \subseteq Components
  /\ healthServing \in BOOLEAN
  /\ activeConns \in 0..MaxConnections
  /\ probesInFlight \in 0..MaxProbes
  /\ shutdownAsked \in BOOLEAN

Init ==
  /\ phase = "starting"
  /\ reactorsBound = FALSE
  /\ running = {}
  /\ healthServing = FALSE
  /\ activeConns = 0
  /\ probesInFlight = 0
  /\ shutdownAsked = FALSE

BindReactors ==
  /\ phase = "starting"
  /\ ~reactorsBound
  /\ reactorsBound' = TRUE
  /\ phase' = "binding"
  /\ UNCHANGED <<running, healthServing, activeConns, probesInFlight, shutdownAsked>>

StartComponent(c) ==
  /\ phase = "binding"
  /\ reactorsBound
  /\ c \in Components \ running
  /\ running' = running \cup {c}
  /\ healthServing' = (healthServing \/ c = "health")
  /\ UNCHANGED <<phase, reactorsBound, activeConns, probesInFlight, shutdownAsked>>

MarkReady ==
  /\ phase = "binding"
  /\ running = Components
  /\ phase' = "ready"
  /\ UNCHANGED <<reactorsBound, running, healthServing, activeConns, probesInFlight, shutdownAsked>>

AcceptConn ==
  /\ phase = "ready"
  /\ healthServing
  /\ ~shutdownAsked
  /\ activeConns < MaxConnections
  /\ activeConns' = activeConns + 1
  /\ UNCHANGED <<phase, reactorsBound, running, healthServing, probesInFlight, shutdownAsked>>

FinishConn ==
  /\ activeConns > 0
  /\ activeConns' = activeConns - 1
  /\ UNCHANGED <<phase, reactorsBound, running, healthServing, probesInFlight, shutdownAsked>>

StartProbe ==
  /\ phase = "ready"
  /\ ~shutdownAsked
  /\ probesInFlight < MaxProbes
  /\ probesInFlight' = probesInFlight + 1
  /\ UNCHANGED <<phase, reactorsBound, running, healthServing, activeConns, shutdownAsked>>

FinishProbe ==
  /\ probesInFlight > 0
  /\ probesInFlight' = probesInFlight - 1
  /\ UNCHANGED <<phase, reactorsBound, running, healthServing, activeConns, shutdownAsked>>

RequestShutdown ==
  /\ ~shutdownAsked
  /\ phase \in {"starting", "binding", "ready"}
  /\ shutdownAsked' = TRUE
  /\ phase' = IF phase = "ready" THEN "draining" ELSE "stopping"
  /\ healthServing' = FALSE
  /\ UNCHANGED <<reactorsBound, running, activeConns, probesInFlight>>

FinishDrain ==
  /\ phase = "draining"
  /\ activeConns = 0
  /\ probesInFlight = 0
  /\ phase' = "stopping"
  /\ UNCHANGED <<reactorsBound, running, healthServing, activeConns, probesInFlight, shutdownAsked>>

StopComponent(c) ==
  /\ phase = "stopping"
  /\ c \in running
  /\ running' = running \ {c}
  /\ UNCHANGED <<phase, reactorsBound, healthServing, activeConns, probesInFlight, shutdownAsked>>

JoinComplete ==
  /\ phase = "stopping"
  /\ running = {}
  /\ activeConns = 0
  /\ probesInFlight = 0
  /\ phase' = "stopped"
  /\ UNCHANGED <<reactorsBound, running, healthServing, activeConns, probesInFlight, shutdownAsked>>

Progress ==
  \/ FinishConn
  \/ FinishProbe
  \/ FinishDrain
  \/ (\E c \in Components : StopComponent(c))
  \/ JoinComplete

Next ==
  \/ BindReactors
  \/ (\E c \in Components : StartComponent(c))
  \/ MarkReady
  \/ AcceptConn
  \/ StartProbe
  \/ RequestShutdown
  \/ Progress

Spec == Init /\ [][Next]_vars /\ WF_vars(Progress)

\* Safety invariants.
ReadyRequiresBoundReactors ==
  phase = "ready" => (reactorsBound /\ running = Components)

HealthOnlyServesWhenBound ==
  healthServing => (reactorsBound /\ "health" \in running /\ ~shutdownAsked)

NoAdmissionsWhileDraining ==
  phase \in {"draining", "stopping", "stopped"} => ~healthServing

NoActiveWorkAfterStopped ==
  phase = "stopped" => (running = {} /\ activeConns = 0 /\ probesInFlight = 0)

BoundsHold ==
  activeConns <= MaxConnections /\ probesInFlight <= MaxProbes

\* Liveness: every requested shutdown drains in-flight work and joins all components.
ShutdownReachesStopped == shutdownAsked ~> (phase = "stopped")
=============================================================================
