---------------------------- MODULE HostLifecycle ----------------------------
\* Multi-component host process lifecycle for rust/crates/host:
\* reactor binding/join (reactors.rs), component startup (process.rs, control.rs,
\* follower.rs, worker.rs, runtime.rs, and node_assembly.rs of rtdb-engine), health listener
\* readiness and graceful connection drain (health.rs), and bounded second-key-bucket
\* probing (second_key_bucket.rs). Also the hosts that rust/crates/testkit (lib.rs) starts, places and drains.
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

\* rust/crates/testkit (lib.rs) runs hosts inside one scenario. start_control and start_node spawn a driver
\* for each, the control process 0 first. Process::drain asks a driver to stop and joins it for a bounded time.
\* Dropping a Process kills and aborts a driver that has not ended.
StartHarness(cell, process, starts) ==
  IF cell.failed \/ ~starts THEN [cell EXCEPT !.failed = TRUE]
  ELSE [cell EXCEPT !.live = @ \cup {process}]

DrainProcess(cell, process, inTime) ==
  IF cell.failed \/ ~inTime THEN [cell EXCEPT !.failed = TRUE]
  ELSE [cell EXCEPT !.live = @ \ {process}, !.joined = @ \cup {process}]

DropHarness(cell) == [cell EXCEPT !.live = {}, !.killed = cell.live]

\* drain_all joins both nodes before the control process that places on them. A start or drain that fails
\* skips what would follow, and no driver outlives the scenario.
HarnessLeavesNoDriver ==
  \A starting, prompt \in SUBSET (0..2) :
    LET empty == [live |-> {}, joined |-> {}, killed |-> {}, failed |-> FALSE]
        control == StartHarness(empty, 0, 0 \in starting)
        node == StartHarness(control, 1, 1 \in starting)
        started == StartHarness(node, 2, 2 \in starting)
        first == DrainProcess(started, 1, 1 \in prompt)
        second == DrainProcess(first, 2, 2 \in prompt)
        drained == DrainProcess(second, 0, 0 \in prompt)
        ended == DropHarness(drained)
    IN /\ (started.live # {} => 0 \in started.live)
       /\ ended.live = {} /\ ended.joined \cap ended.killed = {}
       /\ ended.joined \cup ended.killed = started.live
       /\ (0 \in ended.joined => ended.joined = 0..2)
       /\ (ended.failed <=> (starting # 0..2 \/ prompt # 0..2))

\* Process::serving waits for the host's status and placeable then for room in the pool, each within its own limit.
\* Tokio's timeout polls the wait before its timer. Both tell a state that stands and not an edge, so one
\* that came before the wait is seen at once.
WaitState(begin, standsAt, limit) ==
  IF standsAt <= begin + limit
  THEN [seen |-> TRUE, at |-> IF standsAt > begin THEN standsAt ELSE begin]
  ELSE [seen |-> FALSE, at |-> begin + limit]

NodePlaceable ==
  \A serves, roomy \in 0..5 :
    LET serving == WaitState(0, serves, 2)
        room == WaitState(serving.at, roomy, 2)
        placed == serving.seen /\ room.seen
    IN /\ (serving.seen <=> serves <= 2)
       /\ placed => (room.at >= serves /\ room.at >= roomy /\ room.at <= serves + 2)
       /\ (serving.seen /\ roomy <= serves) => (placed /\ room.at = serves)
       /\ room.at <= 4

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
