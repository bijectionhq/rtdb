# TLA+ checks of actor cores

A model here describes what surrounds an actor: what arrives, when, and what fails.
It does not describe the actor.
Its transitions are written by the running code (`rtdb_effects::actor::tla`) at each check and are never committed, so no second description of a step can fall behind the first.

[ActorDrive.tla](ActorDrive.tla) is the loop of `rtdb_effects::actor::drive` over such transitions, for every actor whose effects run side by side.
[ExclusiveDrive.tla](ExclusiveDrive.tla) is the loop of `drive_exclusive`, for every actor that does one act at a time.
Its states say which sources they listen to and in which order, so a model that names the ready sources gets the driver's own choice.

| Actor | Scope |
| --- | --- |
| [Passes](Passes/Passes.tla) | `run_passes`, which carries `DueRunner::run_local`, the agent's writer tick and its membership refresh. At most one pass runs, what is reported during a pass is taken up by one more, and nothing starts after a stop. |
| [Director](Director/Director.tla) | `DueRunner::direct`. Two shards whose rank changes at any time. One directory read, one wait for a slot and one worker for each shard run at a time, a shard that stays owned is served again and again, and a stop drains. |
| [Tenure](Tenure/Tenure.tla) | `DueRunner::run_bucket`. Notices never cease and a listing never needs to end. An owed page is read, dues fire, a stop ends the tenure, and pressure ends it after a sweep that only fires. |
| [Following](Following/Following.tla) | `FeedSubscription::run`. A page that tells the subscriber something reaches it before anything else, three refusals in a row end the subscription, and a cancellation ends it. |
| [Supervision](Supervision/Supervision.tla) | `HostDriver::run`. A shutdown, a kill and an exit request each stop the process while components end all the time, only a shutdown drains, and the first cause stands. |
| [Stepping](Stepping/Stepping.tla) | `MetricsExporter::run_steps`. Steps, publications and a close come at any time, and a destination may never answer. A close ends, and leaves the partial step out only when its time has passed. |
| [Turns](Turns/Turns.tla) | `Writer::run`. Submissions never cease and a cut takes several steps. Every submission is taken, and the end of each step of the cut is heard. |
| [Handover](Handover/Handover.tla) | `Writer::run` and `burst` with the log and the next writer. Two writes, a planned handover, and a next writer that can take the log at any time. A write told as committed is kept, one told as not applied is absent, none is applied twice, and a handover is heard while submissions never cease. |
| [Rounds](Rounds/Rounds.tla) | `membership::run_cell`. Discovery and following fall due at any time. One round runs at a time and neither kind starves. |

`python3 verification/tla/check.py [actor ...]` exports the transitions and runs the baseline and the controls of `cases.json`.
Each control names the violation that it must cause.
The text is that of TLC 2026.12.03, which names the property. An older TLC says only that temporal properties were violated.
A check covers the finite instance that the exporting test names, and nothing larger.

## A model of several cores

[Handover](Handover/Handover.tla) joins the writer's turns, the decisions of a burst and the steps of its recovery, each exported from its own source, with a log that is Logkeeper's contract.
It checks what no part promises alone: `Turns` says what the writer hears next, and only the burst and the queue around it decide whether a handover is ever next.
A burst takes its events there in any order, so its promises do not rest on the order of the `select!` in `burst`.
That a handover is heard rests on two things instead: `Turns::rank` puts a control before a submission, and `Intake` bounds what one burst takes in.
The controls `queue-first` and `endless-burst` each drop one of them.

## Models of protocols

These two describe a protocol between processes and stores, which no single core carries out.
Their steps are written by hand, so they export nothing (`"export": []`) and a change of the code does not reach them by itself.
Each step names the file whose decision it restates, and whoever changes that decision changes the step.
TLC has not run on either yet, so their baselines and controls are claims until `check.py` reports them as expected.

| Protocol | Scope |
| --- | --- |
| [WriterReclaimCompaction](WriterReclaimCompaction/WriterReclaimCompaction.tla) | One writer seat with a takeover, flushes and merges side by side, checkpoints, log trims, readers, and a collector that raises the floor and grants removals. No file that a readable cut or the restart root names is granted, a cut never changes once the log passed it, each row is in one file of a cut, no boundary moves back, and what nothing needs is granted unless the collecting session crashes. |
| [PoolMemberWriteFence](PoolMemberWriteFence/PoolMemberWriteFence.tla) | X-23 with the writer's epoch. Two processes that start under any certificate, stop and run again as something else, programs outside RTDB under a reader's certificate, and requests that arrive late or never. Only a member takes the log or writes to it, our own port refuses before a keeper has to, and an earlier writer adds nothing behind a later one. |

A merge keeps every row in `WriterReclaimCompaction`, so dropping versions behind the horizon and erasure stay with Lean and Verus.
Each control drops one guard: the log's fence, the comparison of the ledger's version, the check of a merge's inputs, the root or the readers in what is still needed, the reading of the certificate, the port, the keepers' access check, or their epoch check.

## Adding an actor

1. Choose the driver by what the effects share.
   Effects that run side by side need an `ActorCore` and `drive`, with a stream of what arrives and a function from an effect to its future.
   Acts that need the same thing exclusively, that go by priority or that something interrupts need an `ExclusiveCore` and `drive_exclusive`, with a `Desk` that does the acts and the `Sources` that may interrupt them.
2. State the invariant as `Law::holds` (between the state and the running effects) or `ExclusiveLaw::holds`, and mount the core beside `actor/contract.rs` or `actor/exclusive.rs` in a Verus area. `every_run_keeps_the_invariant` or `every_turn_keeps_the_invariant` then holds for the actor.
3. If something must happen at some time, export the transitions from a unit test and add a directory here.
