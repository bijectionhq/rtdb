# Opening the region fence without the restore

This is a proposal, and nothing in it is built.
No shipped build runs any part of regional recovery, and the gate (`RecoveryActivation`) stays closed until the owner answers.
It comes from reading the source, and nothing was run on AWS.

**The danger.** A region is declared lost, the installation is started elsewhere, and the first region still runs or comes back.
Then two living copies take writes and answer reads, and nobody can merge them again.
Without a restore an installation is only unavailable. So the fence is worth more than the restore, and it needs no images.

**Recommendation: yes, with a gate of its own, after the changes below.**
Today's gate also opens shipping and import, and behind it every node would refuse to start: no production code enrolls a Cell in the witness (only tests call `enroll_cell`).

## What it needs

1. **A stop that names no certified cut.** Today's fence needs the newest cut and a live reader grant, and a Cell that ships nothing has no cut.
2. **Two steps in the witness record.** `Stopped` can be lifted. `Retired` is for good, and only it permits a second copy. Each step is one compare-and-set, so a lift and a start elsewhere cannot both win.
3. **An enrollment by Control that names the holder:** region and register bucket. A node with other names does not serve.
4. **A smaller partner setting.** The stop comes from a Control in the recovery region. It needs the source Cell's name, its witness table and the right to put that one record, not the settings of shipping and import.
5. **Enrollment for each Cell, by choice.** A Cell without a second region does not enroll, asks no witness and does not depend on the table.
6. **A refusal that names the witness.** Reads already have a code of their own (`rtdb/region-unwitnessed`). A refused write and a node that does not start need the same.

**A Cell that is not enrolled cannot be stopped this way.** The stop finds no record, creates none, and refuses with a code of its own: "This Cell is not enrolled in the region fence. Nothing was changed, and its nodes may still be running." So nobody gets `Retired` for it, and Control may not start a second copy on this evidence.
Control writes the witness record last, once the registers of the Cell say that it is enrolled. A node that reads this and has no witness configured does not start.

No shipped build writes or reads these records, so their form can still change freely.
A stop counts only once every node of the Cell runs a build that asks the witness, which the store admission can enforce.

**Of the five defects at `RecoveryActivation` none concerns this fence.** In today's form three do: the grant, the cut that one database refuses, and the clock that runs fast. The other two concern the import.

## Can the witness also stop a second copy from being started?

Only a copy that asks this witness.

- **The same Cell set up again elsewhere** finds another holder and does not serve, if it is configured with the same table.
- **The installation started in another Cell** is a set of unrelated new databases to RTDB. Bijection's Control has to obtain `Retired` first. It says that it can require this answer and the wait as evidence.
- **It may start 60 seconds after that answer**, plus an allowance for clock drift: a node cut off from the witness answers reads for up to 30 seconds, and an answer on its way has 30 more.

## What it costs a healthy region

- **Writes** read the witness twice for each append, across regions. AWS publishes no latency for it. A failed read refuses the write, and the read has no time limit of its own yet.
- **Recommended instead:** one observation a second admits writes for a short term, whose end the keepers enforce, as `StoreAdmission` does today. Then no commit waits for another region, and a short outage of the witness stops none. A stopped Cell may acknowledge commits until the term ends, which must be within the 60 seconds.
- **Reads** do not wait. They stop when the witness has been silent for 30 seconds. No node starts while it is silent.

## Lifting a wrong fence

While `Stopped`, the operator lifts it through the same Control, and the nodes are restarted under the next generation. Nothing is lost, but the Cell took no write meanwhile, erases included.
Once `Retired`, never. Today's fence knows only this state.

## A restore ordered in a Cell that ships nothing

The first call of a restore reads the certified cut. It has to refuse there, before any stop, with a code of its own: "This Cell ships no recovery images, so nothing of it can be restored elsewhere. Nothing was changed."
With the gate open, today's code would say that no cut exists, which sounds as if waiting helped.
Bijection's `declare-cell-region-loss` revokes the lost Cell's standing before it asks for a certificate. Bijection has confirmed this and is turning the order round.

## The smallest qualification on AWS

One witness table over three regions and one small test Cell. No images, no import, no reader role.

1. Put against one version from both regions at once, many times: exactly one wins.
2. Pause the replication of the serving region with AWS Fault Injection Service. Its strongly consistent reads fail and never return an old record. The recovery region can still stop the Cell, and the serving region reads the stop afterwards.
3. Stop the Cell under load, once connected, once cut off, and once with a node frozen for longer than a minute. No acknowledgement and no answer comes later than 60 seconds after the stop.
4. Lift the stop, restart and write. Retire it, and a lift is refused.
5. Measure the witness read for a day: median, 99th percentile, failures.

## What the owner decides

1. Whether the fence gets its own gate, and opens after this qualification.
2. Whether writes ask the witness each time, or are admitted for a short term as recommended.
3. Which Cells enroll. Recommended, also by Bijection: each by choice. An enrolled Cell depends on the witness table: without it, its writes and then its reads stop.
