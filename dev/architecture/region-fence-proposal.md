# Opening the region fence without the restore

This is a proposal. None of it works today. Point 6 was built, and lost its source with the cutover to the scoped log.
No shipped build runs any part of regional recovery, and the gate (`RecoveryActivation`) stays closed until the owner answers.
It comes from reading the source and AWS's documentation. Nothing was run on AWS.

**The danger.** A region is declared lost, the installation is started elsewhere, and the first region still runs or comes back.
Then two living copies take writes and answer reads, and nobody can merge them again.
Without a restore an installation is only unavailable. So the fence is worth more than the restore, and it needs no images.

**Recommendation: yes, with a gate of its own, after the changes below.**
Today's gate also opens shipping and import. Behind it every cloud node would refuse to start, because every deployment names a witness table and no production code enrolls a Cell in it.

## What it needs

1. **A stop that names no certified cut.** Today's fence needs the newest cut and a live reader grant, and a Cell that ships nothing has no cut.
2. **Two steps in the witness record.** `Stopped` can be lifted. `Retired` is for good, and only it permits a second copy. Each step is one compare-and-set, so a lift and a start elsewhere cannot both win.
3. **Enrollment for each Cell, by choice, as an act of Control.** It never follows from settings: Bijection's Terraform names a recovery and a witness region for every hosted Cell. The record names the holder, by region and register bucket, and a node with other names does not serve. A Cell that is not enrolled never asks the table.
4. **A smaller partner setting.** The stop comes from a Control in the recovery region. It needs the source Cell's name, its witness table and the right to put that one record.
5. **A refusal that names the witness.** Reads have a code of their own (`rtdb/region-unwitnessed`). A refused write and a node that does not start need the same.
6. **`ConfirmScopes` asks the region too.** This was built, and no reader of a scope asks the region today. Bijection renews its permission to send output by this call, so in a stopped region it could otherwise go on sending rows that it already holds, without an end. Each scope is refused as a read is: `rtdb/region-replaced` or `rtdb/region-unwitnessed` decides the refusal. A Cell that is not enrolled is asked nothing.

**A Cell that is not enrolled cannot be stopped this way.** The stop finds no record, creates none, and refuses with a code of its own: "This Cell is not enrolled in the region fence. Nothing was changed, and its nodes may still be running." So nobody gets `Retired` for it, and Control may not start a second copy on this evidence.
Control writes the witness record last, once the registers of the Cell say that it is enrolled. A node that reads this and has no witness configured does not start.

Of the defects at `RecoveryActivation` none concerns this fence. The records can still change freely, since no shipped build writes them.
A stop counts only once every node of the Cell runs a build that asks the witness, which the store admission can enforce.

## When the second copy may start

RTDB can only stop a copy that asks this witness. The same Cell set up elsewhere with the same table finds another holder and does not serve.
An installation started in another Cell is a set of unrelated databases to RTDB. So Bijection's Control obtains `Retired`, records it, waits outside any transaction, and then starts. It says that this order fits.

**Wait 90 seconds.** A node cut off from the witness answers for up to 30 seconds, and an answer on its way has 30 more. RTDB's own margin for erases allows for a host clock that runs at two thirds of its speed, and by it these 60 seconds become 90.
Bijection's output window of 10 seconds starts with a request to RTDB. It ends within the wait only once `ConfirmScopes` asks the region again (point 6).

**The fence does not call back what has left.** An e-mail, a webhook or a payment that was released before the end of the wait can arrive at any later time. No wait covers it. Only the receiver can recognise it, by an idempotency key that both copies send.

## What it costs a healthy region

- **Writes** would read the witness twice for each append, across regions. AWS publishes no latency for it. A failed read refuses the write.
- **Recommended instead:** one observation a second admits writes for a short term, whose end the keepers enforce, as `StoreAdmission` is built to do with 20 seconds. No writer asks either of them today. Then no commit waits for another region.
- **Reads** do not wait. They stop when the witness has been silent for 30 seconds.

**Can a node start while the witness is silent?** Not safely in this form.

- The Cell's keepers cannot vouch for it. They stand in the same region, so a region that is cut off has all of them, and none has heard of the stop.
- A running node could pass its observation on, but that ends 30 seconds after it began, and then the running node stops as well.

**For a deploy this means:** while the witness is silent, a new node does not become ready. A deploy or restart of a healthy enrolled Cell fails, and after 30 seconds its running nodes serve nothing either.

**A longer lease is the only way out, and it has a price.** Whoever reaches the witness writes "may serve until T" into the Cell's registers, and every node, also a new one, serves until the keepers' time reaches T. A lease of 15 minutes carries deploys, reads and writes through a silence of up to 15 minutes. After `Retired` the second copy then waits those 15 minutes as well, and the 45 seconds for answers on their way.

## What the table holds, and where

One record for each enrolled Cell: the Cell's name, the region and register bucket of its holder, its writer generation, the state with its time, and for a stop the operation ID, the name of the replacing Cell and its region. A chain of hashes orders the changes.
It holds no row, no key, and no name of a customer, tenant or database, unless the operator puts one into a Cell or bucket name.
Shipping would add database and family IDs, versions, commit times, object names, digests and signatures, also without contents.

AWS lets one choose three of 15 regions, six of them in Europe. London (`eu-west-2`) is one of those and is not in the EU.
The third region can be a DynamoDB witness: it stores the log encrypted, has no key for it, and nobody can read it there.

## Lifting a wrong fence

While `Stopped`, the operator lifts it through the same Control, and the nodes are restarted under the next generation. Nothing is lost, but the Cell took no write meanwhile, erases included.
Once `Retired`, never. Today's fence knows only this state.

## A restore ordered in a Cell that ships nothing

It has to refuse before any stop, with a code of its own: "This Cell ships no recovery images, so nothing of it can be restored elsewhere. Nothing was changed."
Bijection's `declare-cell-region-loss` revokes the lost Cell's standing first. Bijection has confirmed this and is turning the order round.

## The smallest qualification on AWS

One witness table over three regions and one small test Cell, without images, import or reader role.

1. Put against one version from both regions at once, many times: exactly one wins.
2. Pause the replication of the serving region with AWS Fault Injection Service. Its strongly consistent reads fail and never return an old record, and the recovery region can still stop the Cell.
3. Stop the Cell under load, once connected, once cut off, and once with a node frozen for longer than the wait. No acknowledgement and no answer comes after the wait.
4. Restart a node while the witness is silent. It answers nothing and names the witness.
5. Lift the stop, restart and write. Retire it, and a lift is refused.
6. Measure the witness read for a day: median, 99th percentile, failures.

## What the owner decides

1. Whether the fence gets its own gate, and opens after this qualification.
2. Which Cells enroll. Recommended, also by Bijection: each by choice, since an enrolled Cell depends on the table.
3. How long a Cell may serve without the witness. Recommended to start with: 30 seconds for reads and 20 for writes, and a wait of 90. A lease of minutes makes deploys safe from an outage of the witness and lengthens the wait by as much.
