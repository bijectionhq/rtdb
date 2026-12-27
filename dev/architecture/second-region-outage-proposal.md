# When the recovery region is out of reach

Status: choice (b) and the start with a silent second bucket are built, on Logkeeper's `ReplicaPolicy::DeferredFollow`. [storage.md](storage.md) describes what holds now.
Two parts differ from the text below. There is no limit of 24 hours: a cell makes new keys for as long as the outage lasts, and `RtdbKeyHomeSecondarySilent` tells the operator. And no `owed/` note is written: what is owed is what the primary lists and the second bucket lacks.
Built are also the metrics and the first saving under [What the images cost](#what-the-images-cost). Choices (c) and (d) are open.
The rest of this record states the case as it stood before that.

## Before

A healthy Cell stops writing soon after its recovery region is out of reach.
The key home confirms a new key only once the bucket in the second region holds it too. Existing keys go on working, so writes stop at the next new key:

| What needs a new key | When |
|---|---|
| The keyring of the log records | After 4,096 records of one database: 41 s at 100 records a second, 68 minutes at one |
| The key of a log segment | At every start or move of a writer, and after 24 hours |
| The keyring of a flush, a merge or an erase | Each time. If flushes fail for long, writes are refused as `rtdb/log-flush-pressure` |
| The key of a family, a key that wraps keys, a bucket generation | A new database that is no fork, a rotation, a recovery bucket |

- A starting writer always begins a new segment and a new record keyring, so it needs the second region twice.
- A lease that runs out brings no new keyring forward: the writer reads its keyring again from the primary. The exception is a seal that stalls for the 30 s of its lease.
- A node that restarts does not start, not even for reads. Safety does not ask for that (see below).
- An erase waits, because a destroyed key counts only once both buckets hold its mark. That is wanted.
- Copies of segments and objects for the recovery region are sent behind the writes and stop none.
- An outage of KMS in the recovery region does the same, because the second bucket is encrypted under the key there.

## A start while the second bucket is silent

A node asks both buckets how they are set up when it opens them, because a bucket that keeps versions would keep destroyed keys readable.
That matters when a key is written there, and when a destruction there counts. It does not matter for a read.

| Check | Can it wait? |
|---|---|
| The primary keeps no versions and has no replication or lock; its KMS key is in order | No. The node works with it at once |
| The two buckets and KMS keys are different and in two regions | No, and it need not: the names and key ARNs in the settings show it |
| The same questions about the second bucket and its KMS key | Yes, until the first write into it and until a destruction in it counts |

So the node starts, and it puts the open question before every write into the second bucket. A bad answer refuses those writes for good, as a bad answer refuses the start today.
A bucket that is silent cannot be written to, so none is ever used unseen.
It needs no recorded answer from an earlier time. Such a record would only prove how the bucket was once set up.
Such a node opens every key it could open before the restart. Without (b) it cannot take over a writer, because that needs a new segment, so databases whose writer stopped take no writes until the region is back.
The change is small: `KeyHome::open` in Logkeeper, `BucketKeyService::open` and `providers/key_home.rs` in RTDB. It is worth doing even if (b) is not.

**RTDB cannot do it alone.** Three questions reach the second bucket at a start, and all three have to wait together:

1. `providers/key_home.rs` `bucket` asks S3 whether the bucket keeps versions. RTDB owns this one.
2. `BucketKeyService::open` asks both media how they are set up. RTDB owns this one too.
3. Logkeeper's `KeyHome::open` takes both buckets and asks both. It has no form that starts with one, and every keyring and lineage key goes through it.

If only the first two waited, the node would stop at the third, and a bucket whose versioning nobody had judged would already be in the hands of the key home. So RTDB keeps all three until `KeyHome::open` can answer "the primary is in order, the second is not judged yet" and puts the question before each write itself.
A partner that opens a lost Cell's keys is not affected. It reads the surviving bucket alone (`ReplicaRecoveryKeys::open`).

## The choices

**(a) As today, and said plainly.**
No code. A Cell needs two regions for writes and for every restart, so it is less available than a Cell with one.

**(b) The primary alone confirms a new key, and the second region follows.**
This is for record keyrings, keyrings of flushes and merges, and segment keys.
Family keys, wrapping keys and bucket generations still need both, because a recovery needs them. So during an outage no new family is founded and nothing is rotated.

- *What a loss of the serving region costs in between.* No more than today, if the image is the way back.
  An image is sealed under keys of its own and needs neither a record keyring nor a segment key, so its certificate has nothing to exclude.
  No image can be certified while the recovery region is away, so the way back ends at the last one, with (a) and with (b).
  The sealed copies in the recovery history bucket are different: one whose key never arrived cannot be opened, so it may count as sent only after its key.
  No shipped build recovers a region from either.
- *Why a late follower cannot bring back a destroyed key.* It carries no key. It names a path, reads what the primary holds now and copies that.
  If the key was destroyed, it copies the mark.
  A put that was on its way for long loses against the mark: the first copy is written only where nothing is stored, each later one only over a lower revision, and a mark has the highest.
  The key home does this today. It rests on the rule that no mark is ever deleted.
- *An erase still waits for both.* Destroying, shortening and closing a keyring do not change.
- *How far behind.* At most 24 hours, measured at the oldest key that the second bucket lacks. After that the Cell confirms no new key, and writes stop as today.
  I chose it because an erase has 30 days. It is a setting of the Cell, and 0 means (a).
- *What Logkeeper would have to change.*
  1. A create that answers "held by the primary, owed to the second". Before it answers, it writes a note `owed/<hour>/<path>` into the primary bucket, so a crash forgets no debt. In normal times there is no note.
  2. A follower that lists the notes, settles each path with `Change::Keep` and then deletes the note. The oldest note is the measure for the limit.
  3. `SegmentKeys::create_segment_key` takes that answer. The key that wraps it stays settled in both.
  4. The start without the second bucket, as described below.
  5. The proofs of the turn in Logkeeper’s `key_turn` proof area get the new answer. "Every success is in both" becomes "every destruction is in both".

**(c) A Cell without a recovery region.**
The small form keeps two buckets and puts the second into the serving region, so the key home stays as it is.
RTDB drops the rule that the two regions differ, the Terraform module makes the recovery region, its history bucket and the witness optional, and shipping is refused for such a Cell.
The price: a loss of the region loses everything, for good, and the customer has to be told so.
Its KMS key must be a multi-Region key from the first day. [AWS cannot convert a key later](https://docs.aws.amazon.com/kms/latest/developerguide/multi-region-keys-overview.html), but it can add a replica at any time.

**(d) A recovery region added later.**
S3 replication does not help: it would keep versions, and RTDB forbids it on key buckets.
RTDB copies through the key home:
1. Create the KMS replica and the new bucket.
2. Roll all nodes, so that each change goes to three buckets. A destruction counts only once all three hold it.
3. Settle every path of the primary into the new bucket, and compare the two full listings.
4. Roll the nodes to the new pair. Destroy every key in the old second bucket, then delete the bucket.
5. Send the live objects and segments, and take the first image. Before that a loss still costs everything.

It needs a key home over three buckets in Logkeeper. It would also let a Cell change its recovery region, which today needs a new Cell.

## Recommendation

Build the start with a silent second bucket first; it is right under every choice.
Then build (b) with a limit of 24 hours, and offer (c) in its small form.
Say (a) in the documents now. Leave (d) until a customer asks, but make every KMS key multi-Region so that it stays possible.

- (b) removes a stop that protects little: during an outage no newer image can be taken anyway.
  Its price is a change in the most careful part of Logkeeper, with its proofs, and up to 24 hours in which new keys have one copy. If the primary bucket lost such a key then, its data would be lost.
- (c) also removes the stop, but takes the way back with it. It suits a customer who may not store data in a second region.
- With (a) an outage of one region stops Cells in another.

If `recoveryShipping.maxUncoveredCommits` is set, writes stop at that limit under (b) too. That is what the setting asks for.

## What shows it

`keyhome_secondary_repair_stuck_total` counts only refused repairs of a damaged copy, and there is no metric of S3 errors by bucket.
So each node now counts its requests to the second bucket that fail, and asks the bucket every 15 seconds, because a quiet Cell makes no keys. It needed no change in Logkeeper.

- `rtdb_key_home_secondary_silent_seconds`: the time since the last answer.
- `rtdb_key_home_secondary_failures_total`: requests that failed or got no answer.
- `RtdbKeyHomeSecondarySilent` fires after about 75 seconds. A database with more than about 40 records a second can stop before it.

A spare keyring would give such a database more time: the writer confirms the next record keyring as soon as it starts to use the current one, and a missing spare is itself the warning.
Then at least 4,096 records are left at any moment: 41 s more at 100 records a second, but only 4 s at 1,000. More spares give more, each for one small object, and a writer that ends leaves its spares to collection.
It does not help a flush, a new segment or a start. Under (b) nobody needs it, so I would build it only if the owner keeps (a).

The question writes nothing, so a refused write in a quiet Cell shows only at the next key.
Workers and Control send neither metric. A node that cannot start sends none at all, which `RtdbPoolSilent` reports.

## What the images cost

No shipped build makes images, because `RecoveryActivation` is closed. This section is a condition for opening it.

**Nothing deletes an image.** Each pass writes a full image of a database into both regions, with a registration and a certificate, and a few rows into the witness.
When a bucket ends, its keys are destroyed and nobody can read its images again, so an erase is not at risk. The bytes stay, and Terraform forbids every role to delete them (`DenyRemovingServingRecoveryNames`, `DenyRemovingHistoryNames`).

An example, with 10 GB in one database, one pass an hour, and a commit before every pass:

| | Added in both regions |
|---|---|
| A day | 480 GB |
| A year | 175 TB |

It grows with the size of the database, not with what was written.

**What is saved already.** A database without a commit since its last image gets no new one until the next bucket starts.
So an idle database of 10 GB adds 80 GB a day with `widthSeconds` of 6 hours, and still 480 GB with one hour, because then each pass meets a new bucket.
A database that is written to before every pass saves nothing.
A parked database gets a new image with each bucket too. An erase in a family, and any other move of its family head, makes one for each of its databases, parked or not, since an older image could not be restored.

**The choice for the owner: who may delete ended images?**

- **(1) A lifecycle rule of the two buckets, by age.** I recommend this one.
  An image is never used after `windowSeconds` from its start, so an age of that window rounded up to days, and one day more, is safe. No role gets a right to delete, so no stolen credential can remove the way back.
  With a window of at most a day, the example then holds 1 to 1.5 TB and does not grow. S3 counts in whole days, so it cannot be much less.
  The rule may name only the prefixes of images, certificates and registrations. The family heads and closures in the same buckets have to stay.
  A wrong age deletes live images, so Terraform has to compute it from `windowSeconds`.
- **(2) A role that deletes.** `RecoveryBuckets` would delete what lies under a bucket once the witness closed it, so it is exact to the hour.
  It needs a role with `s3:DeleteObject` in both regions, and an exception in both denials. Whoever holds that role can delete the live images too.

The rows of the witness are small: one manifest a pass, with less than 1 KB for each database, and one row for each cut. A time to live on the barriers, manifests and tenures would end them. It must leave the newest manifest.
Today nothing can end them: the witness has no call that deletes, and no row carries a time.
So this has to be built with either choice, and it includes the certificates of parked ends and the parts of large records.
The rows of the cell, the bucket pages, the family tips and revisions, the newest publications and the exposed sources have to stay.

**Before the gate opens:** one of the two is built and tested, the witness ends its old rows, and the size of the images is a metric with an alert.

**Can an image share its units with the one before, so that a pass costs what changed?** Yes, but it is another form of the image.
Today an image is one object that holds every unit, sealed under the key of its bucket. A unit cannot be shared across buckets that way, because its key would have to live longer than the bucket, and an erased row with it.
Instead, each unit is stored once, under a key of its own, and each image holds a table of its units with their keys, sealed under the key of its bucket.
A pass then writes the new units, the table and the log since the last root. An erase makes new units, and no later table names the old ones. When the last bucket with an old table ends, the keys of the erased units are gone, exactly as late as today.
It needs three things: the certificate names each unit, the reader of the partner region may read the units of the database beside the one image, and a unit may be deleted only once no live table names it. An age is not enough for that, so sharing needs choice (2), or units that are written again before they grow too old.
I would open the gate without it for small databases and build it before a large one ships.
