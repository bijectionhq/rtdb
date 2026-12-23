# When the recovery region is out of reach

Status: a proposal for the owner. Only the metrics in the last section are built.

## Today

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
  5. The proofs of the turn (`verification/verus/key_turn`) get the new answer. "Every success is in both" becomes "every destruction is in both".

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
