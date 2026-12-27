# A signed statement of how a database ended

## The form

One pool signs what it read of the end, and the system that deletes on it also looks at the End on the head by a way of its own.
Both halves are required, and neither replaces the other.
The owner approved this form, and `Cell/DatabaseEnd` serves the signed half. `rtdb head-look` is a tool for the look at the head.
"Disposal settled", further down, is not part of it and is not built.

**The statement says what pool P states. It is no permission to delete.**
The asker's own look at the head is needed besides it, for three reasons:

- the key of a pool can leak, and its holder can then sign anything, but it cannot write an End to a head without the rights of a node;
- a node can read wrongly, and it signs what it read;
- the decision in RTDB can be wrong. Both false `DROPPED` answers that were found were of this kind, and every pool runs the same decision.

The birth key guards against mistaking one incarnation of an id for another. It is never the authority to ask, for the signed end, for the drop record or for "disposal settled".
No caller label is told in any form, neither as text nor as a digest.

What Bijection asks for agrees with this: the look at the head, its own recorded order, and the kind of the end.
It withdrew its wish for the signature of a second pool.
For an erase it also needs "disposal settled", because "ended" does not say that anything is destroyed.

## The problem

Another system keeps data because a database of RTDB lives, and deletes that data when RTDB says that the database was dropped.
An unsigned answer, `Gone` with `GONE_CAUSE_DROPPED` over a certified connection, shows who answered.
It cannot be shown to anybody later, and a fresh one looks like a kept one.
A false `DROPPED` destroys data that nobody can bring back, so this one answer deserves more proof than the others.

## The signed statement

Any node of a living pool of the cell answers, and it signs with the signer of its own pool.
The client finds the key of that pool through the cell's grant roots, as for every other answer of the pool.
No signer speaks for a whole cell, and the pool of the ended database may itself be retired.
The statement therefore names the answering pool, and it claims only what the head and the registers of the cell say.

The signature has its own domain, `rtdb.admin.v1/database-end/v1`, so no other statement of RTDB can be read as an end.

| Field | Meaning |
|---|---|
| cell, answering pool, signer version | who says it |
| database id | whose end it is |
| birth key digest | which birth: a digest under the id, never the key. It proves nothing about who asks |
| cause | `DROPPED`, `ENDED` or `LOST` |
| head version and position | which End, and the last position |
| `unreadable_by` | for `DROPPED`: by when the data is unreadable |
| time of the drop | for `DROPPED`: a lower bound, the drop was admitted at this time or later |
| ordered | for `DROPPED`: that RTDB ended a database that no name served, or which order made this End, as a digest (`EndOrder`) |
| `recorded_at` | when the control process recorded the end, by its own clock; absent until disposal |
| successor and shared cut | for `LOST` |
| challenge | the caller's 32 fresh random bytes |
| `observed_at` | the signer's clock, read before it read anything of the database |

A field that is not known is said as absent. The drop of a fork that was discarded has no drop record, and a drop from before the time was kept has no time.

- Every cause is signed, not only a drop. A caller that did not delete must be able to show why.
- The signer reads the head too. It costs one read, and it finds a wrong kept record. It is an addition and does not replace the asker's look.
- The kept record (`EndedDatabase`) is a source beside the head: it says who may hear the end of a disposed database, in which pool the head stands, and when the end was recorded.
- If the head and the record disagree, nothing is signed, and the node raises an incident.
- If the head cannot be read, nothing is signed and the caller asks again.
- It is told to exactly those whom the birth admitted and whose grant covers the pool and the database with the right to read. After disposal `EndedAccess` keeps the pool and the audience for that. Everybody else gets the plain `Unauthorized`, which is also the answer for an unknown id.
- The birth key is compared as well. Nearly every database is born without one, and then the key is the 16 bytes of the id, which is no secret.
- A record from before `EndedAccess` gives no statement at all, because it does not say whose the database was. Its owner has the look at the head alone.
- RTDB never signs "unknown", "not found" or "not yet". A caller that gets no statement knows nothing, and deletes nothing.
- Only a cause that `rtdb_head_look::told_end` gives is signed, so a name or a missing record is never signed as a drop.
- A request without a challenge is refused. The caller judges challenge and age as it does for a signed head (`Asked::judge`).
- A caller that keeps a statement keeps the key and version of its signer with it, and checks it again with `verify_kept_end_statement`. That judges neither challenge nor age, and its result says so.
- An End is final, so an old statement stays true. The challenge shows that this signer answered this caller now, which matters when a key has leaked.

The statement stops a changed answer, an answer about another database or another birth of the id, an old answer that is sent again, and a dispute about what RTDB said.
It does not stop a false statement by whoever holds the key of one pool, or by one node that reads wrongly.
Every pool can speak about every database of its cell, so the weakest pool decides how strong the statement is.
The asker's look closes that gap.

## The asker's own look at the head

The deleting system does not act on the statement alone.
With credentials of its own it reads the head of the database from Logkeeper's registers bucket (`log.registers`), and it asks no pool and no node.
It acts only if the head holds an End at the version and position that the statement names.

What it stops: a false statement under a leaked pool key, a node that reads or decides wrongly, and a wrong or damaged kept record.
What it does not stop: whoever may write that bucket and is a node of the pool can write a false End. Such a person can also destroy the database itself.

- RTDB is to ship the reader, because a second reader of the format would drift, and a wrong reading deletes for good. Its answers are "ended", "living", "never born" and "unreadable", and nothing unreadable is ever told as ended.
- `rtdb head-look` makes this look, and `rtdb_head_look::look` is the same function for a program that has a client of its own. It reads the one key once with the caller's own credentials, needs no right to list, and decodes and checks the object as a node does. It takes the version and the position of the statement. Exit code 0 means that the database ended exactly there, and every other code means: delete nothing. A missing object, a refused read, a format that it does not know and a restore under way are "unreadable" and never an end.
- The tool runs the same code as a node, so it does not protect against a mistake in that code. It protects against a leaked key, a node with another state or build, and a wrong record.
- `rtdb birth-look` reads the same object with the same right and prints the signed birth alone, as the message `rtdb.admin.v1.BirthEvidence`. An operator of the storage domain who does not own a database shows with it whose database an id is. The output names the parent of a fork with its cut and time, the feed key and the statement of the creator, so it is for that operator only.
- A head tells the kind of its End, and for an ordered drop which order made it. It does not tell when a drop was admitted.
- Head slots are never deleted today, so the look is possible at any later time. If RTDB ever deletes them, this half ends with them, and the kept record is the only source left.

### Who may hold the right to read heads

| | Grant |
|---|---|
| normal form | `s3:GetObject` on the exact keys of the databases that the identity may ask about |
| only for a service of the whole installation | `s3:GetObject` on `head/<domain>/*` |
| never | anything under `registers/rtdb/keepers/` in RTDB's registers bucket, where the evidence of ends and suspensions is, with database names, the drop order and its caller label, principals and retry keys |

It needs no `s3:ListBucket`. Without it S3 answers 403 for a missing object as well, so 403 never says that a head is absent.
Logkeeper's registers bucket is encrypted with SSE-S3, so no right to a KMS key is needed.

**The right to the whole prefix is not harmless between tenants.**
What one object under `head/` carries:

| Part of the head | What it says | What another tenant learns |
|---|---|---|
| cell, pool, id, version, nonce | where the database is, and how often its head changed | that it exists, and how active it is |
| feed key | up to 64 bytes that the creator chose, **in clear text** | whatever the creator put there |
| root of a parked or ended database | positions, times, floors, digests of files, and the ids of its parent, lost predecessor or imported source | how databases descend from one another |
| audience digest and creator's statement, in the birth evidence and in birth roots | a digest over the members and ceilings under the salt of the birth record, and 32 bytes of the creator | which databases have the same statement |
| erases that a root still owes | unsalted digests of the unit ids, with the times of the erase | whether a guessed unit is being erased |
| selection of a filtered fork | ciphertext and a digest | nothing |
| annex | floors, deadline roots, the version ceiling, digests of fence lineages, the digest of the order of a drop, the successors of a split or a loss, and the standing, move or resume itself | activity, that somebody ordered the drop, what carries the database on, and whatever a standing says about its suspension. The digest of a control record hid that before annex v11 |
| memo of an End | empty for a drop, otherwise the successor and a digest of the caller | the successor |
| genesis of the last segment | keepers, zones, and the certificate of the writer's node | the layout of the installation |

In the current form nothing there is a database name, a caller label, a principal or the content of a row.
A creator must not put the number or the name of a customer in the feed key.

### Proposal: the unsalted digest of an erased unit

This is a proposal and nothing of it is built. It is not urgent while only nodes read heads.
The audience digest was the other one. Its birth now signs it under a salt that only the birth record and a reply that opens the database tell.

A keyed digest does not work here.

- The digest of an erased unit is compared with marker rows, with the erase ledger and with a certified image from another region. A key would have to be the same in all of them, for ever, and in both regions.

**Encrypt it in the root instead, and keep the digest as it is.** A node opens the part and then compares as today, as it already does with the selection of a filtered fork.

| Place | Stored format that changes |
|---|---|
| the erases that a root owes | the format of the root (`durable_roots`), with one new version |

What it costs:

- one more key that every reader of a root needs, also a reader in another pool of the domain, so it is a key of the storage domain and not of one database;
- one opening for each head that is read, and a head that nobody can open while the key home is away;
- a root is named by the digest of its bytes, so a repeat must write the same ciphertext, with a nonce that follows from the content or with the bytes of the first attempt;
- both builds of an upgrade must read the new form before one writes it, and heads of the old form stay readable until their next write. An ended head is never written again, so it keeps the old form for ever.

## Where the fields of a drop come from

The case comes from Bijection: somebody else's order dropped a database before Bijection froze its writer.
Bijection's own order is then refused as gone, so it never gets a receipt of its own.
Two persons would accept the record of the drop in place of the receipt, so they must be able to read it and show it later.

These fields are part of the signed end and under the same signature. Two statements could be combined from two databases or two moments.

| Field | Where it stands while the drop record exists | Where it stands afterwards |
|---|---|---|
| time of the drop | `DropRecord::admitted_at_micros` | `EndedAt::dropped_at_micros` |
| `unreadable_by_micros` | the drop record | `EndedAt`, unless the record is older than that field |
| end position | the End of the head | `EndedAt`, and the head slot |
| ordered, or ended by RTDB itself | `DropRecord::holds` | `EndedAt::ordered` |
| which order | the record that the End selects, and the annex of the head | the same two. `EndedAt` has only that there was one |

- The time of the drop is recorded since the two fields exist. A drop from before them can never tell it: the deadline is that time plus the legal bound that was configured then, and the bound is not recorded. Nobody may subtract today's bound from the deadline.
- `recorded_at_millis` is not the time of the drop. The control process writes it at disposal, about a day after the deadline.
- The witnessed time is the lower bound that the deadline was computed from. The answer must call it that: the drop was admitted at this time or later.

### The caller label

`lifecycle.proto` returns the label only to the principal and the retry key that admitted the drop.
The label can name a tenant, and the asker here is by definition somebody else. So the label itself is never told.
Two choices were left, and the first is taken.

| | No label | A digest to compare |
|---|---|---|
| What the asker learns | that the database was dropped, and when | also whether one of the labels that it knows was on the order |
| What it cannot learn | whose order it was | whose order it was, if it knows no matching label |
| What leaks | nothing | a tenant name to everybody who can guess it, because labels are short and few |
| Promise of `lifecycle.proto` | kept | weakened, and the text must change |
| What must be kept | nothing | the digest in `EndedDatabase`, which outlives every erase and holds no label today |

A plain digest is no protection, and the database id as salt does not help, because the asker knows the id.
A digest under the birth key hides nothing where the key is the id, which is nearly always. Elsewhere it hides the label from a reader without the key, and not from the asker, who can try names without limit.
Only a comparison by RTDB could count the tries: the asker sends one label and hears yes or no. That is a second read, with a limit to choose and to keep.

A matching label also proves little. Whoever orders a drop chooses the label freely, so it is no evidence of who ordered it.
In Bijection's case the expected answer is "none of ours", which it already knows from having no receipt.

No label is told. The statement says that a drop was ordered, when, and by when the data is unreadable. Who ordered it is a question for the logs of the cell's operator.
The digest is worth its cost only if one asker holds several identities and must tell its own lost order from a stranger's.

## Not chosen: a second pool's signer agrees

The caller asks nodes of two different pools with two challenges, and it acts only when both statements name the same database, birth, cause, version and position.
The signers must be of different pools. Two nodes of one pool hold one key and count once.

What it stops:

- a false statement under one leaked or misused pool key;
- one node that reads or decides wrongly because of its own state, such as an old build or a damaged cache.

What it does not stop:

- a false or damaged record, because both nodes read the same registers and would both sign it;
- a fault in the decision itself, because both nodes run the same code. The two false `DROPPED` answers that were found in RTDB were of this kind, and a second pool would have agreed with both;
- a person who holds the keys of two pools, for example through the domain key that wraps them.

What it costs:

- a second pool in the cell. A cell with one pool cannot do it, and the deletion waits;
- a grant that both pools accept. A grant for one pool alone is not enough;
- the head must be asked by both while the birth stands, so a node of another pool reads the head of a pool that is not its own;
- two round trips, and no deletion while either pool is away;
- a rule in the caller that counts pools and not answers, which is easy to get wrong.

It needs no access to the bucket and no reader of the head format.

### Side by side

| Fault | Statement alone | With the asker's look | With a second pool |
|---|---|---|---|
| Answer changed, replayed or about another birth | stops | stops | stops |
| One pool key leaked | no | stops | stops |
| One node reads wrongly | no | stops | stops |
| The decision in RTDB is wrong | no | stops | no |
| The kept record is wrong | no | stops | no |
| The registers bucket is written by an attacker with node rights | no | no | no |
| Works in a cell with one pool | yes | yes | no |
| Works without access to the bucket | yes | no | yes |
| Works for a record without version and position | yes | by the cause only | by the cause only |

Nothing here replaces a waiting time before the deletion, which gives people the time to notice a fault of any kind.

## Not built: "disposal settled"

**The owner has not approved this statement, and nothing of it is built.** Its form is ready for a decision: form a below, once the gap that it names is closed.

"Ended" says that no writer comes any more. It does not say that the stored bytes or their keys are gone.
Bijection ends an erase only on a signed settlement, and one case has none.
The disposal of a member settled before the erase was ordered. The erase then passes over that member (`ErasePlan::members`), so no claim and no receipt names it, and `DisposalSettled` is internal and unsigned. That erase stays open for good on Bijection's side.

### Form a: a signed statement by database id

The caller asks by database id, with a challenge, and it is judged as for the signed end: by its grant and by the audience of the birth. It names the birth key too, only so that the statement is about the incarnation it means.

| Field | Meaning |
|---|---|
| all fields of the signed end | whose end it is, and of which kind |
| end position | `DisposalSettled::end`, equal to the position of the End |
| key leases past | the latest lease of a destroyed key, and the witnessed time that is past it |

- It is a statement of its own, under its own signature domain. RTDB never derives it from "ended", and a caller never may.
- It is refused as "not yet" while the disposal is not settled, and also while the lease deadline is not judged past. An undetermined clock is "not yet".
- It waits as long as an erase waits before it counts a member as disposed (`settled_family_disposals`): the lease deadline, then the last write of the old writer, and then one more listing of its uploads, its staged payloads and its deadline copies. A shorter wait would promise more than RTDB trusts itself.
- A disposal settles after a declared loss too. So the kind of the end belongs in the statement: "settled" with `LOST` does not mean that the data is gone, because the successor carries on what survived.
- It covers the database that it names and no other. While a fork, a restore or a successor still reads a file under its name, that file stays and nothing settles. What a successor has copied into its own files is the successor's, and an erase of the family reaches it there.
- An id that never bore a database settles as well, with end position 0. That is "unborn" and is never told as an end.

What it may say, and no more: **every key and object that this storage domain knew under the database at the last sweep of its disposal is destroyed in both regions, and no lease on them is left.**
It gives the lease deadline as its date, and not the time at which the record was written.

| What | Covered by the settled record |
|---|---|
| files, pages, index sections and router models that its roots or claims named | yes; every upload is claimed first. What a cut-off writer uploads after the last sweep is destroyed after the second listing |
| log frames and segment keys, up to its end | yes; ciphertext without a key can exist at a keeper that was stated destroyed and returns |
| held answers, and pins on its own history | yes |
| copies of deadlines | only after the second listing, which comes after the last write of the old writer |
| payloads that a cut-off writer staged after the last sweep | only after the second listing, which comes after the last write of the old writer |
| uploads for the birth of a fork that is still open | no, an erase asks for them separately |
| files of an ancestor that it read, and patches that another issuer wrote over its files | no, the pass of that database covers them |
| files of a lost source region | no, the erase receipt names lost regions itself |
| exports, dumps, and copies at an external service | no, nobody in RTDB |

The second listing destroys the keys of late uploads and payloads (`CollectionRecords::destroy_late_writes`). No record says that it ran, so whoever signs runs it first.
The statement names the four last rows as not covered, so that nobody reads silence as a promise.

It can be asked at any time, also years later, because the settled record is permanent.
It costs one new message, one signature domain and one read of the collection records by the answering node.

### What closes each part

| How it is closed | What |
|---|---|
| by the record `DisposalSettled` | files and pages that a root or a claim named at the last sweep, the database's own prefixes, index sections and router models, log frames and segment keys, held answers, payloads that custody records named at the last sweep, pins on its own history, and the same keys in the recovery region |
| by waiting | a file that a fork, a restore or a successor still reads: nothing settles before. A declared loss: until the lost log and a legal hold over it are decided |
| by the record and one more look | copies of deadlines, late uploads and late staged payloads (the second listing), open uploads for the birth of a fork (`images_through`), lost source regions (`LostRegions`), files of ancestors, and patches of other issuers |
| by nobody | exports, dumps and external services; ciphertext in old versions at the provider or at a keeper that returns, without a key; and an upload that a cut-off writer claims after the second listing |

Kept on purpose: the sealed record of retired key leases, the purge fence, the erase receipts and the entry in the lineage register. None holds the content of a row.

### How sure the wait for the last write is

The wait is the lease deadline, judged by the lower bound that the keepers witness, and then 180 seconds (`REQUEST_IN_FLIGHT`).
The lease part is certain. The 180 seconds are only likely:

- GCS and Azure end a request after 120 seconds. S3 states no such limit for a whole request.
- A machine that slept, or a writer that is cut off and does not know it, can begin a flush after the wait. Nothing asks for the lease before a claim under a new keyring.
- A create is sent again after a pause.

One thing is certain without a clock. A writer first claims its upload, then creates the keyring, and then sends the bytes.
The second listing destroys the keyring that each claim names, also where that keyring does not exist yet, and a destroyed keyring is never created again.
So an upload whose claim the listing finds opens nowhere, however late it lands. Only a claim that comes after the listing escapes.

### What would be needed, and is not built

1. A record that the second listing ran and destroyed everything it found. It names the lease deadline that it waited for and the witnessed time at which it ran. A listing that met a damaged key writes none.
2. A fence against the late claim. The collector writes it for the database before it lists. The writer reads it after its claim and before it creates the keyring, and stops if it stands. Then one of the two always sees the other, and no clock is needed. Staged payloads need the same read after their custody record. It costs one read for each keyring that a writer creates.

**Can the claim carry the check itself, so that it costs no read?** No, not with the names of today. A create-only write fails only where its own name is taken, so the disposal would have to take the name of the late claim beforehand:

- The name of a claim holds a fresh object and a fresh keyring, both random. Nobody can take it in advance.
- A name that can be foreseen would have to be numbered, claim after claim, for each writer. The disposal then takes the next numbers. But the nodes and workers of one epoch claim beside each other and share no counter, and a claim is deleted once a root holds its object, so the listing does not show which number is next. It would need a counter that every claim changes, and that costs more than the read.
- The keyring has a random name too. Its lineage key does fail by itself once it is destroyed, but it belongs to the whole fork family. So nothing escapes after the last member of a family has gone, and only a family that still lives has this gap.

So the gap stays a stated limit, unless the owner wants the read.

Without the second, a signed statement can be wrong about one upload of a writer that slept. An erase is less exposed, because each later erase that counts this member lists again.

### Form b: the receipt of the erase names the member

The erase receipt already has the arm `MemberSettlement.disposed`, for a member whose disposal settles during the erase.
It could name a member that was settled before as well.

Such a member can still be found. `lineage::descendants` walks the permanent custody register, and a disposal takes no entry out of it.
`lineage::family_edges` cannot find it: it lists the live and the disposing children, and the disposing edge goes when the disposal settles (`release_disposed_child`).
So this form must use the first walk, as the scope of an erase does today, and then stop passing over the settled ones.

- Every receipt then grows with all members that the family ever lost.
- The rule that reads a stored receipt again must accept a disposal that no claim of this erase recorded.
- It answers only through an erase. A caller whose last erase has already published its receipt still gets nothing.
- The content of the receipt changes for every caller, also for those that do not need it.

### The form to decide on

Form a. It answers the one open question where it arises, also for an erase that has finished, and it changes no receipt.
Form b fits only if a caller must hold one document for the whole family.

## Which order made the End

A database can be ordered dropped more than once: an order can fail over a restore or a quarantine, and a later one can stand on another decision about the holds.
So "it was dropped" does not say that it was dropped on the release that the asker has. The End says it.

- The head shows the order (`EndOrder`, 32 bytes) in the write that ends the database. The register refuses an End that names another order than its record, or none, and it takes no write over an End.
- An order on a signed release of the legal holds is the digest of that release, of the restore over which it was given, and of the quarantine that the order named. Whoever has the release computes the digest and compares it. A release for one restore never fits a drop over another.
- Every other order is a digest of its whole record, with the retry key of the caller in it. It fits nothing that anybody could compute without the record.
- Neither form says whether holds stood, and nobody without the release can tell the two apart.
- The signed statement names the same digest, before and after the disposal, because the pool reads the End and its record on the head in every case. Both halves have to agree.
- The kept record of a disposed database (`EndedAt`) says only that somebody ordered the drop.
- An End of an ordered drop from before this field shows no order. The pool signs nothing for it, because its head contradicts its record.

## Not built: "was it my order?"

**The owner has not approved this field, and nothing of it is built.** The approved form says that no caller label is told in any form. This field tells no label, but it does tell something about who ordered the drop, so it needs a decision of its own.

It would be a field beside the signed end, outside the signature: whether the drop was ordered by the principal that asks. It has three values: yes, no and not known.

What is recorded today:

| Where | What | How long |
|---|---|---|
| `DropRecord::origin.retry` | a SHA-256 of the principal that ordered the drop, and its retry key | as long as the drop record |
| the receipt of the order | the principal and the retry key, as the key of the receipt | until the receipt is reclaimed |
| `EndedAt::ordered` | whether anybody ordered it | after the disposal, without who |

The principal of a capability is a digest of its assigned member key and its actor. The same organisation under another key or another actor is another principal, and hears "no".
So "no" means "not under this identity". It never means "not by you".

What it leaks:

- To the principal that ordered the drop: nothing new.
- To everybody else who may hear of the end: with `ordered`, that another identity ordered it. Which one is not told, and it cannot be found by trying names, because the asker can only ask about the identity that it proves.
- To a thief of a capability: that its owner ordered the drop.

A caller that still has its retry key needs none of this. It sends its own `Drop` again and gets its receipt back until that receipt is reclaimed, and only the principal that ordered gets it.
The field helps only a caller that lost the retry key.

**Recommendation: do not build it, and send the order again.** The receipt is the stronger answer: it names the order, and a stranger cannot get it.
If the owner wants the field all the same, it is built like this:

- It is unsigned and is never a ground to delete. It is about the asker and not about the database, so a signed copy in the hands of somebody else would mislead.
- It is told only to a caller that hears the signed end, and only while the drop record stands. Afterwards it is "not known".
- Nothing more is kept for it. Keeping the digest in `EndedAt` would let it be told for good, but that record outlives every erase, and today it holds nothing about a person.

## Not built: what the pool feed says of an ended database

The two points below are proposals. Each changes what a decoder of the pool feed gets.

**A fork that ended is told as `FORKED`.** An event of a fork whose head still states its birth has the kind `FORKED` and carries the birth, whatever happened to the fork.
A drop, a seal or a loss of such a fork therefore shows only in the head inside the event, and there a drop and a terminal seal look alike. A reader that waits for the kind `DROPPED` never sees it.
That errs on the safe side, because nothing is deleted on it, but the reader misses an end.

| Choice | Effect on a decoder |
|---|---|
| Leave it, and say so in the proto | none. A reader looks at the head, and asks `DatabaseEnd` for the kind |
| Tell the kind of the end, without the birth | one that expects the birth on the first event of a fork never gets it, if the fork ended before that event was read |
| Tell the kind of the end, with the birth | one that accepts an end only without a detail refuses the whole page |
| Tell two events, `FORKED` with the birth and then the end without a detail | one that takes several lifecycle events for one change reads both. One that takes the first alone reads what it reads today |

Recommendation: two events, once every known decoder reads a list of them. Until then leave it.

**`CONTINUED` does not name the successor.** The successor stands in the memo of the End, and the event has no detail.
A new detail breaks a decoder that accepts `CONTINUED` only without one. Recommendation: leave it out. Whoever ordered the seal named the successor, and no other caller has asked for it.

## What is still to be decided

1. "Disposal settled": whether to build form a, and whether it is enough for a caller that has one open erase and many members, one question for each.
2. How the verification keys of a retired pool are kept, for a statement that is checked years later.
3. Whether two persons may accept a drop without knowing who ordered it. If not, the label question is open again.
4. Whether to encrypt the two digests in heads.
5. Whether to tell a caller that it ordered the drop itself. The recommendation is no.
6. Whether the pool feed tells the end of a fork beside its birth.
