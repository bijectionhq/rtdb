# Proposal: a signed statement of how a database ended

**This is a proposal. The statement and the read are not built. RTDB records what they would say.**

## Recommendation

Build the basic form, and let the deleting system require form A: it also sees the End on the head before it deletes.
The two false `DROPPED` answers that were found were wrong decisions in RTDB, and every pool runs the same decision, so a second pool would have signed both. Only a look at the head, past that decision, would have stopped them.
The head look also works in a cell with one pool, and it can begin before RTDB signs anything; its price is a read grant on the heads and a reader of their format.
No caller label is told in any form, neither as text nor as a digest.
The birth key guards against mistaking one incarnation of an id for another. It is never the authority to ask, for the signed end, for the drop record or for "disposal settled".

What Bijection asks for agrees with this: the look at the head, its own recorded order, and the kind of the end.
It withdrew its wish for the signature of a second pool.
For an erase it also needs the second statement below, "disposal settled", because "ended" does not say that anything is destroyed.

## The problem

Another system keeps data because a database of RTDB lives, and deletes that data when RTDB says that the database was dropped.
Today it learns that from an unsigned answer: `Gone` with `GONE_CAUSE_DROPPED` over a certified connection.
The caller can check who answered. It cannot show the answer to anybody later, and it cannot tell a fresh answer from a kept one.
A false `DROPPED` destroys data that nobody can bring back, so this one answer deserves more proof than the others.

## The basic form

Any node of a living pool of the cell answers, and it signs with the signer of its own pool.
The client finds the key of that pool through the cell's grant roots, as for every other answer of the pool.
No signer speaks for a whole cell, and the pool of the ended database may itself be retired.
The statement therefore names the answering pool, and it claims only what the registers of the cell say.

The signature has its own domain, `rtdb.cell.v1/database-end/v1`, so no other statement of RTDB can be read as an end.

| Field | Meaning |
|---|---|
| cell, answering pool, signer version | who says it |
| database id | whose end it is |
| birth key digest | which birth: the digest that `EndedDatabase` keeps, never the key. It proves nothing about who asks |
| cause | `DROPPED`, `ENDED` or `LOST` |
| head version and position | which End, and the last position; absent in a record from before `EndedAt` |
| `unreadable_by` | for `DROPPED`: by when the data is unreadable; absent where the drop carried none |
| `recorded_at` | when the control process recorded the end, by its own clock; absent while the head is the source |
| successor and shared cut | for `LOST` |
| challenge | the caller's 32 fresh random bytes |
| `observed_at` | the signer's clock, read before it read the registers |

These rules hold in every form:

- It is told to exactly the callers that `HeadAccess::told_end` answers. Every other caller gets the plain `Unauthorized`, which is also the answer for an unknown id.
- Who may ask follows from the grant and from the audience of the birth: the caller is a member of it, and its grant covers the cell, the pool and the database with the right to read. After disposal `EndedAccess` keeps the pool and the audience for that.
- The birth key is compared as well, so that an answer about one incarnation is not taken for another. It admits nobody. Nearly every database is born without one, and then the key is the 16 bytes of the id, which is no secret.
- A record from before `EndedAccess` gives no statement at all, because it does not say whose the database was. Its owner needs form A below.
- RTDB never signs "unknown", "not found" or "not yet". A caller that gets no statement knows nothing, and deletes nothing.
- Only a cause that `rtdb_cell_records::told_end` gives is signed, so a name or a missing record is never signed as a drop.
- A request without a challenge is refused. The caller judges challenge and age as it does for a signed head (`Asked::judge`). The message is a separate one.
- An End is final, so an old statement stays true. The challenge shows that this signer answered this caller now, which matters when a key has leaked.
- RTDB can answer for as long as the cell exists, because the recorded end, the birth and loss records of a lost database, and the head slot are never deleted.

The basic form stops these faults: a changed answer, an answer about another database or another birth of the id, an old answer that is sent again, and a dispute about what RTDB said.

It does not stop a false statement by whoever holds the key of one pool, or by one node that reads wrongly.
Every pool can speak about every database of its cell, so the weakest pool decides how strong the statement is.
Both stricter forms close that gap, in different ways.

## Stricter form A: the operator also sees the End on the head

The deleting system does not act on the statement alone.
Its operator, or a process with its own read access to the registers bucket, reads the head of the database and finds the same End at the version and position that the statement names.

What it stops:

- a false statement under a leaked or misused pool key, because the holder of that key cannot write an End to the head of another pool's database without the rights of a node;
- a node that reads or decides wrongly, because the second look goes past the code of the node;
- a wrong or damaged `EndedDatabase` record, because the head is a different source.

What it does not stop: whoever may write the registers bucket and is a node of the pool can write a false End. Such a person can also destroy the database itself.

What it costs:

- the deleting system needs `s3:GetObject` on the head prefix, across accounts, and the bucket policy has to admit it. Heads of all databases in the storage domain lie under one prefix, so the grant shows more than one database;
- it needs a reader of Logkeeper's head format, or a command of RTDB that runs under its own rights, and that reader changes with the format;
- a statement without head version and position, from an old record, can only be compared by its cause;
- one more read for each deletion, and an operator who does it by hand decides how fast deletions go.

It needs no change of the statement, and the deleting system can begin with it before RTDB signs anything.
Head slots are never deleted today, so the look is possible at any later time. If RTDB ever deletes them, this form ends with them, and the kept record is the only source left.

## Stricter form B: a second pool's signer agrees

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

## The two forms side by side

| Fault | Basic | A: head | B: second pool |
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

A caller can use both. Neither replaces a waiting time before the deletion, which gives people the time to notice a fault of any kind.

## The drop record as a read

The signed end says that a database was dropped. It does not say when, and its caller may need that.
The case comes from Bijection: somebody else's order dropped a database before Bijection froze its writer.
Bijection's own order is then refused as gone, so it never gets a receipt of its own.
Two persons would accept the record of the drop in place of the receipt, so they must be able to read it and show it later.

The read takes the database id and the birth key. The key only says which incarnation is meant. The answer goes to exactly the callers that `HeadAccess::told_end` answers, by their grant and the audience of the birth, and every other caller gets the plain `Unauthorized`.
Its answer is part of the signed end and under the same signature. Two statements could be combined from two databases or two moments.

| Field | Where it stands while the drop record exists | Where it stands afterwards |
|---|---|---|
| time of the drop | `DropRecord::admitted_at_micros` | `EndedAt::dropped_at_micros` |
| `unreadable_by_micros` | the drop record | `EndedAt`, unless the record is older than that field |
| end position | the End of the head | `EndedAt`, and the head slot |
| ordered, or ended by RTDB itself | `DropRecord::holds` | `EndedAt::ordered` |

- The time of the drop is recorded since the two fields exist. A drop from before them can never tell it: the deadline is that time plus the legal bound that was configured then, and the bound is not recorded. Nobody may subtract today's bound from the deadline.
- `recorded_at_millis` is not the time of the drop. The control process writes it at disposal, about a day after the deadline.
- The witnessed time is the lower bound that the deadline was computed from. The answer must call it that: the drop was admitted at this time or later.

### The caller label

`lifecycle.proto` returns the label only to the principal and the retry key that admitted the drop.
The label can name a tenant, and the asker here is by definition somebody else. So the label itself is never told.
Two choices remain.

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

The recommendation is no label. The statement says that a drop was ordered, when, and by when the data is unreadable. Who ordered it is a question for the logs of the cell's operator.
The digest is worth its cost only if one asker holds several identities and must tell its own lost order from a stranger's.

## A second statement: disposal settled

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
- It waits as long as an erase waits before it counts a member as disposed (`settled_family_disposals`): the lease deadline, and in a store that keeps deadline copies also the last write of the old writer and the listing after it. A shorter wait would promise more than RTDB trusts itself.
- A disposal settles after a declared loss too. So the kind of the end belongs in the statement: "settled" with `LOST` does not mean that the data is gone, because the successor carries on what survived.
- It covers the database that it names and no other. While a fork, a restore or a successor still reads a file under its name, that file stays and nothing settles. What a successor has copied into its own files is the successor's, and an erase of the family reaches it there.
- An id that never bore a database settles as well, with end position 0. That is "unborn" and is never told as an end.

What it may say, and no more: **every key and object that this storage domain knew under the database at the last sweep of its disposal is destroyed in both regions, and no lease on them is left.**
It gives the lease deadline as its date, and not the time at which the record was written.

| What | Covered by the settled record |
|---|---|
| files, pages, index sections and router models that its roots or claims named | yes; every upload is claimed first |
| log frames and segment keys, up to its end | yes; ciphertext without a key can exist at a keeper that was stated destroyed and returns |
| held answers, and pins on its own history | yes |
| copies of deadlines | only after the second listing, which comes after the last write of the old writer |
| payloads that a cut-off writer staged after the last sweep | no, nobody lists them again |
| uploads for the birth of a fork that is still open | no, an erase asks for them separately |
| files of an ancestor that it read, and patches that another issuer wrote over its files | no, the pass of that database covers them |
| files of a lost source region | no, the erase receipt names lost regions itself |
| exports, dumps, and copies at an external service | no, nobody in RTDB |

The payloads staged after the last sweep are a gap in the disposal itself. Close it before anything is signed.
The statement names the four last rows as not covered, so that nobody reads silence as a promise.

It can be asked at any time, also years later, because the settled record is permanent.
It costs one new message, one signature domain and one read of the collection records by the answering node.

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

### Which one

Form a. It answers the one open question where it arises, also for an erase that has finished, and it changes no receipt.
Form b fits only if a caller must hold one document for the whole family.

## What would have to be decided

1. Which of the three the deleting system requires. The statement is the same in all of them.
2. For A: who gives the read access, and whether RTDB ships the command that reads the head.
3. For B: whether the statement must say how many pools the cell has, so that a caller can tell "one pool" from "the other pool did not answer".
4. How the verification keys of a retired pool are kept, for a statement that is checked years later.
5. For "disposal settled": whether form a is enough for a caller that has one open erase and many members, one question for each.
6. Whether two persons may accept a drop without knowing who ordered it. If not, the label question is open again.
