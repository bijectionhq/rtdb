# How a damaged object is repaired from its recovery copy

This is a proposal.
Only the incident `rtdb_stored_object_damaged_total` is built, and until the rest is decided an operator restores the bytes by hand.

## What is damaged today and who acts

| Object | What happens today |
|---|---|
| A root object | The writer opens from an older root, and `ReplaceDamagedRoot` has it cut a new one. |
| An index section | The reader refuses the section, and the index is built again from the rows. |
| An erase ledger entry or page that is lost | `UnitStore::restore_from_recovery` puts the recovery copy back. |
| A data file, a metadata file, a series block | Every read that needs it fails. Nobody repairs it. |

The last line cannot be rebuilt from anything else in the serving region, because the log below the root is dropped.

## Which region holds a copy

The recovery history bucket of the recovery region holds one.
`ship_recovery_checkpoint` copies each object that the newest root reaches, under the same name and with the same sealed bytes.
There is no copy where:

- the object was published after the last pass that shipped a checkpoint;
- the deployment mounts no recovery history, as a local one;
- the copy was retired, and a byte-empty tombstone holds its name.

The certified images of a cut are no source.
Their objects are sealed again for each region, so their bytes are not those that the catalog records.

## How the copy is compared

The digest comes from the root and never from the copy.
The newest root names the catalog page, the page names the file, and the descriptor records the SHA-256 digest of the stored bytes (`ExpectedObject`).
For a series block the manifest gives the length and the digest of the plaintext, which is the name of the block.
The copy is taken only if its digest is the recorded one, and only then is it opened, so that the seal is checked as well.
A descriptor that records no digest gives nothing to compare with, and its object is not repaired.
The tag, the header and the metadata of the copy are its own claims, and none of them is read as evidence.

A shipment makes the same comparison before it sends, so bytes that were damaged here before their first shipment get no copy.
A copy that was shipped before that comparison existed, or that was damaged in the recovery region, is found by the next pass: `ship_recovery_object` compares it, raises the incident for the recovery copy and refuses the point.

## Who writes it back

The writer of the database does, as for a root.
The reader or the collection pass that finds the damage arms a due, as `arming_damaged` does for a root, and the due asks the seated writer.
A follower and an analytical reader never write: they only raise the incident.
The writer reads the object again first.
If it is whole, the damage was in a cache or in transit, and nothing is written.
The writer then takes the descriptor from its own newest root.
If that root no longer reaches the name, nothing is written: the object is garbage or was replaced.

## The conditional put

The put replaces the damaged object only while its provider tag is the one under which the writer read the damaged bytes.
Units are create-only today, so this is a new operation of the unit space, `replace_damaged(key, tag, bytes)`, and it takes only bytes that passed the comparison.
A type carries that proof, so the operation cannot be called with other bytes.
A lost reply is settled by a read: the recorded digest is the only right answer.
Two writers put the same bytes, so a race between them is harmless.

The other form is to write the rows as a new file and to swap it in the catalog, as a rewrite does.
It needs no new operation, but every older root and every fork still names the damaged file.
The same bytes under the same name repair all of them at once, so this page recommends the put in place.

## What stops a repair from bringing back erased data

- **The bytes are the same.** The copy holds the sealed bytes that the catalog recorded. A puncture destroys the key of a page in both regions, so an erased page stays closed in the restored file as it was in the damaged one. The repair never seals plaintext again.
- **Only an existing object is replaced.** The put needs the tag of the damaged object. Where collection deleted it, the put fails. A missing object is never created by a repair.
- **Collection wins.** The writer passes the admission register of the name (`begin_create`), which a retirement closes for good. A retirement sees the send that is pending and waits for its answer.
- **The recovery copy goes first.** A retirement replaces the copy with a tombstone, and a tombstone is no copy.
- **Only the newest root counts.** A name that an erase replaced is not reached from it.

An object that is stored unsealed is never repaired, since the first point does not hold for it.

## Both copies are damaged

Nothing is written, and the object keeps its damaged bytes, because a pass may still need its header.
The incident is raised again with the statement that the recovery copy does not answer either.
An operator can restore a version that the provider keeps.
Without one the rows of the file are lost.
RTDB does not hide this: reads that need the file keep failing, and no pass drops the file to make them pass.
A metadata file is the one exception that could be computed again, from its data file, and it would then have another name and need a rewrite.

## Putting back a version that an operator found

This part is a proposal like the rest, and nothing of it is built.
A provider that keeps versions, or a backup outside RTDB, can still hold the bytes that both copies lost.
Today the operator writes them into the bucket by hand, past every check of this page.
A request takes that place: `rtdb admin put-back`, with the database, the name of the object and the bytes.
The serving node passes it to the seated writer of the database, and no other process writes.

**When the writer accepts.** All of these hold, or it writes nothing and says which one failed:

- A living root, a root that a hold or a fork keeps, or the last complete recovery point names the object.
- The length and the SHA-256 digest of the bytes are those that this root records for it. An object without a recorded digest is refused, and so is one that is stored unsealed.
- The seal opens under the key that the header names. Where that key is destroyed, the page was erased, and the request is refused.
- The name is open in its admission register.

**What it writes.**
A damaged object is replaced by `replace_damaged(key, tag, bytes)`, only while its tag is that of the damaged bytes that the writer read.
A missing object is created through `begin_create`, so a retirement that runs beside it sees the send, and a closed name takes nothing.
A repair from the recovery copy never creates an object. This request may, because a person says that the loss is one.
The same check then runs on the recovery copy, and the next pass ships the object again.

**Who may ask.**
Only the operator certificate of the cell. No client of a database and no application token gets this right.
Each request is recorded with the database, the name, the digest, the caller and the answer, also when it is refused.

**What misuse can do.**
The digest is the whole protection: the caller can write only the bytes that were there before.

| Attempt | What stops it |
|---|---|
| Other bytes under the name | The recorded digest differs |
| A page that an erase closed | The key of the page is destroyed in both regions, so the seal does not open |
| A name that collection deleted | Its admission is closed for good |
| A name that nothing reaches any more | No root, hold or point names it |
| Many large requests | One at a time for each database, within the memory budget of the writer |

An erase whose deadline runs meanwhile is not held up.
The request takes no hold, and the erase plans over the root as if the object had been whole.
What is left to misuse is the load, and the fact that a caller learns whether bytes that he has already are those of an object.

## Open for the owner

- Whether `put-back` is built, and before or after the repair from the recovery copy. Both need `replace_damaged`.
- Whether one operator is enough for `put-back`, or a second one has to agree.

- Whether a repair runs by itself or only when an operator asks for it. [The scrub proposal](object-scrub-proposal.md) says why it should run by itself, and it adds the repair of a damaged recovery copy.
- Whether a file without a recorded digest is given one by the next rewrite, so that it can be repaired later.
- What a repair costs in transfer between regions, and whether a bound for each hour is needed.
