# Proposal: which evidence still needs a former CA

**This is a proposal. None of it is built, and no CA can be retired yet:** RTDB refuses an entry of `retired_ca_pem` until the rollout checks the list ([what is left](logkeeper-verifier-split.md)). This page answers the two questions of an operator who rotates a cell's CA ("Rotate the cell's CA" in `aws/terraform/rtdb-cell/README.adoc`):

1. Which databases would take no write if the old CA left the trust anchors now?
2. May an entry of `retired_ca_pem` be removed?

## Why it is not one small command

Evidence that names a CA lies in more places than one process can read today:

| Evidence | Place | Who can read it |
|---|---|---|
| Genesis of the current segment, its predecessor, and the basis of a parked root | head register | a node of the pool, and Control through its head census |
| Signed birth | head register, kept for the database's whole life | a node of the pool, and Control through its head census |
| Sealed batches of the retained history, each with its segment's genesis | seal archive, for every segment since the floor | a node of the storage domain |
| The parent's boundary that a fork keeps | the child's birth root, encrypted under the parent's keys | a node that may open the family |
| Founder entries | cell register, with their own history of trust roots | Control; not judged by `retired_ca_pem` |
| Pool directory: its last snapshot and the deltas since | the keepers' register | a keeper of the pool |
| Tenure evidence of a recovered region | the source's witness, read by the partner cell | the partner cell |

A command that reads only the first row and says "none left" would be believed, and an operator would remove an entry that a fork or an old segment still needs.
Nothing is destroyed then, but those databases do not open until the entry is back.
So the two questions get two answers, and only the first is simple.

## Part A: what the keepers would refuse

**Recommended first.** It is not enough to remove a CA: it does not see forks, declared losses, older segments or the pool directory.

`rtdb ca-census OPERATOR --control ADDR --pool POOL [--after UUID]`

- Control lists the databases of the pool by id, at most 256 in one page, and reads each head register once. It changes nothing and wakes nobody.
- For each database it states what the next genesis will cite, because that is what a keeper checks:
  - a parked head: the signers of its root's basis;
  - an awake head: the signers of the checkpoint that the next genesis carries, if any. The fence of the segment is signed when it is fenced, so it is always under the CA of that day.
- The answer is one line for each database and issuer: the id, `parked` or `awake`, the issuer's name as `rtdb_identity::stated_issuer` reads it, and the latest stated time. The last line holds `next`, or says that the pool is complete.
- An issuer's name is what the chain states, so the command also verifies each signature under the configured anchors and marks what none certifies.
- A database whose head cannot be read is listed as `unknown`. It counts as blocking.
- A database that wakes or parks during the walk gets a newer signature, never an older one, so a walk that found none stays right as long as no process signs under the old CA. The step before it in the rotation ensures that.

To clear a database from the list, wake it and let it publish a root. A parked database does that when it is opened for a write and parks again.

Size: about a day. The operator service gets one read (`ReadHeadIssuers`), Control the walk, and the CLI one command.

## Part B: whether an entry may be removed

Part A cannot answer this. Two ways are possible:

- **By birth times (recommended).** An entry is not needed if every database that still exists, and every ancestor whose boundary a fork keeps, was born after `retired_at`. The signed birth in the head register carries the time and names the parent, so the same walk over the heads can answer it. The control records hold no birth time. An ancestor that is gone cannot be read, and then the answer is "no". The answer is "no" for as long as one older database lives. That is right: its signed birth is kept for its whole life.
- **By reading every place in the table.** This would find the few cases where a birth is old and nothing else is, and it could still not remove the entry, because the birth itself needs it. It gains nothing.

The first way also needs a list of the partner cells, which keep the source's evidence as long as its recovery history. The command prints that they must be asked, and does not answer for them.

## For the owner to decide

- Whether to build part A before the first rotation of a cell that serves customers. Without it, an operator can only keep both CAs.
- Whether part B by birth times is worth its half day. The alternative costs nothing: keep every entry.
