# Proposal: what an audited read must prove

**Part (a) is decided and built. Parts (b) and (c) are proposals, and nothing in them is built.** It was written on 2026-12-23 from the source.
Costs are counted from the source and not measured.

## What happened before (a)

A read with `require_audit_proof` answered with a proof for each row, and `verify_audited_read_page` checked it on the client.
The check accepted forged answers in four ways.
This section describes that code.

- **No writer is checked.** `SealedFrame::open` checks a frame against the key in the frame's own genesis.
  The verifier never asks who certified that key (`verify_writer`), even when it is given the keepers' identities.
  So anyone can sign a cut frame with a key of their own.
  A quorum anchor is compared with the database only, not with the cut, and the server never sends one.
- **A live row is bound to nothing.** The server sends `record_opening: None`, and the verifier accepts that.
  The row root is made for the answer, over the returned rows, and the salt comes from public values.
- **A persisted row ends at the top catalog page.** The server sends `root_publish_frame: None`, and the verifier accepts that.
  So no signature covers the digest of that page.
  No production writer makes an audited directory either, so today every row takes the live path.
- **An opening that is present need not say anything.** The verifier checks that salt and plaintext open the frame's record.
  Only with a `commitment_offset` does it look for the 32 bytes of the root, at any place in the plaintext.
  Without an offset, nothing ties the record to the root or to the row.
  No writer puts a row root into a record, and nothing ties the size of the tree to it.
  An opening also shows the reader the whole transaction, with rows that the reader may not be allowed to see.

The proof does not name the table or the request either, and it cannot say that no row is missing.

`VerifiedAudit` has `verified_rows`, which is the number of returned rows, beside the counts of live and persisted rows.
A client reads that as "verified".
In this repository only tests call the verifier.

## (a) The small step (built)

The server refuses the request, and the code that made the proofs is gone.
The verifier refuses what is not bound:

1. It takes the identities that certify writers as a required argument and checks the writer of every frame.
2. It refuses a live row without an opening, and an opening without an offset.
3. It refuses a persisted row without the frame that published the root, its opening and its offset.
4. It refuses a quorum anchor that does not cover the cut.
5. It refuses a page without a row, and a page with an answer that is not rows, such as a count.

In (4), an anchor covers the cut if it closed the segment of the cut at or after it.
The sender still names the place of a root inside a record, so a user who can put 32 chosen bytes into a record can let them stand for a root.
Only (b) ends that.

Then no answer of today's server that has rows verifies, so the server refuses `require_audit_proof` with a typed refusal and does not send proofs that cannot hold.
`spec/read.allium`, [the read record](read.md) and the comments in `read.proto` say that the feature is off.
The tests that accept unbound proofs become tests of the refusal.
No stored byte changes.

## (b) What binds a live row

The writer commits, for each transaction, to a Merkle root over the rows **as they stand after the write**.
A patch holds only the changed columns, so the record itself does not hold the row.
A leaf covers a salt, the place in the tree, the table and the canonical row.
The commitment covers the root and the number of leaves.

| Where the root stands | Effect |
| --- | --- |
| A field of `TxBatch` | The schema changes, so a new build refuses existing databases. The proof must show the whole record. |
| A new commitment in the frame's header | A header holds one commitment, and a decision may already hold that place. Older builds refuse the header as malformed. |
| The record leaf of the frame's opening | The leaf is the hash of salt and record. A changed meaning is a new log format. |
| **A new lazy section beside the batch, whose root enters the decision's commitment** | `TxBatch` and the shape of the header stay the same. The proof shows only salted digests beside the row. |

I recommend the last one.
The digest in the header gets a new meaning, so older builds and older clients refuse such a frame.
It therefore needs a name that is admitted as in [the schema proposal](schema-admission-proposal.md): one release reads it, and a later one writes it.
A database that never enables the name stays as it is, and rows written before answer as unproven.
Only typed writes carry a decision commitment today. SQL writes need one too, or their rows stay unproven.

Cost of each write, for the databases that enable it: the canonical bytes of each written row, one hash over them, and about two short hashes for each row for the salt and the tree.
A patch also needs the whole row that results, which the log record does not hold.
The section holds 40 bytes for each transaction: the root and the number of leaves.
An audited read makes the leaves of the origin transaction again, or the section keeps them at 32 bytes for each row.

Limits that stay, and that the answer must state:

- The proof says that the row was written at its origin, not that it is still current or that none is missing.
- A later write can shorten the valid time of a row. The proof then needs the original end beside the row.
- After an erase of one row, the others stay provable only if the leaves are kept. The salts must stand where the erase reaches.

A persisted row needs the same thing: the record that publishes a root must bind the digest of the top page as a decoded field, not at an offset that the sender names.

## (c) The bytes of an audited row

1. `encode_stored_value` made the leaves of audited page directories, and nothing else used its bytes.
2. No production writer made such a directory. The code that could make one is gone with (a), and the reader still accepts the section.
3. So this repository has no path by which a file or a proof with these bytes left a server.
4. Served rows are typed and take `canonical_typed_row_bytes`, which has no unsigned integer and no decimal over 128 bits.
5. Different stored values share bytes: an unsigned integer from 2^63 with a negative one, decimals over 128 bits with their low 128 bits, and a decimal of negative scale with one of scale zero.
6. So do some timestamps that do not fit in microseconds, a UUID and its bytes, a URI and its text, and a value and its debug text.
7. Values in the common range keep their bytes.
8. Every other value gets a new tag with its type and exact bytes, or a typed refusal at the write.
9. The client's encoder in `adapter-api/src/evidence/audit.rs` follows the same rule in the same commit.
10. Decided before the first audited file, this migrates nothing.

A timestamp finer than a microsecond is rounded in these bytes, before 1970 toward zero.
That is part of the same decision.

## What the client says at the end

`VerifiedAudit` should have no number that counts an unproven row.
I recommend that the function answers only when every row is bound, with the cut, the writer that was checked and whether a quorum covers the cut.
A caller that accepts less gets one of two states for each row: *written at this version*, or *unproven* with the reason.
The word "verified" stays for the first.

## Decisions for the owner

1. Do (a) now, with the server's refusal? **Decided: yes, and built.**
2. Open: build (b) at all? It needs the two releases of the schema proposal, and it is worth that only if someone needs offline proofs.
3. Open: fix (c) no later than the first production writer of audited directories.
