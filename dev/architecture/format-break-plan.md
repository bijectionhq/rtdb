# Plan: one moment at which old databases stop opening

**This is a plan. Nothing in it is built.** It was written on 2026-12-23 from the source, and nothing was compiled or run for it.
It says how the rows of [the format page](format-changes-before-first-data.md) land if the owner says yes to them. The numbers are the numbers of its rows.

1. **Admission by name (row 1) closes nothing.** An id is 32 bytes that a build only compares. No code computes one from a stored database.
   So each family keeps today's digest as the id of its first generation, and row 1 lands on `main` before the break.
2. **Everything that closes a database is written on one branch, `format-break`,** and reaches `main` in one push. Its last commit raises the generation of the transaction batch, which every opened database admits.
3. **An old database then gets one answer,** `rtdb.history/behind-schema`, before its head changes. The reset follows on the same day, and Bijection moves its pin once.

## Before the break, on `main`

None of these closes a database.

- **Row 1.** A table in the repository names each family with its generation, its id and the digest of its message files. `build.rs` reads the ids from it and stops the build when a digest differs from its row, so no form changes under an old id.
  A family with a higher generation gets the digest of its name and generation as id. A new optional field gets a feature name.
- **One answer for an old form.** Four things are read before the admitted ids, and each refuses in its own way today:

  | Read first | An unknown form answers today |
  |---|---|
  | control records of the cell | a refusal of the format or of the field |
  | the head annex | `HeadAnnex::decode` finds nothing, and its callers say that the head is **corrupt** |
  | the root object | `rtdb/root-format` |
  | the top page of the catalog | the format is unsupported |

  A tag or number that RTDB once wrote must answer `behind-schema` in all four, and only bytes that nobody wrote may count as damage.
  Otherwise an operator reads "corrupt" about a healthy database and repairs it. The break removes the decoder of an old form and keeps its tag for this answer.
- **Writers first.** `write_slot_overlay` stops writing `RTDBIDX1` (row 3), and every writer states the length of the metadata (row 22).

## The rows

"Together" names the rows that change the same file or digest, so one lane or one commit has to do them.

| Row | What | Lane | Needs first | Together | When |
|---|---|---|---|---|---|
| 1 | admission by name | fold | nothing | the pinned table of all families | **`main`, first** |
| 4 | leftovers of the placed runtime | tx for `outcome.proto`, fold for the registers, text statistics and top page, log for `Extension` | 1 | 8 (transaction record), 10, 24 | branch |
| 8 | bound for `cancelled_deadlines` | tx | 1 | 4 | branch |
| 2 | old forms without a writer | cell, log for the annex | one answer | 6, 7 (control records), 18 (annex) | branch |
| 18 | a suspension names the order that relies on it | cell, log for the annex | 2 | 2, 9 (head) | branch |
| 6, 7 | pool of a lost End, required fields of ends and drops | cell | one answer | 2 | branch. Row 6 can also come before, as an optional field |
| 3, 22, 21 | old page directories, metadata length, bounds in microseconds | query, with catalog for the file descriptor | writers first | each other | branch |
| 5 | `ErasedAddress` | typed, with the adapter lane for `protocol/fields.rs` and `pages.rs` | nothing | the snapshot format of the embedded engine | branch |
| 17 | spatial recipe v3 | the lane of the held recipe branch | nothing | nothing | **built 2026-12-25** with fold encoder 16 |
| 9 | digests in heads and roots encrypted | log and fold, with keys | the owner's answer, 2, 18 | 18 (annex), the root format | branch, or it stays out |
| 20 | repaired descendants in the record of a lost mark | erasure | the owner's answer | nothing | branch, if ready |
| 23 | clock policy that nodes may read | cell | nothing | nothing | on `main` since `1d4bda08c7`, and it closed nothing |
| 10, 11, 24, 25 | labels of erases, text counts, archive floor | tx, fold, catalog | 1 | 4 | **not in the break**: after row 1 they come as feature names, and the first half of 25 as a manifest version |

Two rows decide the length of the work: row 4 touches four crates, and row 9 needs a new key.
Neither should hold the others back. A part of row 4 that is not ready stays as it is, and row 9 without an answer stays out.

**What can be written now,** once the first two questions are answered: the section before on `main`, and rows 2 to 8, 18, 21 and 22 on the branch.
The branch is rebased on `main` each day and never deployed.

## The day of the break

1. The branch is rebased, and one lane makes the shared parts once: the pinned table, `tools/crate-graph/persisted-names.json`, the golden bytes, the release note.
2. The last commit raises the generation of `rtdb.fold.TxBatch` and the format number of the embedded snapshot. The remote machines build and test the branch.
3. The branch goes to `main` in one push, and one release is built from it.
4. **Test installations:** list the databases of each cell and ask their owners. Then follow [what "reset" means](format-changes-before-first-data.md#what-reset-means): stop the pools, delete heads, segments, stored data and register entries, start the new build, create the databases again.
5. **Bijection** takes this release as its next pin. Its present pin, `b70efa4073`, is older than schema changes that `main` has already, and its embedded snapshot has format 4 where `main` has 8.
   So its next move of the pin needs a reset in any case. If it can wait for the break, it has one reset and not two.
   Its embedded store refuses an old directory as `EMBEDDED_FORMAT` when it reads the checkpoint. The whole directory has to be deleted, with the log beside the checkpoint.

## What each side sees

| Who | What happens |
|---|---|
| A new build at an old database | It reads the root before it seals the head ([the look before a seal](writer.md#the-look-before-a-seal)) and answers `behind-schema`. The head stays as it is. `rtdb_open_refused_total` counts it, and the log line names the family |
| An old build at a new database | The same answer for the same reason, so a node that was forgotten in the upgrade harms nothing |
| An operator who wants the old data back | starts the old build again. This works until the reset deletes the data |

That log line says that a node of the build which wrote the database opens it, and that nobody should drop it.
This is right for a rolling upgrade and wrong on the day of the reset, so the release note has to say it.

## The paths that read without a writer

**The claim holds for every path that opens a root**, by reading. They all go through one function, `PageStore::checked_top` (`fold-persisted/src/catalog_image/pages/root.rs`): the opening of a published root, of the birth of a fork and of an imported birth, each walk of collection and export, and the reads of erasure and maintenance.
It compares the admitted ids before it reads the statistics, the census, a table or a file. `IndexHead::restore_snapshots` compares them again before it decodes another register.
A record of the log carries the id of each section, so a follower and the suffix of a certified image get `behind-schema` from the section itself.

Admission by name changes only the table that the ids come from, and none of these paths computes an id. So it closes no database there either.

Three things are read **before** the ids, and their form must not change without an answer of its own:

| Read first | An unknown form answers today | What to do |
|---|---|---|
| the top page | the format is unsupported | already in the table above |
| **the schema page** of the catalog | it counts as a corrupt page, since it has no number of its own | a change of its form raises the number of the top page |
| the `RootPublish` in a certified image (`import_image`) | "The image base names no catalog publication" | a form that RTDB once wrote answers `behind-schema` |

So an image that was exported before the break is refused after it, and that message says nothing about a build. The release note has to say that such images end with the break.

## Not checked


- Which record of an old cell a new Control process meets first. If the registers are emptied as step 4 says, it meets none.
- The lanes named here follow from the crates that they own. The typed lane has agreed to rows 1 and 5 and to the one push. The others have not been asked.
