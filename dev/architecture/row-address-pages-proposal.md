# Proposal: old row addresses leave the head

**This is a proposal. The code for it is written and waits for the answer, and nothing of it is on `main`.** The page was written on 2026-12-23 from the source.
Nothing was compiled, run or measured, and every size is computed from the types or estimated.

- **Asked:** may the older signed row addresses move from the head into pages that each root names? It adds one schema family, whose first record comes when a database first moves addresses.
- **It costs** no reset. A database that has moved addresses is refused by a build that does not know them, with `behind-schema`.
- **It repairs** a head that grows with every commit. The history floor never moves in an installation with a window of 100 years, and only a raised floor drops addresses today.
- **Without it** a database that takes one commit of one row each second adds about 13 MB a day to its root and about 170 MB a day to the memory of each node that follows it.
- **Not repaired by it:** instant series and the counts of text indexes. Both grow for good as well ([the table](#every-section-of-the-head)).

## What the addresses are for

Each commit signs the address of every row that it wrote: table, digest of the place, storage id of the row, a 32-bit hash of the id and of each declared column, and the receipt.
Four readers use them:

| Reader | What it asks | How far back |
|---|---|---|
| A page of a change feed | the changes of its lane between its cursor and the head, and the erases that name no key | to its cursor |
| A keyed wakeup | whether its lane has work after its frontier | to the frontier of the lane |
| `by` lanes of a feed | the same, for each window of the lane | to the oldest window |
| Progress of a waiting read | which rows a commit touched | a few commits |

Nearly every question is about the newest commits, so the head keeps those. A follower that is far behind has to be answered as well, more slowly and never with "expired" or "basis retired".

## The form

**When a root is published, its image holds the newer half of the addresses and names the older half as a run of pages.**
This happens when the head holds more than 32,768 commits or 8 MiB of addresses. Both numbers are proposals.

1. The function that builds the image of a root decides the move from the head alone: the first version that stays, and whether there is a move. So a replay that builds the image again decides the same.
2. The pages of the run are pages of that root. They are written, checked by their digest and sealed with the other pages, before the record of the publication is appended.
3. The list of runs is a register of the head, `MovedRowAddresses`, and the image holds it like every other register.
   The log gets no new kind of record for a move. When a live head installs the image of the published root, it takes the list over and drops the commits that the runs hold. The fold opens no page.
4. `signed_from` stays as it is. The line is signed from the same version on, and only the place of the older part differs.

Two earlier forms are dropped. One had a record of its own before the root: between the two only the log would name the pages, and each collector would have to read the log to know them.
The other had a page for the list and a new number for the top page. The register needs neither.

**A run** holds the commits of a closed range of versions, sorted three ways and cut into pages of at most 256 KiB:

| List | Key | Value |
|---|---|---|
| commits | version | the bytes of the signed section, unchanged |
| postings | number of the table and its key, place, hash, version, place of the row in its commit | nothing |
| erases | number of the table, place, version, place of the row in its commit | nothing |

One index page names the pages with their first keys. It also holds the dictionary of the run, which lists each table with each key once.
So a posting takes 36 bytes whatever the names are, and a receipt stands only in the signed section. The bytes of that section stay as they are, and with them the table name in each address.
The receipt decides only inside the first and the last commit of a question, and those two commits are read for it. A question about one lane opens the index page and one page of postings, and then the page of the commits that it found.

**Sizes at one commit of one row each second** (from the types, not measured):

| | Bytes |
|---|---|
| Signed section of one commit | about 155 |
| Postings for the id and one column | 72 |
| One run of 16,384 commits | about 4 MB |
| Runs | about 5 a day, 1,900 a year |
| Entry of a run in the head | about 100, so about 190 KB after a year and 2 MB after ten |
| Memory of the addresses in the head | at most about 65 MB, at 2 KB for each commit |

**What stays in the head after a move** is the newer half of the limit that was reached: at most 16,384 commits and at most 4 MiB of signed sections.
It grows from there to 32,768 commits or 8 MiB, and further until the next root is published.

| Signed bytes of a commit | The limit that ends first | After a move | Before the next move |
|---|---|---|---|
| 155 | commits | 16,384 commits, 2.5 MB | 32,768 commits, 5 MB |
| 390 | bytes | about 10,750 commits, 4.2 MB | about 21,500 commits, 8.4 MB |
| 730 | bytes | about 5,750 commits, 4.2 MB | about 11,500 commits, 8.4 MB |

The two larger sizes follow from an application's own estimate: 480 MiB after 15 or after 8 days at one commit each second.

Runs are not merged. If the list ever matters, two neighbouring runs can become one under the same rule.

## The conditions

### 1. The pages are stored before anything names them

They follow the protocol of the other pages of a root: written and admitted first, then the record.
A crash in between leaves pages that nobody names, as a crash in any publication does. The collection of catalog pages takes them, by its present rule of admission and reach, and never from a listing alone.
The sweep of the deadline index (`page_sweep.rs`) is not reused. Its pages hang on the slots of the log head, and these hang on a root.

### 2. Everything that keeps a root keeps its runs

Collection, the export of an image and the accounting of the pages of a root all use one walk, `walk_pages` (`catalog/pages/read.rs`). A run is one more kind of page in it.
The difference between two roots, from which the pages of a superseded root are retired, has a list of its own (`BoundedCatalog::changes_to`), and a run has to join it.
The walk, the difference, the image and the section land in one commit, so no build writes a run that its own collector does not know.

| Operation | What happens to runs |
|---|---|
| Fork | the child starts with none. The addresses belong to the parent, as today |
| Restore to a version | runs above it are dropped. The run that contains it stays whole, and the list says where it ends now, so nothing after that is read |
| Raised history floor | whole runs below the floor are dropped, and the list says where the first one that is left begins |
| Export and regional copy | the pages go with the root. The export lists them by the same walk |
| Import, and the replacement of a lost region | the replacement keeps the addresses of its source. But an import writes a new root from the image and copies no page of it, so it has to write each run again under names of its own, one run at a time |
| End of a database | the pages go with the other pages of its roots |

**A rolling upgrade.** The register is a new schema family that is admitted at its first use (`SchemaInventory::add_lazy`).

- The writer appends the record that admits it before the cut that moves the first addresses. A cut without the admission moves nothing. So every root that names a run lies behind that record.
- A node of an older build that opens the database after that answers `behind-schema`, and a newer node serves it. Nothing is written.
- The same holds for an older node that collects: it refuses the root, because the walk of a root compares its admitted families first, and a collection that cannot read a live root deletes nothing.
- While older nodes still run in a cell, a database that moved its addresses can only be served by the newer ones. The first move comes hours or days after the upgrade of its writer, but nothing makes it wait for the last old node.

### 3. An erase

An address tells of an erased row what it told before: the table, the storage id of the row, the digest of its place, the hashes and the receipt.
The id, the place and the hashes are made with a key of the lineage. The hashes have 32 bits and place the row in a lane.
Neither an erase nor the end of an erase takes them out of the head today (`PurgeDurableAddressesRetainNoErasableMaterial` in `spec/erasure.allium`), so they stay in the pages as well.
[Erasure](erasure.md#what-an-address-still-tells) says so.

### 4. A lane with older work

A wake of an interest lane asks for the newest work of the lane, and it opens at most eight runs for that. If the bound ends it, the answer is "commits up to this version are not read".

- The lane then stays awake and fires again. A firing moves the lane on by its `Advance`, also when it found no event. **The slot is never cleared without an `Advance`,** because the lane would then count as owed nothing.
- So the unread runs become fewer with every firing, and a lane cannot wake empty for ever.
- A page of a feed and the check of a firing read every run in their range, one page after another. A page of a feed covers at most 65,536 versions, as before.

### 5. A missing or damaged page

It is a typed refusal that names the run and the page, and never "no change".
A page of a feed and a wake that need it fail. The database keeps taking writes, and questions about newer commits are answered.
The page is repaired like other pages of a root, from the copy of another region.

### 6. What is proved

- In Lean: for every history of commits, moves, restores and raised floors, the head and its runs hold the same addresses as the fold of today, and each of the three questions has the same answer.
- The function that splits the head at a move is shared with Verus, and so is the list of runs with its three steps: append, cut at the end, drop from the front.
- Mutants: a move that leaves one commit out, a run that begins one version late after a raise, a bounded question that answers "no more".

### 7. No hold for addresses

Wakeups and feeds need no hold on the history for the sake of addresses, and none is built.

## How a root names its runs

- The list is a register in the image of the head, on the top page. Each entry has the first and the last version and the name of the index page, about 100 bytes.
- At one commit each second it grows by about 190 KB in a year, and each root writes it again. After ten years this is 2 MB in each root. If that ever matters, neighbouring runs can become one.
- The walk goes from the top page to the index page of each run, and then to its pages. These are two more steps of the kind that the census has.
- An attempt to write a root can move the numbers of its new pages (`with_shifted_fresh_pages`). The pages of a new run and its entry in the list move with them.
- `changes_to` compares the lists of two roots and opens the index page of each run that only one of them has.

## Which code changes

- `rtdb-fold-persisted`: the register, the split, the page kinds, the walk, the copy for an import, and one reader for both parts (`SignedAddresses`).
- `rtdb-database`: `adapter_changes.rs` and `read_progress.rs`. The questions about lanes, unnamed erases and single commits have to load pages, so they become asynchronous.
- `rtdb-typed`, `rtdb-row-deadlines` and `rtdb-cell-due`: a lane can have commits that nobody read yet, and the search for its newest work loads pages.
- `rtdb-writer`: `firing_sources.rs`, `row_deadlines.rs`, the admission before a cut, and the import.

**Two gaps stay open.** They concern a page of a feed below `signed_from`, which only a fork that is read from before its birth has, and a line after an ordered raise of the floor.

- Such a page has no limit on its number of events.
- A feed over a whole table leaves out the markers of erased events there and does not say so.

**A block shared with the wakeup checkpoints.** The wakeup checkpoints of a log head are also a list that grows for good.
Their pages hang on another root, so storage and collection cannot be shared. The list of runs with its three steps can.

## Every section of the head

"Raise" is an ordered raise of the history floor. "Read floor" is the floor of the readable window.
With a window of 100 years neither moves, so what only they trim is never trimmed. The deadlines of rows and wakeups lie outside this table.

### What grows without an end

| Section | Grows by | Trimmed by | At one commit each second |
|---|---|---|---|
| Row addresses | about 155 bytes for each commit of one row | raise | 13 MB a day: this proposal |
| Counts of text indexes (`TextEpochs`) | **each version of an indexed row**, about 56 bytes for each different term and 150 more | erase of the row only, not even by a raise | about 500 MB a day with 100 terms in each row. [Row 24](format-changes-before-first-data.md) removes it |
| Instant series | visibility and retained edit indexes | raise, read floor, erase of the units | [format 35](storage.md#instant-series-value-pages) stores payloads separately |
| Versions of globals (`GlobalGenerations`) | about 5 bytes for each `SetGlobal` | **nothing** | 160 MB a year, if each commit sets one ([row 65](format-changes-before-first-data.md)) |
| Owner counters | each add and each settlement keeps an image, about 30 bytes | raise | 1 GB a year, if each commit counts |
| Cover of custody (`CustodyEdepHistory`) | about 10 bytes for each rise of the dependency | raise | small: it rises with erases and imports |
| Kept counts of erased rows | one for each projection, place and time of an erase | read floor | with erases only |
| Copies held for an erase (`held_copies`) | one for each preparation of an erase | raise | with erases only |
| Applied erases of a fork family | one for each erase of another member | raise | with erases only |
| Destroyed keyrings (`punctured`) | 24 bytes and framing for each exchange of a keyring | **nothing** | with erases only. **No code reads the list** ([row 64](format-changes-before-first-data.md)) |
| Principals revoked for good | one for each | nothing | with people, not with commits |
| Fences | one for each key and each sealed lineage | nothing | with fence keys |
| Restores beyond the newest 64 | one small link for each | nothing | with restores |

### What has a bound

| Section | Bound |
|---|---|
| Definitions | 16,384 tables with 256 definitions each |
| Pins, refused requests, scoped holds | their expiry, 256 holds |
| Pins of forks | the release of the fork |
| Structural epochs | 128 |
| Reservations | 16 MiB |
| Generation floors | one of about 40 bytes for each protection with a purged generation, which only a leaked key causes ([floors](reclamation.md#wrapping-generation-floors)) |
| Census of live rows | live groups and declarations |
| Carries of grouped expiry | nothing writes them with one shard, by reading |
| Cold archive | one summary for up to 256 archived files, so it grows with data and not with commits |
| Head witness, decided position, staging root, admitted schemas, index rows | fixed, or by the build |
| Files of the catalog | they grow with data, on pages of their own of which a publication writes only the changed ones |

### The answer

**Three sections grow so fast that they end a normal database: row addresses, the counts of text indexes and instant series.**
The first two do it with ordinary writes. An indexed text row that changes often costs as much as many rows, because each of its versions keeps its counts.
Globals and owner counters need years, and only where an application writes one with nearly every commit. The rest grows with erases, people and restores.

A root larger than the store reads back is refused at its publication, so a database does not end up closed. It ends up without writes.
