# Proposal: instant series leave the head

This proposal describes the state on 2026-12-23.
[Catalog format 35](storage.md#instant-series-value-pages) has since moved binary payloads out of the register and retired the 64 MiB limit.
The proposal for partitioning the remaining indexes and feed history is still open.
Nothing was compiled, run or measured. Every size is computed from the types or estimated, and is marked as one or the other.

- **Asked:** may the samples of instant series move from the head into objects that each root names?
- **It costs** no reset. It needs a new schema family and a new number for the top page of a root that uses it, and a build that does not know them refuses the database with `behind-schema`.
- **It repairs** a limit that a normal application reaches in minutes. All samples and their edits lie in one page of the root, and a write that takes them above 64 MiB is refused.
- **It makes sense after** the [older row addresses](row-address-pages-proposal.md) have moved, because it uses the same list of runs.

## The size it is for

256 machines send one reading each second, in deliveries of up to 2,000 samples. This is about 22 million samples a day, and they are kept unless the application says otherwise.

| | Computed from the types |
|---|---|
| Samples that fit in 64 MiB today | 88,000 to 190,000, by the number that a commit brings for a series |
| Time until the limit at 256 samples each second | 6 to 12 minutes |
| Memory of a sample in the head | about 1,650 bytes with one for each commit, 990 with 8, 910 with 2,000 |
| Memory of a removed sample | about 2,070 bytes, and 615 in the root |
| Copied by each commit | the whole list of series, blocks and edits (`apply_delta` clones it) |

A larger limit does not help. 256 MiB last about 44 minutes and take about 0.65 GB of memory.

## What the retained edits are for

The head keeps each sample twice: in a block, and as an edit with its version and ordinal. Three readers need the edits:

- a page of a change feed,
- a guard that compares with an older basis (`witness.rs`),
- the wake of an interest (`firing_sources.rs`).

A read at an older time and an erase work on the blocks. So an edit repeats what its block says, except for removals and for the order of the commit.

## The form

**1. A put has no edit of its own.** A block records for its samples the version and the first ordinal of each commit that brought them.
An edit of its own remains for a removal, for a second put of the same time in one commit, and for ordinals that do not follow each other.
Names of the series and its table stand once.

| Samples of one series in one commit | Root bytes for a sample today | With the block's own record |
|---|---|---|
| 2,000 | 350 | 20 to 35 |
| about 8 | 400 | about 90 |
| 1 | 640 | about 420 |

This step alone is not enough. With 8 samples of a series in each commit the limit comes after about 50 minutes, so the step is not built as a shortcut.

**2. The older half of the samples moves into a run.** This happens when a root is published and the head holds more than 8 MiB of them. The number is a proposal.
A run is a closed range of versions, as with the row addresses, and its pages belong to the root that made it:

| List | Key | Value |
|---|---|---|
| samples | series, time, version | the block, in the frames of today |
| edits | version, ordinal | only the edits that a block does not say |
| index page | the first keys of both lists, and for each series its times and versions | the pages |

The function that decides the move looks at the head alone, so a replay decides the same. The record of the publication names the run, and the fold opens no page.

**3. Runs are merged.** At this size a move comes about every 3 minutes, and a run then holds about 180 samples of each series.
A read of one series over a long time would open the index of each run that meets it, so a job merges the runs of a day into one that is sorted by series.
The merge keeps versions and ordinals, and it is published like any other replacement of files. The list of row addresses needs no such step.

| At 22 million samples a day | Estimate |
|---|---|
| Moves | about 480 a day, with 8 samples of a series in each commit |
| Samples in the head | about 4 MiB after a move, and 8 MiB before the next |
| Stored samples | 10 to 20 bytes each, so 220 to 440 MB a day |
| Entries of runs in the head after the merges | 365 a year, about 40 KB |

## What each operation does

| Operation | What happens |
|---|---|
| A feed that is far behind | It reads the runs between its cursor and the head by version. It is answered more slowly and never with "expired" |
| A read at an older time | It opens the runs whose times and versions meet the question, and leaves out samples of later versions |
| Removal of samples | It is an edit in the head. A mask over older runs moves with it, and a merge applies it once no cut and no feed can ask for the state before, and no hold keeps the sample ([below](#trimmed-samples-have-to-go)) |
| Erase of a sample | The value lies in one place, the block, and no longer in an edit as well. The run is written again without it, and the key of the old pages is destroyed. An erase of a place touches each run that holds the place, so the merge by series makes it cheaper |
| Raised history floor | The history of versions below it settles. Samples that still stand are current data and **stay**, unlike row addresses, which go |
| Fork | The child reads the runs of its parent up to its own birth, like the files of rows. Collection has to keep them for it |
| Restore | The versions above the restored one are left out of a run until a merge drops them |
| Expiry of samples | A run in which every sample is past its lifetime, and which no cut can ask for, is dropped whole |

So the difference to the row addresses is that a run of samples holds current data. Forks, masks, erases and merges are the work here, and the list of runs is the small part.

## Trimmed samples have to go

**Today a removed sample frees nothing until its unit is erased, its value included.**
`merge_settled` packs it again as a closed slot and drops none, also after the history floor has passed the removal.
A raised floor frees only the retained edits (`compact_through`), and a table of series cannot be dropped.
So a series with steady writes and trims grows until puts are refused at 64 MiB.

The new form frees a removed sample once the floor has passed its removal. Three readers rest on the closed slot today, and each needs an answer first:

| Reader | What it takes from the slot | What the form has to keep |
|---|---|---|
| Erase of a unit | the address of the series, found by the units in the slots | Nothing that names the place or the series stays without a unit by which an erase finds it. The address goes with the last sample |
| Erase of retained edits (`forget_edits`) | the set of erased samples, by which it blanks the edits | An edit that is still kept, such as a second trim, does not outlive the last slot that names its unit |
| Legal hold (`retained_samples`) | the removed samples of a held unit | The samples of a held unit stay |

An erase also compares an image with its own rewrite, so it sees only what the rewrite finds by units. It cannot report an entry that was left without one.

## Is there a step before a reset

**The question was** whether the edits can be split over several pages with names by content, so that a root writes only what is new.

- Within the present section it is not possible. The manifest is one section on the schema page, its edits stand behind the blocks, and each new sample moves their bytes. The schema page has one name and is written whole.
- As a new family it is possible, and then it is the form above with the edits alone. It needs no reset either, since a family is admitted at its first use.
- It is still not worth a separate step. The blocks stay in the head, so the limit comes later and does not go away.

So the whole form should be built once. It does not depend on the joint reset. If it is ready by then, the old edits can go from the manifest without a second reader.

## Interim recommendations at the time of the proposal

- Each commit copies the whole manifest. Shared maps instead of vectors would copy only what the commit touches. The stored bytes stay the same, so this needs no answer and can come first.

## Not examined

- Whether the present form can free a trimmed sample already, before the runs exist. The three readers above need the same answers there.
- How a merge of runs is scheduled beside the merges of files, and which budget it takes.
- Whether the row files of an ordinary table could hold samples as well. Then one form would serve both, and this page would be unnecessary.
- The size that the application states. It is taken as given.
