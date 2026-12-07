# Shell Law Audit (`ec352c5cfc` and `d3b8d044b9`)

This document records the mandatory law check (per `holistic-rtdb/implementation/rules.md`, "Deleting a shell: mandatory law check") for every proof-shell rule removed or renamed in commits `ec352c5cfc` and `d3b8d044b9`.

Each rule is classified as:

- **MOVED**: the law still holds in live code; the exact shell, rule name, and file binding it at full strength (with `shell_gate.py` mutation tests) are cited.
- **RESTORED**: the rule bound code that is still live on `origin/main` (including under the SHARD-v1 coordinator hold) and was restored at full strength with `shell_gate.py` mutation tests in this commit.
- **GONE BY DESIGN**: the behaviour itself was removed by the design, citing the exact `passes/E-write-admission/RECONCILED.md` line(s). For SHARD-v1 runtime items removed in `d3b8d044b9`, further SHARD-v1 deletions are HELD pending owner ruling.

---

## 1. Commit `ec352c5cfc` (`refactor(writer): retire multi/sequencer.rs and replace with direct WriteGrant`) — RESTORED (owner ruling 2026-12-07 21:12, "(a) Keep SHARD-v1")

`ec352c5cfc` was reverted as a restoration onto current `origin/main` in lane `shard-restore`: `rust/crates/writer/src/multi/sequencer.rs`, `Speculation::grant`, and `Speculation.sequencer` are restored; 22 of the 23 rules removed from `verification/rtdb/shells/funded-clock-range.json` are **MOVED BACK** at full strength with `shell_gate.py` mutation tests (plus `Speculation::grant_witnessed` retained). Rule 19 (`Record::Refuse` terminal rollback) remains **GONE BY DESIGN** because the two-record timed-write protocol (`Record::{Settle, Refuse}`) was deleted in `9d2d9492d5`.

### All 23 rules from `ec352c5cfc` (`verification/rtdb/shells/funded-clock-range.json`)

| # | Prior file | Prior rule | Classification | Binding / Citation |
| --- | --- | --- | --- | --- |
| 1 | `writer/src/multi/sequencer.rs` | `the sequencer grants time after the database-wide predecessor at its batch's maximum floor` | **MOVED BACK** | Restored in `funded-clock-range.json` on `writer/src/multi/sequencer.rs` + `shell_gate.py` mutant. |
| 2 | `writer/src/multi/sequencer.rs` | `a grant's floor is the maximum floor of its batch` | **MOVED BACK** | Restored in `funded-clock-range.json` on `writer/src/multi/sequencer.rs` + `shell_gate.py` mutant. |
| 3 | `writer/src/multi/sequencer.rs` | `an aligned grant starts at the larger of the version above the last taken and the next log position's version` | **MOVED BACK** | Restored in `funded-clock-range.json` on `writer/src/multi/sequencer.rs` + `shell_gate.py` mutant. |
| 4 | `writer/src/multi/sequencer.rs` | `an aligned grant checks every version against its record's log position` | **MOVED BACK** | Restored in `funded-clock-range.json` on `writer/src/multi/sequencer.rs`. |
| 5 | `writer/src/multi/sequencer.rs` | `a framed request takes the next version for its terminal and a single one takes none` | **MOVED BACK** | Restored in `funded-clock-range.json` on `writer/src/multi/sequencer.rs` (SHARD-v1 §6 cross-shard `Slot`/`Settle` framed grants) + `shell_gate.py` mutant. |
| 6 | `writer/src/multi/sequencer.rs` | `a batch's versions and log positions advance together by each request's slots` | **MOVED BACK** | Restored in `funded-clock-range.json` on `writer/src/multi/sequencer.rs`. |
| 7 | `writer/src/multi/sequencer.rs` | `a request takes one version, or two with its terminal` | **MOVED BACK** | Restored in `funded-clock-range.json` on `writer/src/multi/sequencer.rs`. |
| 8 | `writer/src/multi/sequencer.rs` | `every production ask takes the observed time at its floor with no lead` | **MOVED BACK** | Restored in `funded-clock-range.json` on `writer/src/multi/sequencer.rs`. |
| 9 | `writer/src/multi/sequencer.rs` | `a transaction with a terminal takes the framed slots` | **MOVED BACK** | Restored in `funded-clock-range.json` on `writer/src/multi/sequencer.rs`. |
| 10 | `writer/src/multi/sequencer.rs` | `a grant's observation is replaced by its batch's floor` | **MOVED BACK** | Restored in `funded-clock-range.json` on `writer/src/multi/sequencer.rs`. |
| 11 | `writer/src/multi/sequencer.rs` | `the owner of every global record has no ceiling` | **MOVED BACK** | Restored in `funded-clock-range.json` on `writer/src/multi/sequencer.rs`. |
| 12 | `writer/src/multi/sequencer.rs` | `a grant's last version is its terminal's, else its own` | **MOVED BACK** | Restored in `funded-clock-range.json` on `writer/src/multi/sequencer.rs`. |
| 13 | `writer/src/multi/sequencer.rs` | `a grant's frame carries its versions and its time` | **MOVED BACK** | Restored in `funded-clock-range.json` on `Grant::frame` in `writer/src/multi/sequencer.rs` (`Frame::at(self.version).granted(self.time)`, adapted for `9d2d9492d5` removing `Frame.terminal`) + `shell_gate.py` mutant. |
| 14 | `writer/src/multi/sequencer.rs` | `taking a grant raises the last version to the grant's last` | **MOVED BACK** | Restored in `funded-clock-range.json` on `Sequencer::took` in `writer/src/multi/sequencer.rs` + `shell_gate.py` mutant. |
| 15 | `writer/src/multi/sequencer.rs` | `resuming sets the last version` | **MOVED BACK** | Restored in `funded-clock-range.json` on `Sequencer::resume` in `writer/src/multi/sequencer.rs` + `shell_gate.py` mutant. |
| 16 | `writer/src/multi.rs` | `the home writer's grant follows its pipeline's applied predecessor` | **MOVED BACK** | Restored in `funded-clock-range.json` on `Speculation::grant` in `writer/src/multi.rs`. |
| 17 | `writer/src/multi.rs` | `the home writer grants one request at the owner's gate` | **MOVED BACK** | Restored in `funded-clock-range.json` on `Speculation::grant` in `writer/src/multi.rs` (alongside `Speculation::grant_witnessed`). |
| 18 | `writer/src/multi.rs` | `an appended decision takes its grant at the next log position and moves past its last` | **MOVED BACK** | Restored in `funded-clock-range.json` on `Speculation::took` in `writer/src/multi.rs` + `shell_gate.py` mutants. |
| 19 | `writer/src/multi/writer.rs` | `a Refuse frees the versions after its terminal and resumes the sequencer there` | **GONE BY DESIGN** | `Record::Refuse` / `decide_terminal` deleted in `9d2d9492d5` (`passes/E-write-admission/RECONCILED.md:107-110,262,277`). |
| 20 | `writer/src/multi/writer.rs` | `a reload resumes the sequencer at the head's version` | **MOVED BACK** | Restored in `funded-clock-range.json` on `writer/src/multi/writer.rs`. |
| 21 | `writer/src/multi/writer.rs` | `a replay resumes the sequencer above the decided versions and the next log position above both` | **MOVED BACK** | Restored in `funded-clock-range.json` on `writer/src/multi/writer.rs`. |
| 22 | `writer/src/multi/writer.rs` | `a write recovery resumes the sequencer above the decided versions and the next log position above both` | **MOVED BACK** | Restored in `funded-clock-range.json` on `writer/src/multi/writer.rs`. |
| 23 | `writer/src/multi/writer.rs` | `an installed writer's sequencer starts at the head's version` | **MOVED BACK** | Restored in `funded-clock-range.json` on `writer/src/multi/writer.rs`. |

---

## 2. Commit `d3b8d044b9` (`refactor(writer,cell,session,resolve,tx,format): delete production shard runtime and cross-shard read/write plumbing`)

`d3b8d044b9` deleted four shell files (`aligned-switch.json`, `lost-own.json`, `own-wake.json`, `shard-image.json` — note `shard-records.json` was retained on disk despite the commit message) and trimmed four shells (`funded-clock-range.json`, `global-stamp.json`, `placed-row-keys.json`, `window-pending.json`; `view-cache.json` had 1 rule repointed).

**Live-file rules restored in this commit (16 rules):** All 8 `tx/src/replay.rs` rules from `aligned-switch.json` and all 8 live-file rules from `shard-image.json` (`fold-persisted/src/catalog/pages/shards.rs`, `fold-persisted/src/catalog/pages.rs`, `fold-persisted/src/catalog/pages/tables.rs`, `format/src/envelope/chained.rs`, `tx/src/replay.rs`) bind code that is still live on `origin/main` and are **RESTORED** in this commit together with their `shell_gate.py` mutation tests.

### 2.1 `aligned-switch.json` (14 rules: 8 RESTORED, 6 GONE BY DESIGN)

| # | Prior file | Rule | Classification | Binding / Citation |
| --- | --- | --- | --- | --- |
| 1 | `tx/src/replay.rs` | `a root of roots or an own stream opens a home replay multiplexed` | **RESTORED** | Restored in `aligned-switch.json` + `shell_gate.py` (`test_an_aligned_replay_turns_multiplexed_at_the_first_multiplexed_frame`). |
| 2 | `tx/src/replay.rs` | `the switch records every retained applied frame on home's stream at its aligned version, then reads multiplexed` | **RESTORED** | Restored in `aligned-switch.json` + `shell_gate.py`. |
| 3 | `tx/src/replay.rs` | `an aligned home replay switches at the first multiplexing frame, before anything of it is read` | **RESTORED** | Restored in `aligned-switch.json` + `shell_gate.py`. |
| 4 | `tx/src/replay.rs` | `outside a multiplexed log a cross-shard or stage-2 record is refused` | **RESTORED** | Restored in `aligned-switch.json` (also bound in `shard-records.json`). |
| 5 | `tx/src/replay.rs` | `another stream's frame, a split's Place or Adopted, a cross-shard record and each stage-2 record multiplex` | **RESTORED** | Restored in `aligned-switch.json` + `shell_gate.py`. |
| 6 | `tx/src/replay.rs` | `a replay folds a frame's witness into its fold metadata whenever it replays home's log, and never in a shard's scope` | **RESTORED** | Restored in `aligned-switch.json` + `shell_gate.py`. |
| 7 | `tx/src/replay.rs` | `a replay read multiplexed from its opening marks the log's start` | **RESTORED** | Restored in `aligned-switch.json` + `shell_gate.py`. |
| 8 | `tx/src/replay.rs` | `an opened replay retaining a multiplexing frame turns multiplexed at its position` | **RESTORED** | Restored in `aligned-switch.json` + `shell_gate.py`. |
| 9 | `writer/src/multi/shard/home.rs` | `home ships every stage-2 record to the shards` | **GONE BY DESIGN** | Intra-database shard runtime deleted in `d3b8d044b9` (`passes/E-write-admission/RECONCILED.md:154-155,264,314`; further SHARD-v1 deletions held pending owner ruling). |
| 10 | `writer/src/multi/shard/home.rs` | `home's timed globals ship through ships_to_shards` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). |
| 11 | `writer/src/multi/shard/topology.rs` | `a shard's global records are the frames home ships` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). |
| 12 | `writer/src/multi/shard/writer.rs` | `every shard writer folds Prepare, Stream and VersionLease at their versions` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). |
| 13 | `writer/src/multi/shard/writer.rs` | `home's writer of shards folds every frame's witness after a split, as its replay of home's log does` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). |
| 14 | `writer/src/multi/shard/catalog_flush.rs` | `a root of roots folds the witnesses home's log carries and those its group's first frame carries` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). |

### 2.2 `shard-image.json` (12 rules: 8 RESTORED, 4 GONE BY DESIGN)

| # | Prior file | Rule | Classification | Binding / Citation |
| --- | --- | --- | --- | --- |
| 1 | `fold-persisted/src/pages/pages/shards.rs` | `a shard root serves an exact read at v only if it covers no version above v` | **RESTORED** | Restored in `shard-image.json` at `rust/crates/fold-persisted/src/catalog/pages/shards.rs` + `shell_gate.py`. |
| 2 | `fold-persisted/src/pages/pages/shards.rs` | `exact_read_root picks the newest candidate by frontier and position among those serving v` | **RESTORED** | Restored in `shard-image.json` at `rust/crates/fold-persisted/src/catalog/pages/shards.rs`. |
| 3 | `fold-persisted/src/pages/pages.rs` | `an image records its frontier only where it differs from its position, and reads the position otherwise` | **RESTORED** | Restored in `shard-image.json` at `rust/crates/fold-persisted/src/catalog/pages.rs` + `shell_gate.py`. |
| 4 | `fold-persisted/src/pages/pages.rs` | `a catalog's frontier is its image's at the root's own position` | **RESTORED** | Restored in `shard-image.json` at `rust/crates/fold-persisted/src/catalog/pages.rs`. |
| 5 | `fold-persisted/src/pages/pages.rs` | `a catalog records its frontier in its image` | **RESTORED** | Restored in `shard-image.json` at `rust/crates/fold-persisted/src/catalog/pages.rs`. |
| 6 | `format/src/envelope/chained.rs` | `a checkpoint publication writes a frontier only where it differs from its position and refuses one equal to it` | **RESTORED** | Restored in `shard-image.json` at `rust/crates/format/src/envelope/chained.rs` + `shell_gate.py`. |
| 7 | `tx/src/replay.rs` | `frames_in holds the frames above after and at or below through` | **RESTORED** | Restored in `shard-image.json` at `rust/crates/tx/src/replay.rs`. |
| 8 | `fold-persisted/src/pages/pages/tables.rs` | `image_complete compares versions against the root's frontier` | **RESTORED** | Restored in `shard-image.json` at `rust/crates/fold-persisted/src/catalog/pages/tables.rs` + `shell_gate.py`. |
| 9 | `writer/src/multi/shard/catalog_flush.rs` | `a shard's root records the frontier and position its entry carries` | **GONE BY DESIGN** | Intra-database shard runtime deleted in `d3b8d044b9` (`passes/E-write-admission/RECONCILED.md:154-155,264,314`; held). |
| 10 | `writer/src/multi/shard/catalog_flush.rs` | `a shard's flush publishes its root only when its image is complete, as home's flush does` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). Home's own completeness check stays bound in `root-completeness.json`. |
| 11 | `writer/src/multi/shard/exact.rs` | `plan_exact plans every shard's part from its read root and its stream above that root's frontier` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). |
| 12 | `writer/src/multi/shard/exact.rs` | `a part's suffix is its streams' frames in (frontier, v]` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). |

### 2.3 `lost-own.json` (12 rules: all 12 in deleted `writer/src/multi/shard/**`, GONE BY DESIGN)

| # | Prior file | Rule | Classification | Citation |
| --- | --- | --- | --- | --- |
| 1 | `writer/src/multi/shard/home/own.rs` | `an unresolved lost append at or below a version blocks completeness through it` | **GONE BY DESIGN** | `passes/E-write-admission/RECONCILED.md:154-155,264,314` (shard own-log runtime deleted in `d3b8d044b9`; further SHARD-v1 deletions held). |
| 2 | `writer/src/multi/shard/home/own.rs` | `a lost append records its versions as lost and its owed batches with them` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). |
| 3 | `writer/src/multi/shard/home/own.rs` | `the read back starts below the lowest lost version` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). |
| 4 | `writer/src/multi/shard/home/own.rs` | `a lost frame the read holds is reported landed and an owed one it does not hold is owed again` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). |
| 5 | `writer/src/multi/shard/home/own.rs` | `a landed frame is forwarded at most once` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). |
| 6 | `writer/src/multi/shard/home.rs` | `completeness checks the lost appends` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). |
| 7 | `writer/src/multi/shard/own_log.rs` | `the port resolves a lost append only from a read after taking the database over` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). |
| 8 | `writer/src/multi/shard/own_log.rs` | `the writer's reopen resolves a lost append only from a read after taking the database over` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). |
| 9 | `writer/src/multi/shard/own_log.rs` | `a failover resolves a lost append only after the takeover and the epoch fence` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). |
| 10 | `writer/src/multi/shard/own_log.rs` | `a copied tail past U is refused` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). |
| 11 | `writer/src/multi/shard/own_log.rs` | `an adopted copied tail is bounded by U before the receiver applies it` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). |
| 12 | `writer/src/multi/shard/own_log.rs` | `a merged copied tail is bounded by U before home's writer applies it` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). |

### 2.4 `own-wake.json` (13 rules: all 13 in deleted `writer/src/multi/shard/**`, GONE BY DESIGN)

| # | Prior file | Rule | Classification | Citation |
| --- | --- | --- | --- | --- |
| 1 | `writer/src/multi/shard/sharded.rs` | `the wake takes each shard database over, then reads its stream by version above the listed root's frontier, with home's global records over the same versions` | **GONE BY DESIGN** | `passes/E-write-admission/RECONCILED.md:154-155,264,314` (shard own-log wake deleted in `d3b8d044b9`; held). |
| 2 | `writer/src/multi/shard/sharded.rs` | `the woken writer replays its stream with the global records, and home learns the replayed head` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). |
| 3 | `writer/src/multi/shard/sharded.rs` | `a woken root above Stream is the own gate's and one at or below it is home's log's` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). |
| 4 | `writer/src/multi/shard/sharded.rs` | `the wake ends with home's beacon` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). |
| 5 | `writer/src/multi/shard/sharded.rs` | `an own log is trimmed only after the root of roots listing its root is published` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). |
| 6 | `writer/src/multi/shard/sharded.rs` | `an own log is trimmed only through a listed root above Stream, below the own gate's replay start` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). |
| 7 | `writer/src/multi/shard/own_log.rs` | `the tail across reads home's log through Stream and the own log above it, by version` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). |
| 8 | `writer/src/multi/shard/writer/adoption.rs` | `a replayed stream applies every global record below a frame before it, then the rest` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). |
| 9 | `writer/src/multi/shard/writer/adoption.rs` | `a copied adopted tail folds only the giver frames at or below its Place` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). |
| 10 | `writer/src/multi/shard/home/own.rs` | `resumed_own raises the stream's head to the replayed head` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). |
| 11 | `writer/src/multi/shard/home.rs` | `a home over a lease resumes above its version and time` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). |
| 12 | `writer/src/multi/shard/home.rs` | `a version of the old lease above the stream's head is not complete` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). |
| 13 | `writer/src/multi/shard/flush.rs` | `the trim point is the lowest replay start, at most the tail` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). |

### 2.5 Trimmed rules in surviving shells (`d3b8d044b9`)

| Shell | Prior file | Rule | Classification | Binding / Citation |
| --- | --- | --- | --- | --- |
| `funded-clock-range.json` | `session/src/connection/placed_write.rs` | `the anchor chooses only the request's place and the claim is sealed from the evidence alone` | **MOVED** (claim sealing) / **GONE BY DESIGN** (route anchor) | Claim sealing from evidence alone remains bound in `funded-clock-range.json` (`the attachment seals its recorded reads at the original linearizable cut`). `placed_route.rs` / `route.anchor` deleted per `passes/E-write-admission/RECONCILED.md:154-155,262,283,314` (held). |
| `funded-clock-range.json` | `resolve/src/resolver/writer_batch.rs` | `an across batch's base is home's part re-cut at the read's version` | **GONE BY DESIGN** | `ShardBase` / `open_across` deleted (`passes/E-write-admission/RECONCILED.md:154-155,262-263,297,314`; held). `part_at` itself remains bound in `funded-clock-range.json` (`part_at re-cuts a part only at or above its own cut, in its own database`). |
| `funded-clock-range.json` | `resolve/src/resolver/writer_batch.rs` | `materialization looks an entity up in the base and every other part holding its table, keeping the first found` | **GONE BY DESIGN** | `ShardBase` / cross-shard `peers` lookup deleted (`RECONCILED.md:154-155,262-263,297,314`; held). Single-base materialisation remains bound in `funded-clock-range.json` (`materialization uses the resolver's attachment files and budget`). |
| `global-stamp.json` | `writer/src/multi/shard/exact.rs` | `an exact image folds a global transaction's table-free effects at its version and the time it took` | **GONE BY DESIGN** | Intra-database shard runtime deleted (`RECONCILED.md:154-155,264,314`; held). Replay and `FoldMeta` global-stamp laws remain bound in `global-stamp.json` on `tx/src/replay.rs`, `tx/src/transact/state.rs`, `writer/src/speculation.rs`, `fold-persisted/src/meta/fold_meta.rs`, and `fold-persisted/src/meta/fold_meta/restore.rs`. |
| `global-stamp.json` | `writer/src/multi/shard/writer.rs` | `a live shard writer folds a global transaction's table-free effects at its version and the time it took` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). |
| `placed-row-keys.json` | `writer/src/multi/shard/writer.rs` | `a DeletePlaced is routed to the place of its row's iid at its locality value` | **GONE BY DESIGN** | Intra-database shard writer deleted (`RECONCILED.md:154-155,262,264,314`; held). Decision/staging/lowering placed-row-key laws remain bound in `placed-row-keys.json`. |
| `placed-row-keys.json` | `writer/src/multi/shard/writer.rs` | `a placed delete is row work, not home's alone` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,262,264,314`; held). |
| `placed-row-keys.json` | `writer/src/multi/shard/writer.rs` | `a placed delete never gates a grant` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,262,264,314`; held). |
| `window-pending.json` | `writer/src/multi/shard/writer.rs` | `a shard writer judges a write's not_before on its grant's keeper-witnessed lower bound` | **GONE BY DESIGN** | Intra-database shard writer deleted (`RECONCILED.md:154-155,264,314`; held). Single-writer `not_before` laws remain bound in `window-pending.json` on `tx/src/decide.rs`, `tx/src/transact/decide.rs`, `writer/src/speculation.rs`, `writer/src/multi.rs`, and `writer/src/multi/writer.rs`. |
| `window-pending.json` | `writer/src/multi/shard/writer.rs` | `a shard writer's window-pending answer releases its versions and writes no frame` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). |
| `window-pending.json` | `writer/src/multi/shard/writer/cross.rs` | `a cross-shard coordinator judges a write's not_before on its grant's keeper-witnessed lower bound and answers window-pending without a frame` | **GONE BY DESIGN** | Same (`RECONCILED.md:154-155,264,314`; held). |
