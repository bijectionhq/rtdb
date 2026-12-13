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
| 11 | `writer/src/multi/sequencer.rs` | "the owner of every global record has no ceiling" | **MOVED BACK** | Restored in `funded-clock-range.json` on `writer/src/multi/sequencer.rs`. |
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

## 2. Commit `d3b8d044b9` (`refactor(writer,cell,session,resolve,tx,format): delete production shard runtime and cross-shard read/write plumbing`) — RESTORED (owner ruling 2026-12-07 21:12, "(a) Keep SHARD-v1")

`d3b8d044b9` (together with `9c1f00bc77`) was reverted as a restoration onto current `origin/main` in lane `shard-restore` per `/Users/sachaichbiah/code/tension-redesign/holistic-rtdb/passes/E-write-admission/RECONCILED.md` ("SHARD-v1 stands (owner ruling, 2026-12-07 21:12)"): the production shard runtime (`shard/src/lib.rs`, `shard/src/**`), cross-shard read/write plumbing (`database/src/sharded_read.rs`, `session/src/connection/placed_route.rs`, `ShardBase`, `Resolver::open_across`, `ShardParts`, `EngineParts`, `Across`, `merged_changes`, `open_sharded*`), and `node/tests/sharded.rs` are restored and adapted to current APIs (`WriterCore`, Pass B sections, `KeeperTime`, single-record timed writes).

All 46 shard-runtime shell rules that had been classified `GONE BY DESIGN` below (6 in `aligned-switch.json`, 4 in `shard-image.json`, 12 in `lost-own.json`, 13 in `own-wake.json`, 3 in `funded-clock-range.json`, 2 in `global-stamp.json`, 3 in `placed-row-keys.json`, 3 in `window-pending.json`), plus the repointed sharded branch in `view-cache.json` and the `shard-records.json` mutation test in `shell_gate.py`, are **MOVED BACK** at full strength with `shell_gate.py` mutation tests.

### 2.1 `aligned-switch.json` (14 rules: 8 RESTORED in `1db01892bc`, 6 MOVED BACK)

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
| 9 | `shard/src/multi/home.rs` | `home ships every stage-2 record to the shards` | **MOVED BACK** | Restored in `aligned-switch.json` on `shard/src/multi/home.rs` + `shell_gate.py`. |
| 10 | `shard/src/multi/home.rs` | `home's timed globals ship through ships_to_shards` | **MOVED BACK** | Restored in `aligned-switch.json` on `shard/src/multi/home.rs` (adapted from deleted `TimedGlobals::step` to single-record `Record::Tx` in `ships_to_shards` after `9d2d9492d5` retired `Record::{Settle, Refuse}`) + `shell_gate.py`. |
| 11 | `shard/src/multi/topology.rs` | `a shard's global records are the frames home ships` | **MOVED BACK** | Restored in `aligned-switch.json` on `shard/src/multi/topology.rs`. |
| 12 | `shard/src/owner/writer.rs` | `every shard writer folds Prepare, Stream and VersionLease at their versions` | **MOVED BACK** | Restored in `aligned-switch.json` on `shard/src/owner/writer.rs` + `shell_gate.py`. |
| 13 | `shard/src/owner/writer.rs` | `home's writer of shards folds every frame's witness after a split, as its replay of home's log does` | **MOVED BACK** | Restored in `aligned-switch.json` on `shard/src/owner/writer.rs` + `shell_gate.py`. |
| 14 | `shard/src/catalog_flush.rs` | `a root of roots folds the witnesses home's log carries and those its group's first frame carries` | **MOVED BACK** | Restored in `aligned-switch.json` on `shard/src/catalog_flush.rs` + `shell_gate.py`. |

### 2.2 `shard-image.json` (12 rules: 8 RESTORED in `1db01892bc`, 4 MOVED BACK)

| # | Prior file | Rule | Classification | Binding / Citation |
| --- | --- | --- | --- | --- |
| 1 | `fold-persisted/src/pages/pages/shards.rs` | `a shard root serves an exact read at v only if it covers no version above v` | **RESTORED** | Restored in `shard-image.json` at `rust/crates/fold-persisted/src/catalog/pages/shards.rs` + `shell_gate.py`. |
| 2 | `fold-persisted/src/pages/pages/shards.rs` | `exact_read_root picks the newest candidate by frontier and position among those serving v` | **RESTORED** | Restored in `shard-image.json` at `rust/crates/fold-persisted/src/catalog/pages/shards.rs`. |
| 3 | `fold-persisted/src/pages/pages.rs` | `an image records its frontier only where it differs from its position, and reads the position otherwise` | **RESTORED** | Restored in `shard-image.json` at `rust/crates/fold-persisted/src/catalog/pages.rs` + `shell_gate.py`. |
| 4 | `fold-persisted/src/pages/pages.rs` | `a catalog's frontier is its image's at the root's own position` | **RESTORED** | Restored in `shard-image.json` at `rust/crates/fold-persisted/src/catalog/pages.rs`. |
| 5 | `fold-persisted/src/pages/pages.rs` | `a catalog records its frontier in its image` | **RESTORED** | Restored in `shard-image.json` at `rust/crates/fold-persisted/src/catalog/pages.rs`. |
| 6 | `format/src/envelope/chained.rs` | `a checkpoint publication writes a frontier only where it differs from its position and refuses one equal to it` | **MOVED** | The XTDB `CheckpointPublish` envelope is deleted (pass B X6-h); the law is restated as `a root publish section writes a frontier only where it differs from its position and refuses one equal to it` in `shard-image.json` at `rust/crates/fold-persisted/src/sections/catalog.rs` (`RootPublish`), with a refusal and a write mutant in `shell_gate.py`. |
| 7 | `tx/src/replay.rs` | `frames_in holds the frames above after and at or below through` | **RESTORED** | Restored in `shard-image.json` at `rust/crates/tx/src/replay.rs`. |
| 8 | `fold-persisted/src/pages/pages/tables.rs` | `image_complete compares versions against the root's frontier` | **RESTORED** | Restored in `shard-image.json` at `rust/crates/fold-persisted/src/catalog/pages/tables.rs` + `shell_gate.py`. |
| 9 | `shard/src/catalog_flush.rs` | `a shard's root records the frontier and position its entry carries` | **MOVED BACK** | Restored in `shard-image.json` on `shard/src/catalog_flush.rs` + `shell_gate.py`. |
| 10 | `shard/src/catalog_flush.rs` | `a shard's flush publishes its root only when its image is complete, as home's flush does` | **MOVED BACK** | Restored in `shard-image.json` on `shard/src/catalog_flush.rs` + `shell_gate.py`. |
| 11 | `shard/src/owner/reads/exact.rs` | `plan_exact plans every shard's part from its read root and its stream above that root's frontier` | **MOVED BACK** | Restored in `shard-image.json` on `shard/src/owner/reads/exact.rs` + `shell_gate.py`. |
| 12 | `shard/src/owner/reads/exact.rs` | `a part's suffix is its streams' frames in (frontier, v]` | **MOVED BACK** | Restored in `shard-image.json` on `shard/src/owner/reads/exact.rs`. |

### 2.3 `lost-own.json` (12 rules: all 12 MOVED BACK)

| # | Prior file | Rule | Classification | Binding / Citation |
| --- | --- | --- | --- | --- |
| 1 | `shard/src/multi/home/own.rs` | `an unresolved lost append at or below a version blocks completeness through it` | **MOVED BACK** | Restored in `lost-own.json` on `shard/src/multi/home/own.rs` + `shell_gate.py`. |
| 2 | `shard/src/multi/home/own.rs` | `a lost append records its versions as lost and its owed batches with them` | **MOVED BACK** | Restored in `lost-own.json` on `shard/src/multi/home/own.rs` + `shell_gate.py`. |
| 3 | `shard/src/multi/home/own.rs` | `the read back starts below the lowest lost version` | **MOVED BACK** | Restored in `lost-own.json` on `shard/src/multi/home/own.rs` + `shell_gate.py`. |
| 4 | `shard/src/multi/home/own.rs` | `a lost frame the read holds is reported landed and an owed one it does not hold is owed again` | **MOVED BACK** | Restored in `lost-own.json` on `shard/src/multi/home/own.rs` + `shell_gate.py`. |
| 5 | `shard/src/multi/home/own.rs` | `a landed frame is forwarded at most once` | **MOVED BACK** | Restored in `lost-own.json` on `shard/src/multi/home/own.rs` + `shell_gate.py`. |
| 6 | `shard/src/multi/home.rs` | `completeness checks the lost appends` | **MOVED BACK** | Restored in `lost-own.json` on `shard/src/multi/home.rs` + `shell_gate.py`. |
| 7 | `shard/src/multi/own/own_log.rs` | `the port resolves a lost append only from a read after taking the database over` | **MOVED BACK** | Restored in `lost-own.json` on `shard/src/multi/own/own_log.rs` + `shell_gate.py`. |
| 8 | `shard/src/multi/own/own_log.rs` | `the writer's reopen resolves a lost append only from a read after taking the database over` | **MOVED BACK** | Restored in `lost-own.json` on `shard/src/multi/own/own_log.rs` + `shell_gate.py`. |
| 9 | `shard/src/multi/own/own_log.rs` | `a failover resolves a lost append only after the takeover and the epoch fence` | **MOVED BACK** | Restored in `lost-own.json` on `shard/src/multi/own/own_log.rs` + `shell_gate.py`. |
| 10 | `shard/src/multi/own/own_log.rs` | `a copied tail past U is refused` | **MOVED BACK** | Restored in `lost-own.json` on `shard/src/multi/own/own_log.rs` + `shell_gate.py`. |
| 11 | `shard/src/multi/own/own_log.rs` | `an adopted copied tail is bounded by U before the receiver applies it` | **MOVED BACK** | Restored in `lost-own.json` on `shard/src/multi/own/own_log.rs` + `shell_gate.py`. |
| 12 | `shard/src/multi/own/own_log.rs` | `a merged copied tail is bounded by U before home's writer applies it` | **MOVED BACK** | Restored in `lost-own.json` on `shard/src/multi/own/own_log.rs` + `shell_gate.py`. |

### 2.4 `own-wake.json` (13 rules: all 13 MOVED BACK)

| # | Prior file | Rule | Classification | Binding / Citation |
| --- | --- | --- | --- | --- |
| 1 | `shard/src/multi/sharded.rs` | `the wake takes each shard database over, then reads its stream by version above the listed root's frontier, with home's global records over the same versions` | **MOVED BACK** | Restored in `own-wake.json` on `shard/src/multi/sharded.rs` + `shell_gate.py`. |
| 2 | `shard/src/multi/sharded.rs` | `the woken writer replays its stream with the global records, and home learns the replayed head` | **MOVED BACK** | Restored in `own-wake.json` on `shard/src/multi/sharded.rs` + `shell_gate.py`. |
| 3 | `shard/src/multi/sharded.rs` | `a woken root above Stream is the own gate's and one at or below it is home's log's` | **MOVED BACK** | Restored in `own-wake.json` on `shard/src/multi/sharded.rs` + `shell_gate.py`. |
| 4 | `shard/src/multi/sharded.rs` | `the wake ends with home's beacon` | **MOVED BACK** | Restored in `own-wake.json` on `shard/src/multi/sharded.rs` + `shell_gate.py`. |
| 5 | `shard/src/multi/sharded.rs` | `an own log is trimmed only after the root of roots listing its root is published` | **MOVED BACK** | Restored in `own-wake.json` on `shard/src/multi/sharded.rs` + `shell_gate.py`. |
| 6 | `shard/src/multi/sharded.rs` | `an own log is trimmed only through a listed root above Stream, below the own gate's replay start` | **MOVED BACK** | Restored in `own-wake.json` on `shard/src/multi/sharded.rs` + `shell_gate.py`. |
| 7 | `shard/src/multi/own/own_log.rs` | `the tail across reads home's log through Stream and the own log above it, by version` | **MOVED BACK** | Restored in `own-wake.json` on `shard/src/multi/own/own_log.rs` + `shell_gate.py`. |
| 8 | `shard/src/multi/writer/adoption.rs` | `a replayed stream applies every global record below a frame before it, then the rest` | **MOVED BACK** | Restored in `own-wake.json` on `shard/src/multi/writer/adoption.rs` + `shell_gate.py`. |
| 9 | `shard/src/multi/writer/adoption.rs` | `a copied adopted tail folds only the giver frames at or below its Place` | **MOVED BACK** | Restored in `own-wake.json` on `shard/src/multi/writer/adoption.rs` + `shell_gate.py`. |
| 10 | `shard/src/multi/home/own.rs` | `resumed_own raises the stream's head to the replayed head` | **MOVED BACK** | Restored in `own-wake.json` on `shard/src/multi/home/own.rs` + `shell_gate.py`. |
| 11 | `shard/src/multi/home.rs` | `a home over a lease resumes above its version and time` | **MOVED BACK** | Restored in `own-wake.json` on `shard/src/multi/home.rs` + `shell_gate.py`. |
| 12 | `shard/src/multi/home.rs` | `a version of the old lease above the stream's head is not complete` | **MOVED BACK** | Restored in `own-wake.json` on `shard/src/multi/home.rs` + `shell_gate.py`. |
| 13 | `shard/src/owner/flush.rs` | `the trim point is the lowest replay start, at most the tail` | **MOVED BACK** | Restored in `own-wake.json` on `shard/src/owner/flush.rs` + `shell_gate.py`. |

### 2.5 Trimmed rules in surviving shells (`d3b8d044b9`) — all 11 MOVED BACK

| Shell | Prior file | Rule | Classification | Binding / Citation |
| --- | --- | --- | --- | --- |
| `funded-clock-range.json` | `session/src/connection/placed_write.rs` | `the anchor chooses only the request's place and the claim is sealed from the evidence alone` | **MOVED BACK** | Restored in `funded-clock-range.json` on `session/src/connection/placed_write.rs` (with `route.anchor` via `placed_route.rs`) + `shell_gate.py`. |
| `funded-clock-range.json` | `resolve/src/resolver/writer_batch.rs` | `an across batch's base is home's part re-cut at the read's version` | **MOVED BACK** | Restored in `funded-clock-range.json` on `resolve/src/resolver/writer_batch.rs` + `shell_gate.py`. |
| `funded-clock-range.json` | `resolve/src/resolver/writer_batch.rs` | `materialization looks an entity up in the base and every other part holding its table, keeping the first found` | **MOVED BACK** | Restored in `funded-clock-range.json` on `resolve/src/resolver/writer_batch.rs` + `shell_gate.py`. |
| `global-stamp.json` | `shard/src/owner/reads/exact.rs` | `an exact image folds a global transaction's table-free effects at its version and the time it took` | **MOVED BACK** | Restored in `global-stamp.json` on `shard/src/owner/reads/exact.rs` + `shell_gate.py`. |
| `global-stamp.json` | `shard/src/owner/writer.rs` | `a live shard writer folds a global transaction's table-free effects at its version and the time it took` | **MOVED BACK** | Restored in `global-stamp.json` on `shard/src/owner/writer.rs` + `shell_gate.py`. |
| `placed-row-keys.json` | `shard/src/owner/writer.rs` | `a DeletePlaced is routed to the place of its row's iid at its locality value` | **MOVED BACK** | Restored in `placed-row-keys.json` on `shard/src/owner/writer.rs` + `shell_gate.py`. |
| `placed-row-keys.json` | `shard/src/owner/writer.rs` | `a placed delete is row work, not home's alone` | **MOVED BACK** | Restored in `placed-row-keys.json` on `shard/src/owner/writer.rs` + `shell_gate.py`. |
| `placed-row-keys.json` | `shard/src/owner/writer.rs` | `a placed delete never gates a grant` | **MOVED BACK** | Restored in `placed-row-keys.json` on `shard/src/owner/writer.rs` + `shell_gate.py`. |
| `window-pending.json` | `shard/src/owner/writer.rs` | `a shard writer judges a write's not_before on its grant's keeper-witnessed lower bound` | **MOVED BACK** | Restored in `window-pending.json` on `shard/src/owner/writer.rs` + `shell_gate.py`. |
| `window-pending.json` | `shard/src/owner/writer.rs` | `a shard writer's window-pending answer releases its versions and writes no frame` | **MOVED BACK** | Restored in `window-pending.json` on `shard/src/owner/writer.rs` + `shell_gate.py`. |
| `window-pending.json` | `shard/src/owner/writer/cross.rs` | `a cross-shard coordinator judges a write's not_before on its grant's keeper-witnessed lower bound and answers window-pending without a frame` | **MOVED BACK** | Restored in `window-pending.json` on `shard/src/owner/writer/cross.rs` + `shell_gate.py`. |

## 3. New shell `shard-clock.json` (shard-restore follow-up, SHARD design review 2026-12-07)

This shell adds two laws and drops none. When `d3b8d044b9` was restored, `sharded.rs::shard_granted` came back judging a workload grant's expiry on `self.options.wall.now()`. A core decision must never read a wall clock, so the expiry is now judged on the keepers' witnessed time.

| Shell | File | Rule | Kind | Mutants (`shell_gate.py`) |
| --- | --- | --- | --- | --- |
| `shard-clock.json` | `shard/src/**/*.rs` | `no shard decision reads a wall clock` | forbid `wall.now(` / `options.wall` | reintroduces `self.options.wall.now()` |
| `shard-clock.json` | `shard/src/multi/sharded.rs` | `a shard grant is refused once the keepers' witnessed upper bound reaches its expiry` | require | wall clock, witnessed `lower()`, strict `>` |

## 4. `own-wake.json`: a copied frame never drops a record (SHARD design ruling, 2026-12-08)

The rule `a copied frame never drops a record` binds `copied_frame` in `rust/crates/tx/src/log_entry.rs` to the shared continuing-entry encoder, which only admits a shard operation alone or a Beacon with sections that contain no shard operation.
The copy boundary reports a mixed entry as `rtdb.shard/copied-frame-ambiguous`.
The `shell_gate.py` test `test_a_copied_frame_never_drops_a_record` kills mutants that bypass the encoder, bypass either admission guard, discard the record, drop the refusal or alter its diagnostic name or kind.

## SHARD-v2 §5.1 R56: scoped from the first `Place` (lane r56-core-6, 2026-12-11)

The orchestrator's ruling with finish-rtdb deletes the unscoped mode of a placed database, the `ScopeSwitch` stages, the `switch-scope` verb and the operator's backfill. A database never placed registers nothing (§9's N = 1 bytes); its first split's `Prepare` turns registration on for good, home's registration scan registers its files and staged parts, and only then the first `Place` appends, which scopes the database. `scope-backfill.json` is renamed `first-split.json` and rebound to that scan.

| Shell | Prior file | Rule | Classification | Binding / Citation |
| --- | --- | --- | --- | --- |
| `scope-backfill.json` | `shard/src/multi/writer/scope_jobs.rs` | `a scan with no staging ground is not durable where the owner holds staged parts, and is where it holds none` | **MOVED** | `first-split.json`, `a scan with no staging ground is refused where home holds staged parts`, on `shard/src/multi/writer/first_split.rs` + `shell_gate.py` mutants. |
| `scope-backfill.json` | `shard/src/multi/writer/scope_jobs.rs` | `the scan covers every open staged part of the owner's staging root after its files` | **MOVED** | `first-split.json`, `the scan covers every open staged part of home's staging root after its files` + mutant. |
| `scope-backfill.json` | `shard/src/multi/writer/scope_jobs.rs` | `a staged part whose unit an erase froze is deferred, never counted covered` | **GONE BY DESIGN** | No erase plans a scoped `Xact` before the first `Place`, so no freeze stands while the scan runs; a refusal fails the scan and the `Place` does not append. |
| `scope-backfill.json` | `shard/src/multi/writer/scope_jobs.rs` | `a staged part registers only the pairs its owner has not marked, at the cells it owns` | **MOVED** | `first-split.json`, `the scan registers only the pairs home has not marked, once per place` + mutants (home owns every cell before the first `Place`). |
| `scope-backfill.json` | `shard/src/multi/plane.rs` | `a scan reads the owner's staged parts through the writer's staging ground` | **MOVED** | The split's own staging ground (`Sharded::staging`), bound by `first-split.json` `home flushes every row below the Prepare ...` and `a scan with no staging ground is refused ...`. |
| `scope-backfill.json` | `cell/src/due_runner/scope_ground.rs` | `home's scan waits while another owner's scan due is still armed in the pool's registers` | **GONE BY DESIGN** | Only home scans, once, before its first `Place`; no other owner owes a scan. |
| `scope-backfill.json` | `cell/src/due_runner/scope_ground.rs` | `a sidecar is built only for the catalog the database's writer takes derived publications into: home's` | **GONE BY DESIGN** | No file predates the fingerprint sets (hard cutover): every flush and compaction writes its set (`erasure-removal.json`, `owner-catalog-maintenance.json`). |
| `scope-backfill.json` | `cell/src/due_runner/scope_ground.rs` | `a sidecar is built only for a file that carries no fingerprint set` | **GONE BY DESIGN** | As above. |
| `scope-backfill.json` | `cell/src/due_runner/scope_ground.rs` | `the scan lists the head's live files in one total order and resumes strictly after the last it read` | **MOVED** | `first-split.json`, `the files are listed in one total order by table oid and data key, strictly after the last read`, on `HomeFiles` + mutants. |
| `scope-backfill.json` | `cell/src/due_runner/scope_ground.rs` | `a file's rows are read as placed or unplaced by its table's placement at the scanned head` | **MOVED** | `first-split.json`, same law, on `shard/src/multi/writer/first_split.rs` + mutant. |
| `scope-backfill.json` | `cell/src/due_runner/node_executor.rs` | `a scan's sidecars are planned before it reads any file and published only once the job returned` | **GONE BY DESIGN** | No sidecar is backfilled (see above). |
| `scope-backfill.json` | `shard/src/multi/writer/scope_jobs.rs` | `the operator's switch-over appends Registering only from the gate, and a repeated call appends nothing` | **GONE BY DESIGN** | The verb and `ScopeSwitch` are deleted; registration starts at the first `Prepare` (`first-split.json`, `the first Prepare turns registration on and the first Place scopes the database`). |
| `scope-backfill.json` | `shard/src/multi/writer/scope_jobs.rs` | `only home switches the database over, never another shard` | **MOVED** | `first-split.json`, `the scan runs only at home, between the first Prepare and the first Place` + mutants. |
| `scope-backfill.json` | `cell/src/lifecycle/seats.rs` | `the switch-over reports the owners whose scan due is still armed until home appended Scoped` | **GONE BY DESIGN** | The verb is deleted. |
| `scope-backfill.json` | `cell/src/lifecycle/seats.rs` | `the switch-over is scoped only once home folded Scoped` | **MOVED** | `first-split.json`, `a database registers from its first Prepare and scopes its erases from its first Place, never before` + mutant. |
| `scope-backfill.json` | `cell/src/control.rs`, `cell/src/lifecycle/desk.rs` | `the operator's switch-over is admitted by the lifecycle desk under the operator's receipt key, never run outside it` | **GONE BY DESIGN** | The verb is deleted; request tag 20 is retired. |
| `scope-backfill.json` | `cell/src/control.rs`, `cell/src/lifecycle/desk.rs` | `a switch-over request is fingerprinted by its database` | **GONE BY DESIGN** | As above. |
| `scoped-erase.json` | `shard/src/multi/writer/scope_jobs.rs` | `the scan registers only the pairs this owner has not marked and only at cells it owns` | **MOVED** | `first-split.json`, `the scan registers only the pairs home has not marked, once per place` + mutants. |
| `scoped-erase.json` | `shard/src/multi/writer/scope_jobs.rs` | `a file whose unit an erase froze is deferred to the next pass, never published as covered` | **GONE BY DESIGN** | No freeze stands before the first `Place` (see above). |
| `scoped-erase.json` | `shard/src/multi/writer/scope_jobs.rs` | `a file's sidecar is published only after its pairs are registered` | **GONE BY DESIGN** | No sidecar is backfilled. |
| `scoped-erase.json` | `shard/src/multi/writer/scope_jobs.rs` | `home appends Scoped only once its own scan is complete and every shard's is` | **MOVED** | `first-split.json`, `the first Place of a database never appends before its registration scan completes` (in-process and seated splits) + mutants. |
| `scoped-erase.json` | `shard/src/multi/writer/scope_jobs.rs` | `a scan fired before the database registers units waits for its switch, and runs nothing` | **MOVED** | `first-split.json`, `the scan runs only at home, between the first Prepare and the first Place` + mutants. |
| `scoped-erase.json` | `shard/src/owner/writer.rs` | `the switch-over arms the scan of every owner before it appends Registering, so a writer that stops in between arms them again` | **MOVED** | `first-split.json`, `each batch the scan registers is one durable FirstSplitScan record, so its progress survives a crash` and `the first Place ... never appends before ...`: a split interrupted mid-scan is run again and scans again. |
| `scoped-erase.json` | `shard/src/multi/writer/scope_jobs.rs` | `a scan is armed for every owner of the database, home and each shard that owns a place, and for no other` | **GONE BY DESIGN** | Only home scans, once. |
| `erasure-removal.json` | `fold-persisted/src/catalog/publish.rs` | `a unit set sidecar is admitted over a file an erase has reached, being a superset of what remains (K11)` | **GONE BY DESIGN** | No file predates the sets, so no sidecar is derived; replaced by `a unit set is written with its file, never added to a live file by a derived publication (K11)` on `publish_record.rs` + mutants. |

Rebound in place (same law, new code): `scope-remote.json` (`run_scope_job(due.job, &jobs)`), `shard-placement.json` (the `Place` fold also scopes), `shard-records.json` (the `Prepare` fold also turns registration on), `shard-seat.json` (the first split's scan between `prepare_own` and `split_remote`), `staged-sharded.json` (`registration_effects`, `is_first_split_scan`), `scoped-erase.json` K12 (a member never placed resolves nothing).

## SHARD-v2 §5.1 R56: the anchor table is a page the root names (lane r56-core-6c, 2026-12-11)

A shard's anchor table leaves the placement snapshot (`ShardPlacementSnapshot.anchors = 17` is reserved) for one catalog page the top page names, written from the live rows whenever they changed and restored at install.
The post-purge compaction writes the owner's next root before it answers wherever the owner's current root names an older row of a purged unit, so no file rewrite of retained versions and no `RetainedScopes` ground remain.

| Shell | Prior file | Rule | Classification | Binding / Citation |
| --- | --- | --- | --- | --- |
| `anchor-table-compaction.json` | `fold-persisted/src/catalog/anchor_table.rs` | `a K11 rewrite maps each purged unit's row, whatever it held, to its tombstone, so no older place list of it remains` | **MOVED** | `anchor-table-compaction.json`, `a root names a new anchor-table page only where the head's rows changed, and none where it anchors no unit` and `a compaction is answered only once the owner's current root holds no older anchor row of a purged unit: the owner writes its root first` [home], [seat], on `catalog/pages/root.rs`, `shard/src/multi/sharded.rs`, `shard/src/multi/remote/seated.rs` + mutants. |
| `anchor-table-compaction.json` | `fold-persisted/src/catalog/anchor_table.rs` | `an anchor-table file's exact set is keyed by each anchored unit's digest` | **GONE BY DESIGN** | The owner reads the page its current root names, held in memory since install or flush (`ShardWriter::root_holds_purged_rows`); no Bloom filter or exact set has a reader. |
| `anchor-table-compaction.json` | `fold-persisted/src/catalog/anchor_table.rs` | `the rewrite reads the Bloom filter first and the exact set only on a hit, and a set that does not confirm the hit rewrites nothing` | **GONE BY DESIGN** | As above; an owner whose page holds no purged unit writes nothing (`an owner's current root owes the compaction while the anchor table it names holds a purged unit's row other than its tombstone` + mutants). |
| `anchor-table-compaction.json` | `fold-persisted/src/catalog/anchor_table.rs` | `a true hit is written as a new file, never over the old one` | **MOVED** | A root never rewrites a page: each root names a new page under a fresh name, and the older one retires with its root (`a root reaches its anchor-table page, which is collected only once no retained root names it` on `catalog/pages/read.rs` + mutant). |
| `scoped-erase.json` | `shard/src/multi/writer/scope_jobs.rs` | `every retained version of the anchor table is rewritten to the tombstones, whether or not the live row had work` | **MOVED** | `anchor-table-compaction.json`, `a compaction is answered only once the owner's current root holds no older anchor row of a purged unit: the owner writes its root first` [home], [seat]: the check runs on every compaction, whatever the live row did. |
| `scoped-erase.json` | `fold-persisted/src/history/unit_scope.rs` | `a retained version of the anchor table is rewritten to the tombstone of each purged unit` | **MOVED** | `anchor-table-compaction.json`, `a root records its head's anchor table on a page of its own whenever it records the head` and `an install restores the head's anchors from the anchor-table page its root names` + mutants: a root's page is written from the compacted live rows. |

Rebound in place (same law, new code): `first-split.json` (the node's and each seat's scoped-erase jobs, now over the ledger receipts alone in `due_runner/node_executor.rs` and `shard_node.rs`: no node ground is installed), `scope-remote.json` [delivery] (`deliver_scope` takes the seat's flush).

## Raised history floor at a tied time (R70)

| Shell | Path | Law | Disposition | Enforcing rule and mutant |
| --- | --- | --- | --- | --- |
| `view-cache.json` | `fold-persisted/src/read.rs` | The index read applies the captured head history floor | **MOVED** | The same rule requires both floor checks before applying the time floor to the snapshot. Its dropped-witness mutant and the version predicate mutant in `floor-reads.json` keep the time floor and the inclusive version bound mounted. |
| `view-cache.json`, `floor-reads.json` | `fold-persisted/src/read.rs`, `fold-persisted/src/read/capture.rs` | Read admissions enforce the folded version floor | **MOVED** | The read and staged witnesses require `check_single_log_floor`; its witness checks the placement guard and the call into the version predicate. The existing placed admission witnesses in `floor-reads.json` gate the global cut. Each witness retains its dropped-witness mutant. |

## Ranked continuation coordinate (R70)

| Law | Disposition | Binding and mutants |
| --- | --- | --- |
| A signed text or vector continuation compares the valid start before physical row identity, and replay checks the original logical slice. | MOVED | `answer-guard` compares `(valid_from, version, ordinal)`. Its mutants move the valid start behind the physical coordinate, move the ordinal ahead of the version, and omit the replay valid start. |

## Raised version through birth (R70)

| Law | Disposition | Binding and mutant |
| --- | --- | --- |
| A child carries inherited state and starts its database-local registers fresh. | MOVED | `fold-subfolds` still binds the entire birth assembly and also requires the raised floor in inherited retention. The mutant drops the inherited raised floor while keeping the rest of the initializer. |

## Grouped residue coordinate (R70)

| Law | Disposition | Binding and mutants |
| --- | --- | --- |
| A grouped history compacts only groups below the floor. | MOVED | `expiry-folded-total` ends the compaction range before the first version at the floor and retains the inclusive-end mutant. |
| A grouped prefix reads admissions only through its pinned cut. | MOVED | `expiry-folded-total` binds the time and version comparison and the independent valid-time boundary. Mutants remove the cut, compare only its time, and make the valid end inclusive. |
| A fork inherits only the grouped residues through its selected cut and starts its local registers fresh. | MOVED | `expiry-folded-total` and `fold-subfolds` bind the exact cut passed into the birth fold. The unconditional inheritance mutant still fails. |

## Version-bearing row, erase and carry coordinates (R70)

| Shell | Rebound law | Disposition | Binding and mutants |
| --- | --- | --- | --- |
| `captured-erasure` | Historical epoch admission, coordinate masking and tombstones, bounded whole erases, exact erase slots, ledger-page fields, and page puncture | MOVED | The same rules bind the complete coordinate through capture, storage and rewrite. Mutants remove mask checks, ignore the coordinate or ordinal, drop the version at a tie, and substitute unbounded erases or slots. |
| `erased-units` | Ledger reads mask and close units, and only the reading database's own ledger resolves obligations | MOVED | The read records versioned feed boundaries. The same own and inherited merge checks bind separate boundary and obligation transfers. |
| `predicate-erasure` | Ledger reads preserve whole and exact subjects, and a later mask may invalidate work under an earlier one | MOVED | The recorded subject version and complete admission coordinate join the existing checks. Mutants remove whole subjects or treat any held mask as sufficient. |
| `page-values`, `text-statistics-epoch` | Patched blocks select the full row coordinate; text correction and republish retire only the covered versions | MOVED | Both paths carry the transaction version through their existing checks. Mutants omit the event coordinate or a selective mask. |
| `answer-guard`, `derived-read-footprint`, `cell-partials` | Totals respect cleared membership and owner scope, admit a carry once at its committing cut, and seed clocks from the pinned cut | MOVED | Settlement version enters the dedup key, exact lookup and cut bound. Mutants drop the count, deduplication or ownership check, or substitute another boundary. |
| `expiry-folded-total`, `kept-total-erasure` | Expiry source and authentication, carry subtraction, grouped predecessor admission and scoped floor compaction | MOVED | Rules compare the settlement and source versions and keep the independent valid-time and expiry bounds. Mutants drop authentication, widen predecessor selection, or include the history floor in compaction. |
| `fold-subfolds`, `expiry-folded-total` | A fork inherits only the selected carry prefix while allocating its own registers | MOVED | The whole assembly applies the selected time and version to both carry folds. The unconditional grouped carry and missing inherited floor mutants remain mounted. |
| `kept-settlement` | Exactly-once settlements under the authorised owner and row, with durable floor compaction | MOVED | Version enters the source identity and settlement record. Mutants drop the ledger write, change the mask selection, and drop or retain entries on the wrong side of the floor. |
| `text-partials`, `text-statistics-epoch` | Owner partials persist separately from sets and retain the sampled values across reopen | MOVED | The same snapshot fields carry the positioned source format. The existing controls remove partial persistence and omit the authenticated checkpoint payload. |

| Shell | Rebound law | Disposition | Binding and mutants |
| --- | --- | --- | --- |
| `text-partials`, `text-statistics-epoch` | Owner and single-log lineage corrections reflect the same admitted prefix as their census fold | MOVED | Both correction paths record the applying control version. The original owner, replay, and evidence omission mutants remain mounted. |
| `fold-subfolds` | A fork keeps shared state through its exact cut and starts its own deadline and settlement registers fresh | MOVED | Reflected prefixes count as shared state at their receiving cut. The existing fork assembly mutants stay, and new mutants remove the cut or exclude its final reflection. |

| Shell | Rebound law | Disposition | Binding and mutants |
| --- | --- | --- | --- |
| `erased-units` | Each ledger contributes masks and closures, while only this database's own ledger resolves its obligation | MOVED | The common merge now preserves the issuer of each boundary. The original dropped-closure and dropped-own-resolution controls remain. |
| `version-time` | Exact repair and text epoch admission read only the ordered erasure cut | MOVED | Both paths project the issuer position through the receiving history. Mutants remove the position from a repair or use the issuer's numeric version without projecting it. |
| `change-feed` | The routed page frontier bounds image materialization on all owner parts | MOVED | The same frontier reaches each owner with the shared line clock and order. The existing dropped-frontier mutant remains. |

| Shell | Rebound law | Disposition | Binding and mutants |
| --- | --- | --- | --- |
| `terminal-successor` | Persist the child's birth before indexing it, and distinguish a different birth from a missing child manifest | MOVED | The child edit binds the entire parent record, including the inherited source cut. New mutants omit link publication or collapse a missing manifest into a different birth. |
| `fold-subfolds` | Fork carries shared state through the selected cut while starting local subfolds fresh | MOVED | The ancestor prefix records the selected version. The checkpoint substitution mutant and existing fork assembly mutants are mounted. |
| `segment-unit-filter` | Share one exact page search by physical view and check section evidence even when its data is clean | MOVED | The cache includes the authenticated source cut. Controls omit the cut, substitute a data key for a metadata key, skip section evidence, or defeat sharing. |
| `held-image-erasure` | Patch held copies using the file's hold and image-generation selectors | MOVED | The attachment selection extends the authenticated version prefix mask. The control drops the added held sources. |
| `answer-guard` | Retire the matched held-answer evidence before settling the purge | MOVED | The authenticated answer's cut selects its common prefix. Controls skip the purge or substitute the issuer line for the answer's line. |
| `page-successors` | Reuse a resolved leaf, retain independent section and artefact checks, and audit raw and overlaid views | MOVED | Bind each shared view to the same source cut before patch reuse or content audit. The original leaf, derived-object and overlay controls remain. |
| `held-across-owners` | Judge a placed record through its authenticated manifest and never judge an individual part | MOVED | The decoded storage address authenticates either manifest or whole held evidence before judgement. Existing manifest and part controls remain. |

## Placement drain (R87 step 1, §2.10.1–§2.10-E)

| Existing law | Disposition | Binding |
| --- | --- | --- |
| A20 for topology records | MOVED | `placement-drain` binds versionless participant intake and Home's copy wait for Place and Stream. |
| A20 for other gating records and R60 M2 | MOVED | `xact-hold` and `shard-loss` retain the global decision wait and loss exemptions. `placement-drain` binds the pre-version withdrawal. |
| V1-H and V6′ | MOVED | `placement-drain` binds Home in the drain and settlement of the armed version. The Home appender still defers a versioned frame over older outstanding Home versions. |
| SPAN placement exclusion | MOVED | The SPAN check now reads live drains, including those with no version. |
| K5 owner coverage | MOVED | `scoped-erase` retains owner coverage and binds the live topology drain. Ticket admission will narrow the wait. |

## Scoped erase tickets (R87 step 1, §2.10-E)

| Existing law | Disposition | Binding |
| --- | --- | --- |
| A20-P intake | MOVED | Requested arms share their sequence source with erase tickets and test AC before draining. An admitted drain still completes independently of later reservation growth. |
| T2 and T4 | MOVED | AskEraseTurn answers a repeated independent key out of its own memo. The range-grant call chain is separate. |
| E1, E5, E9, E11 and E13 | Added | `erase-run-joins`, `erase-park-fifo`, `ticket-lapse` and `turn-budget-survives-park` bind the Home ticket transitions. |
| E.14 | Added | `split-arms-before-rest` binds shared FIFO admission before lane rest and the writer's continuation. |
| SHARD-v2 §2 and §5.1, R4, R28, R59 and R60 P1 | MOVED by R87 E.14 | `receiver-placed`, `first-split`, `db-references`, `shard-runtime`, `shard-kept-totals`, `shard-seat`, `shard-remote-run`, `r88-split-seat` and `escrow-fold-split-before-place` follow the admitted handoff. The existing scan, merge retirement, park, loss and tenancy bindings follow the same record sites. |

## Scoped erase allocation (R87 step 1, §2.10-E)

| Existing law | Disposition | Binding |
| --- | --- | --- |
| K4, K12 and R97 | MOVED | The client and K12 share the turn loop, preserving the issuer ledger anchors and attempt-keyed freeze and clear. |
| K5, A20-P, m-b, m-c and SPAN | MOVED | Erase allocation binds the current ticket, grown reservation, freeze age and owner coverage. Ticketless Xacts still refuse on a conflicting drain. SPAN reads Draining and Armed. |
| HC1, HC2, SL′ and R79 | Kept | The existing Control slot and encoded ScopedGrant still carry the write-ahead scope. |
| X1–X10, V1-H and V5′ | Kept | The ticketed freeze is framed before the erase, the hold check remains after durable Control, and turns consume no version. |
| K6–K13, exact attempts, carried clears and SJ2 | Kept | Existing predecessor and carry predicates still control closure and clear. |
| Owner keeper window | MOVED | `window-pending` follows the bounds read by the common Xact allocation. |
| V9′, T1, T2 and T4 | Partial | Unknown tickets re-enter as asks and deferred grant outcomes keep the keyed reply. Registration release for ranges whose replies were lost still needs its own binding. |
| Never-placed N = 1 | Kept | Erase turns are entered only where the placement state scopes erasure. No durable descriptor changes. |

| Existing law | Disposition | Binding |
| --- | --- | --- |
| E1 coordinator joins | MOVED | `erase-run-joins` adds the in-process and seated ingress bindings to the existing one-ticket control. Equivalent authority and body are required for fanout of the leader's receipt. |
| Framed cross-owner attempt and definitive refusal | MOVED | The attempt body and refusal submission live in `multi/writer/cross_attempt.rs`. The bound verdict, hold timeout, scoped closure, predecessor and X7 recovery checks follow that body. No new owner-area allowance is added. |

| Existing law | Disposition | Binding |
| --- | --- | --- |
| E3, E6 and E7 snapshot identity and retry | MOVED | The attempt and its time stay with the snapshot for a stale allocation. Refreeze and parking invalidate the snapshot, and exact freeze refusal takes a new attempt. |

### R87 C.11 D4 scope mail cutover

MOVED: The R56 owner and epoch checks move from mail routing to the current owner stream's fenced writes and passive settlement.
MOVED: The one-job identity, retry and purge laws move from mail queues to owner-keyed durable dues, the seat timer and the current listing check.
MOVED: The scoped-erase coordinator and issuer arming bindings move to the owner fold, adoption and seat open. The receipt re-arm and witnessed freeze bound remain in force.
LOST under D4: Mail-only RPC authorization, message decoding, retries, bounded response caches and report consumption. The hard cutover retires that protocol.

## Erase-record retirement (Child-only units rev 2 §2.4, SHARD-v2 §5)

REDESIGNED: `retirement-gate` requires the existing `family-subjects`, `placed-family-member-point` and `unit-binding-retirement` laws whenever it is checked.
The gate binds the private authority, the readiness call and both producer declarations in `EnabledRetirement::authorize`, both typed setters, and the typed eligibility check.
Mutation controls drop each producer, skip readiness, bypass the checked authority and remove or break each required shell.
The existing readiness checks at configuration decode, domain assembly and database open remain bound.

### CU1 lineage attachment

| Law | Disposition | Binding |
| --- | --- | --- |
| LW admission and atomic replacement | New | `unit-lineage-attach` binds the common descendant witness, closure, create-only subject record, Adopt cleanup, and the anchor owner's replay verdict. |
| LW scan after an attachment becomes a binding | Strengthened | Family pages read both relations at one retained member cut and merge them with the same exclusive keyset under the current mask. |
| AD1 and AD2 | Moved | The existing mint, frontier and exact-point checks carry a route witness, and both backends use the common probe result and complete-batch checks. |
| PO-1 | Updated | The shared TxBatch descriptor advances for lineage attachment on both single-owner and placed databases. |

### Dated binding cutover (coordinator O6)

| Law | Disposition | Binding |
| --- | --- | --- |
| The unit binding codec admits undated RTDBIND1 bytes and untagged receipts | **GONE BY DESIGN** | Coordinator O6 removes undated binding units so every binding has a provable mint time. AD1 now binds dated-only wire, receipt and replay admission, including both descendant witness routes. |
| An undated proposal is refused at the ordered horizon | Moved | The checked RTDBIND2 decoder refuses undated references before any intent, retirement policy or probe is interpreted. The ordered horizon still refuses stale dated proposals. |
| Creation can skip the mint witness on an undated unit | **GONE BY DESIGN** | Coordinator O6 makes mint time mandatory. Embedded and hosted creation require a lower time witness independently of the horizon. |
| A plain Put refuses both bound-unit formats | Moved | RTDBIND2 remains the reserved binding format for plain Put admission. RTDBIND1 is no longer a binding format under O6. |
| Placed Publish admits the adopted request before dispatch | Moved | The control follows the admitted request through the intervening Home counter lookup. |

## Parked R130 erasure retirement

For every row below, the authority is the RTDB owner's 2026-12-12 freeze on new N > 1 features (`cell-scale/audit-16/PLAN.md:30`, RTDB owner ruling) and SHARD's seam review (`seam-review.md` §3, R130 deletion, and required change C3).
The seven staging commits supplied no production callers, persisted entry points or deployed format.
Bijection S3 still calls for a durable raise-only lineage declaration inherited at fork and declared-loss successor birth (`cell-scale/audit-16/PLAN.md`, S3).
The SWB1–SWB2 rows retire the staged helper and its checks.

| Former binding | Law | Disposition | Reason |
| --- | --- | --- | --- |
| `minmint-compacted` (MM1–MM2) | minimum mint comes from persisted exact erase marks | **GONE BY DESIGN** | Exact-mask mint compaction was staged only for closure-page replay windows. |
| `minmint-compacted` (MM1–MM2) | every decision floor precedes the earliest mark and is covered by the lineage lower bound | **GONE BY DESIGN** | Exact-mask mint compaction was staged only for closure-page replay windows. |
| `page-exempt-birth-cut` (MM3) | the origin replay window includes the mint version | **GONE BY DESIGN** | The page-specific mint exemption and birth-cut projection are deleted. |
| `page-exempt-birth-cut` (MM3) | the page's mint bound never narrows an ancestor-line window | **GONE BY DESIGN** | The page-specific mint exemption and birth-cut projection are deleted. |
| `page-residue-covers-subtree` (RS-P/W1) | every member of the holder's subtree must clear the page | **GONE BY DESIGN** | Retirement publishes no page residue for a member or its subtree. |
| `page-residue-covers-subtree` (RS-P/W1) | descendant windows end at their authenticated census heads | **GONE BY DESIGN** | Retirement publishes no page residue for a member or its subtree. |
| `page-residue-covers-subtree` (RS-P/W1) | every ancestral projection clamps to the intervening birth cut | **GONE BY DESIGN** | Retirement publishes no page residue for a member or its subtree. |
| `page-content-address` (RN1) | immutable retirement evidence is verified by type and content on read | **GONE BY DESIGN** | Closure pages, censuses and their separate digest-set namespace are deleted. |
| `page-content-address` (RN1) | the unit root is written at the retirement namespace for the origin partition | **GONE BY DESIGN** | Closure pages, censuses and their separate digest-set namespace are deleted. |
| `page-content-address` (RN1) | retirement digest sets survive erasure selector removal | **GONE BY DESIGN** | Closure pages, censuses and their separate digest-set namespace are deleted. |
| `page-gc` (PAGE-GC) | page release requires committed origin retirement and no holders | **GONE BY DESIGN** | There is no closure-page holder roster to release or edit. |
| `page-gc` (PAGE-GC) | a released page cannot acquire another reference holder | **GONE BY DESIGN** | There is no closure-page holder roster to release or edit. |
| `page-gc` (PAGE-GC) | a roster edit replaces only the observed revision | **GONE BY DESIGN** | There is no closure-page holder roster to release or edit. |
| `stale-work-bound` (SWB1–SWB2) | lowering a declared bound is a typed refusal | **GONE BY DESIGN** | The staged value helper had no registry field, control caller or birth binding. |
| `stale-work-bound` (SWB1–SWB2) | birth takes the maximum of the inherited and declared bounds | **GONE BY DESIGN** | The staged value helper had no registry field, control caller or birth binding. |
| `stale-work-bound` (SWB3) | the deadline uses the bound recorded at retirement decision | **GONE BY DESIGN** | The staged plain-unit fence horizon is deleted. |
| `stale-work-bound` (SWB3) | elapsed time starts at the decision and uses the witnessed lower bound | **GONE BY DESIGN** | The staged plain-unit fence horizon is deleted. |
| `stale-work-bound` (SWB3) | an undeclared bound does not release a plain-unit fence | **GONE BY DESIGN** | The staged plain-unit fence horizon is deleted. |
| `retired-after-publication` (RN-H1) | both granted and publishing instances constrain retirement | **GONE BY DESIGN** | The staged retirement predicate is deleted. |
| `retired-after-publication` (RN-H1) | the family slot blocks inclusive positions and incomparable issuers | **GONE BY DESIGN** | The staged retirement predicate is deleted. |
| `page-hand-down` (COVER-P) | hand-down starts strictly below the retiring issuer or holder | **GONE BY DESIGN** | Retirement performs no closure-page hand-down. |
| `page-hand-down` (COVER-P) | only a live covering ref skips the subtree of a candidate | **GONE BY DESIGN** | Retirement performs no closure-page hand-down. |
| `page-hand-down` (COVER-P) | hand-down enumerates the current family against the original windows | **GONE BY DESIGN** | Retirement performs no closure-page hand-down. |
| R130 §1.2 | A closure page binds the origin partition, retired interval, exact unit set, mint lower bound, closing cut and census | **GONE BY DESIGN** | Closure pages have no production writer or reader. |
| W1 / PageCover | Every unit’s replayable frames are contained in the page’s per-line windows | **GONE BY DESIGN** | The closure-page replay-window proof task is retired. |
| W1 / PageCover | The ancestor window ends at the origin's birth cut projected onto the ancestor's line | **GONE BY DESIGN** | The birth projection was specific to closure-page replay. |
| PAGE-GC | One family roster records durable page-ref holders by member and partition with the origin's retirement state | **GONE BY DESIGN** | Retirement has no page refs or roster. |
| PAGE-GC | A holder leaves the roster after its ref retires, and origin retirement is marked after the head commits | **GONE BY DESIGN** | The page-ref and origin settlement transitions are deleted with the roster. |
| COVER-P / PageCover | Each hand-down publication precedes a fresh family enumeration before the final swap | **GONE BY DESIGN** | The staged hand-down cutover obligation is retired. |
| SWB1 / R130 registry cutover | A raise is durable in the lineage registry before acknowledgement | **GONE BY DESIGN** | The R130 registry cutover obligation is retired. S3 still needs the durable declaration and its raise rule. |
| RN-H1 / R130 retirement swap | The family slot check is ordered against the retirement swap | **GONE BY DESIGN** | The proof task belonged to the staged retirement predicate. |

## Governed live pending dues

| Law | Binding and rejected mutation |
| --- | --- |
| R78 owner, row range and coordinate isolation | `pending-dues-scope` keeps owner-limited opens, owner-root binding for raw continuations, coordinate filtering for fired and suspended slots, and the authority-bound watermark. Its controls reject scanning other owners and ignoring coordinate or selection bindings. |
| R12 holder identity and durable firing | `shard-slots-move` follows the holder check into the captured pending page. `fired-row-dues` retains its durable firing and handoff laws and checks the owner image and admitted scope used for disclosure. |
| Raw deadline discovery and watch authority | `fired-row-dues` binds armed and fired pages, pool-watch polls and WatchSession pool feeds to the unrestricted scope check before cursor or feed I/O. It rejects bypasses and signed due delivery on the per-database subscription. |
| Unrestricted deadline holders | `fired-row-dues` requires masked liveness at HOME and permits a shard custodian to supply its unrestricted due from the pending slot. Its controls reject bypassing HOME liveness, requiring a visibility declaration at HOME, and forcing the shard custodian through the HOME check. |
| Authorized deadline frontier | `pending-dues-scope` rejects collecting fired or suspended dues before row visibility, using an address outside the disclosed page as the watermark, binding to a raw data position in place of its mask, and signing traversal rows. |
| Opaque continuation and watermark | `history-evidence-requests` and `pending-dues-scope` require authenticated opening against the admitted selection, cell, pool and capture. The targeted mutations reject plaintext decode and plaintext emission. |
| R83 maximal paging addresses | `resumable-tokens` includes the authenticated envelope and its discriminator in both ingress ceilings. Its mutations reject a short limit and omitted envelope overhead. |

## Publish receipt precedence

| Law | Disposition | Binding |
| --- | --- | --- |
| Publish must pass its fresh writer binding before reading its receipt | **GONE BY DESIGN** | pc-d11 F1 permits only identity and serving prerequisites before classification. |
| R60 Publish receipt replay before fresh order | **MOVED** | staged-publication and reservation-order require replay after accepted-prefix refresh and before scope, grant, epoch and turn checks. The controls reject promoting fresh gates above the lookup and dropping the indeterminate effect. |
| P11 support for a ticket or a conflict grant request | **MOVED** | reservation-order binds both request forms to the queued turn requirement. staged-publication requires the mounted-policy check on the vacant path. |
| Hosted scope and terminal part admission | **MOVED** | staged-publication binds the requested epoch to fresh order, the current serving scope to disclosure, and the bounded terminal part to both verbs. |
| R56 K7 and K8 masking before acknowledgement | **MOVED** | staged-sharded requires the same masking work for first settlement and replay through the indeterminate error projection. |

## K11 family-head proof preparation

| Law | Binding and rejected mutation |
| --- | --- |
| Family visibility and original outcome | `FamilyHead.tla` requires both create-only preparations and one quorum-selected journal. The case family rejects competing store pointers as a visibility condition, stale store or leadership reads, escrow replacement of live authority and voter identity reuse. |
| Closed-set purge and held custody | The same journal orders the overlapping pin, exact authorization, freeze and terminal certificate. The cases reject bypassing the forced boundary, omitting a proof page or attachment, accepting an unopened rewrite, and admitting an eligible dirty restore without proof invalidation or refusing it at freeze. |
| Recovery shipping | The proof covers all admitted destinations through their exact terminal write outcomes and four destruction facts. The late-destination control rejects a certificate while a copy could still establish an unregistered destination. |
| Deployment | The model is written for E2 and E4. Existing strict D1, R97 and positional purge law bindings remain active until their owning cutovers. |
| K11 staged family-head protocol | `family-head` binds witness-first reads, the scope and digest check, both preparations before the CAS, and recovery of the original journal revision. Controls remove the second preparation, take the selected digest from a region, skip digest verification, or substitute the live tip for the original winner. |
| K11 exact view inspection | **MOVED** within `page-successors` to the shared file-content reader and both callers. Source scope and physical view still key routed matches, and the audit reads exact pages through the footer on metadata key loss. Controls remove the unrouted audit, treat every fault as puncture, drop examined pages from accounting, or lose source scope in the planner cache. |
| PC-D15 ordered reachability proof preparation | The shared `FamilyHead` publication scenario adds controls for an unchecked catalog diff, split root visibility, net-only deltas, allocation gaps, missing grant fences, equality at the segment floor, direct retirement from log intent, and physical key reuse. Current collection and staged-publication bindings remain at their live owners. |
| PC-D10 ordered binding proof preparation | The shared model rejects target-only closure, stale keeper witness, ignored retirement floor, a re-signed extended expiry, acceptance at expiry, out-of-cut source evidence, off-head registration and historical reliance on the live source. Strict D1 and the R97 admission bindings remain active pending E1 and E4. |

## R74 fixed fan-out

The cleared keyed-fanout design's “Deletions and proof dispositions” and “Laws and mutation controls” authorize the following cut.
Retained R62, R73 and R79 admission, receipt identity, erasure-mask, pin and placement-trail checks remain mounted.

| Previous law | Disposition and current authority |
|---|---|
| An interior split keeps both successor ranges and an adjacent merge authenticates both revisions | **GONE BY DESIGN** for the topology commands. The fixed grid gives total, disjoint ownership and the layout-independent run map preserves every exclusive frontier through a count change. The routing, clipping, monotone advance and layout-only write controls in `keyed-changes` carry the conservation laws. |
| A placed firing joins both neighbors and unions their work observations | **GONE BY DESIGN** for neighbor reads. `placed-reaction-lane` authenticates the exact pending UUID in one certified custodian, agrees on the current full-domain lane across custodians, and pins its oldest frontier through the verified placement trail. |
| Guarded progress and successors install together | **REBOUND** to generation, revision, exact pending event, retained receipt validation, progress write and checkpoint under the same reservation. CheckFiring uses the same firing guard and returns before progress or slot changes. |
| An old replacement wakes only lanes with outstanding work | **REBOUND** to the old exact event and the new layout at the winning deadline root. Per-window exclusive seeks conserve debt when a whole-lane newest receipt has already been consumed. The durable old-generation fired range, pre-armed successor timers and head CAS retain idle conversion obligations. |
| Due recovery, custody transfer and retained history | **REBOUND** to rediscovering exact old firings after restore, pool movement and writer recovery. First Place finishes old wakes under the seated writer after the count check. Both composed fork paths check the selected holder and giver checkpoints before registering child custody. Birth admission and deadline composition derive placement from the digest-pinned root of roots. |
| Restore reopens checkpointed progress with fresh revisions and a fork seeds its own history | **REBOUND** to the R60 marker or child birth generation. The original run map and selected count survive restore, and a fork inherits the selected count with a complete child-birth frontier. |
| A read-cut rebase invalidates the remembered predecessor key registry | **REBOUND** to clear both the protected columns and their witnessed layout authority. Ordered layout witnesses also recheck the read scope, enroller, incarnation and exact layout. |
| Old topology message scopes and keyed address are recognized | **GONE BY DESIGN** at the zero-user cut. Retired tags are reserved by name and number and checked at nested ingress, and the keyed address and enclosing persisted schema reject pre-generation data. |

## B4 pre-lands for the S3 reader cutover

| Law | Disposition | Binding and rejected mutation |
| --- | --- | --- |
| The hosted sealed reader uses configured writer storage | **MOVED** in G3 | `sealed-changes` binds construction from the installed opener, the Beacon mount and attachment. The control substitutes the earlier opener. |
| A never-placed owner requests idle time through the single-log queue or an authenticated Mark-only request | **MOVED** in G3 | `n1-idle-floor` binds the checked archive gates, same-pool held seat, lazy route and strict advancement before live and unary refresh. The controls remove the first-Place or hot-log gate, accept an equal reply, change the wire principal or skip eligibility and refresh. |
| R96 live owner registration and principal-bound Marks | **MOVED** in G2 | `owner-idle-time-floor` binds the subscription's selected installation, first Place from the current archive, one successful registration, revalidation after the page, and the passive unary opening. The controls create a fresh route, bypass registration or first Place, skip the installation check, or send unary history through the subscription opening. |
| R96 time-only pages require strictly newer time | **MOVED** in G2 | `owner-idle-time-floor` binds the driver's position/event progress predicate and the strict time comparison when that predicate is false. The control accepts any present time. |

S3-R7 and reconciliation C.1 assign these moves to the B4 pre-lands.

## PC-D21 closed-unit redaction

| Shell | Law | Disposition | Binding and controls |
|---|---|---|---|
| `captured-erasure` | Read and frozen flush retain the masked valid-time overlay and hide its signed entries | MOVED | Decoded reads, encoded scans and frozen rows consume the shared event mask. The controls bypass attachment reads, use the wrong disposition, and retain removed index entries. |
| `held-image-erasure` | Hold and generation attachments reach the same operation in reads and compaction | MOVED | Compaction persists the mask result for the stored attachment selection. The controls require all units to match, select the ordinary attachment column for held postings, and substitute a delete in the merge. |
| `erasure-removal` | X20 checks every merge under a closure and removes the put payload without an exact report | MOVED | The encoded mask checks the same attachment column used by storage evidence and emits redaction on a match. The controls skip the mask, ignore closures, require every attachment to match, and keep the put. |
| `captured-erasure` | A redaction preserves its original event identity and nonempty extent | NEW | The event batch validates position or origin and writes the null operation leg. The controls allow a redaction with no identity or an empty extent. |

## PC-D4 scalar characterization

| Law | Disposition | Binding and mutation |
| --- | --- | --- |
| Operator pull order and first typed failure | New oracle and baseline | `RTDB.Query.ScalarTrace` records the row/root/effect prefix through the first failure. The projection fixture distinguishes the current width-one division from the width-two overflow. The column-major trace witnesses the difference. |
| Demand, phase and effect custody | New baseline | `scalar_trace_locates_strict_null_fold_divergence` distinguishes eager fold failure from the unoptimized row and Arrow null result. The SQL and XTQL fixture distinguishes suppressed work from one reached sleep. |
| SQL membership once evaluation and truth | New oracle and baseline | `RTDB.Query.ScalarTrace` stops on the first match and carries unknown through a miss and negation. The deterministic evaluator control distinguishes one original draw from two cloned equalities. SQL fixtures pin the pre-cutover duration split at eight and nine candidates and bind skipped candidates for legality. |
| Membership schema and independent protocol expectation | Baseline in `spec/read.allium` | `scalar-trace` binds the SQL matrix to Describe, Execute and emitted Arrow fields. A null-only singleton and nullable Boolean OR have distinct layouts. The pgwire control checks restored OID 25 and uses the independently saved logical signature to refuse a Boolean execution schema. Mutations replace the null-only case, discard the restored expectation or substitute OID 16. |

The shell binds the source of the characterization controls.
Their runtime and proof verification is recorded in `VERIFY-DEBT.md`.

## Revision R catalog format 29

| Law | Disposition | Binding |
| --- | --- | --- |
| The publication digest, physical catalog name and installed image match. | MOVED | `multi-replay` checks the same exact root through the delta and store paths, compares the publication digests at its physical position, and requires authenticated schema admission before the reference codec opens. |
| An image without authenticated placement admission cannot carry placed references. | KEPT | `multi-replay` checks both publication and retained opening, including the typed refusal and the mutant that lets the base arm return empty references. |
| Runtime selection comes from authenticated admission. | MOVED | `aligned-switch` and `shared-reach` bind retained replay and collection to admission even with an empty listing, and preserve the signed-time and aligned-floor guards. |
| Placed tables flush to their shared prefix and placed catalogs cannot prune away history they do not own. | MOVED | `shard-catalogs` checks the installed codec, Home and partitioned file routing, and the local pruning decision before the maintenance horizon. |
| Mask and merge state live in a format a reader must understand before using the graph. | MOVED | `owned-mask` checks the section framing, the admitted-format discriminator, and the typed refusal when a required section cannot be opened. |
| Collection reaches each mask page and the file it qualifies. | MOVED | `owned-mask` follows the checked association from the top through the table and leaf prefix, including with a warm cache. `reverse-birth` and `shared-reach` bind the same installed codec on collection paths. |
| The base structural golden fails for a placed encoding, any merge, or any file mask. | MOVED | `owned-mask` binds the structural regression to the same discriminator as format selection and retains the independent merge and file checks. |
| The top's anchor table remains a checked reach dependency. | MOVED | `anchor-table-compaction` binds the top projection and the page walk. |
| Checkpoint compaction uses the exact catalog read floor. | KEPT | `expiry-folded-total` still binds compaction before recording checkpoint sections. |
| Format 28 masked tails and format-27 typed roster tails are readable. | GONE BY DESIGN | Revision R catalog hard cutover reserves both legacy placed layouts. The same durable facts are represented in the format-29 section. |

## Revision R successor retirement indexes

| Law | Disposition | Binding |
| --- | --- | --- |
| The composed birth references each owner and records its retirement before writing the catalog. | MOVED | `r60-dprime` follows the installed lineage call from the writer into SHARD and binds both index writes. |
| Owner disposal requires materialization and every still-live cursor strictly past the recorded cut. | MOVED | `r60-dprime` binds the predecessor, materialized ancestry, and each strict hold comparison in `shard/src/multi/loss/home_loss/disposal.rs`. |
| The successor's history-floor receipt waits for each required disposal receipt and its elapsed lease. | MOVED | `r60-dprime` binds the selected lineage opening and exact predecessor before waiting in Erasure. It rejects omitting the owner index or accepting a different predecessor or a missing reciprocal record. |

## Retained positioned-frame binding

| Law | Disposition | Binding |
| --- | --- | --- |
| The retained decoder validates a critical operation at its physical position using installed record facts. | MOVED | `record-extension` follows Tx through Log and the selected frame agreement to the SHARD header opening. Controls omit the installed fact check, the agreement call, and the positioned admission. |
| X1-S checks Held using its actual physical position in both entry readers. | MOVED | `held-data-frame-reader` binds the retained decoder's position argument and the protected record admission separately. |
| L2 keeps opaque interpreted header fields in the installed placed runtime. | RESTORED | The unconditional `frame-facts` boundary check applies to Tx again. The log passes the authenticated frame to its installed agreement. |
| R63 replay publishes a folded Adopted to its waiting readers. | RESTORED | `deadline-adopted` mutates the current replay call so only local state advances and the waiting reader receives no signal. |
| R73 copied operations cover custody without the coordinator's guard. | RESTORED | `reaction-custody` now mutates the shared record projection's Copy branch into the guarded decision branch. |

## Revision R critical successor genesis

| Law | Disposition | Binding |
| --- | --- | --- |
| The Exact singleton birth must authenticate before a caller reads its lineage or first version. | MOVED | `frame-facts`, `inherited-restore` and `restore-chain` require a verified opening, the same database, and the exact singleton position. |
| The critical composed loss arm supplies F′ strictly above the physical position. | MOVED | `restore-scales` binds canonical private fields, the loss scope, and the strict comparisons. Replay compares the composed digest and first version to the authenticated registered birth. |
| A signed aligned loss birth with a surviving prefix opens its own F′ above its physical position (S3E P1, R3). | MOVED | `restore-chain` binds `history::AlignedFacts::succession_first` and the Exact, same-database chain end. Its mutants remove the surviving-cut or singleton check, replace the signed position, or accept a version at the physical position. The placed delegation control stays in `restore-scales`. |
| Only continuing frames may carry PLACED. | GONE BY DESIGN | The R79 amendment reserves `GENESIS | PLACED` for the one composed loss birth. `mark-fold` refuses other variant bytes and the common decoder keeps base genesis and continuing arms distinct. |
| Fork and loss floors keep their scope, cut, and Exact evidence ordering. | KEPT | `inherited-restore` and `restore-chain` bind the same checks through the installed birth interpreter. |
| An aligned cold restore opens its source cut and Exact marker at the successor epoch using the existing public fields. | KEPT | `restore-receipt-coordinates` pins the base wire fields and delegates verification to the selected frame facts. Controls drop the byte comparison, omit marker verification, substitute the marker version, and permit equal epochs. |

## D21 post-review redaction disclosure

| Law | Disposition | Binding |
| --- | --- | --- |
| A reader with restricted row authority resolves a redaction as ordinary delete coverage. | MOVED | `captured-erasure` binds the shared event projection and SQL's effective row access before the temporal resolver. |
| Point and ordered histories apply the same disclosure before returning or resolving their slices. | NEW | `captured-erasure` binds the declaration at the admitted point cut, in-place point projection, ordered history projection, and typed version consumption. |
| The receipt and before-image paths enforce restricted disclosure while retaining opaque receipt order and slice coverage. | MOVED | `captured-erasure`, `change-feed`, `sealed-changes`, `carried-delete-before-image` and `keyed-changes` bind governed receipt access, ordinary delete coverage and the original writer receipt. |
| The header-only point fast path cannot bypass table visibility or read past a closed attachment. | ADDED | `captured-erasure` binds the visibility gate before choosing the fast path and the attachment gate before opening headers. |

## S3E P7 due and lifecycle base answers

| Law | Disposition | Binding |
| --- | --- | --- |
| A pending read opens only the owner's roots in scope and a snapshot checks home row visibility before sharing a pending slot. | MOVED | `pending-dues-scope` follows the owner filter into the captured-head deadline lookup. Mutants broaden the read or bypass its visibility check. |
| A never-placed row or reaction deadline is held at home and has no shard roots to open. | MOVED | `shard-due-route` and `pending-dues-scope` bind the captured and seated home answers before the placed calls. Mutants reverse the gates or change the home holder. |
| A hold-close visit to a one-log writer leaves no work. | MOVED | `hold-close-due` binds the base `Nothing` before the placed closure. Mutants remove or invert the runtime guard, or rearm a base visit. The existing dispatch, waiting and byte checks remain bound. |
| A restore waiting behind a standing hold re-arms its issuer's hold-close due. | ADDED | `hold-close-due` rejects dropping the arm from the Busy restore branch. The standing one-log regression checks that the re-arm survives the visit and the issuer's successor seat settles the hold. |
| The checked move cut names every member and ended owner. | MOVED | `pool-due-move` binds the home-only base membership and the placed stream and ended-owner inventory. Mutants lose home, reverse placement selection, or omit the placed subjects. |
| The exact parked terminal predecessor holds all history at home. | MOVED | `sealed-changes` binds the base full-history predicate, the placed predicate and the typed refusal. Mutants bypass either predicate, reverse selection or skip the refusal. |

## PC-D23 fork upload admission

| Law | Disposition | Binding |
| --- | --- | --- |
| The upload intent and current attempt admission precede provider publication. | STRENGTHENED | `staging-disposal` binds unarmed admission before allocation, exact attachment before the first payload request, and the same path for sealed bytes and files. Mutants allocate before admission, transfer before attachment, and bypass the file gate. |
| A raced or uncertain attachment cannot authorize a late payload. | ADDED | `staging-disposal` binds the open tagged update, exact entry comparison, and tagged read of the same open attachment after an uncertain reply. Mutants omit the exact entry comparisons. |
| Recovery fences a submitted upload and checks the recorded content before removing its custody. | MOVED | `staging-disposal` guards provider absence with the attached cancellation result and preserves pending entries in the drain. The independent ordinary intent checks still apply. |
| Azure commits only its recorded blocks and cancellation only targets an uncommitted name. | MOVED | `staging-disposal` follows both operations into their shared native helpers. The fork allocation check binds a local block identity before any Put Block. The create-only block list control remains. |
| GCS transfers and cancels through the scoped exact resumable session. | MOVED | `staging-disposal` follows ordinary and fork submissions into their shared helpers, retaining the generation-zero precondition and same-session URL check. |
| The due arm, witnessed deadline, exact-state removal, and Logkeeper and disposal ordering rules remain in force. | KEPT | The existing bindings and controls in `staging-disposal` are unchanged. |

## S3E P8 placed held-answer redemption

| Law | Disposition | Binding |
| --- | --- | --- |
| A certified follower without a shard runtime redeems a placed set over the owner heads it follows. | GONE BY DESIGN | The S3-R5 extension in the S3E inventory §7 retires this redemption path and its two mutants. |
| Placed records opened at rest are judged under their own dependencies against every owner's head and the authoritative floor. | MOVED | `held-across-owners` binds the same resting judgment and keeps its four mutants. `answer-guard` retains the seated writer's live judgment. |
| A custody reader redeems a single-log record directly and refuses a placed manifest without seated writer custody. | NEW | `held-across-owners` binds database assembly, the recorded-body dispatch and the typed refusal before writer capture, with mutants for each. |
| The attachment uses the writer handle's buffer pool for held-answer storage. | MOVED | `view-cache` binds the same token inputs and buffer residence through the new custody wiring and keeps its existing mutant. |

## D21 L2 legacy redaction liveness

| Law | Disposition | Binding |
| --- | --- | --- |
| Closed-unit redaction carries an authenticated identity and the covered valid slice. | MOVED | `held-image-erasure` binds the shared mask consumer and `erasure-removal` binds preservation of existing identity, derivation from descriptor digest and original page and row, and output schema. Mutants omit coordinates, replace the digest, overwrite existing origins, or omit the origin column. |
| An unidentified legacy redaction refuses before publication, and a definite worker refusal parks only that exact input and counts it as blocked work. | GONE BY DESIGN | The owner’s live-d21c L2′ ruling adopts SHARD’s content-derived origin from the authenticated input address. See [the compaction spec](../../spec/compaction.allium) and [the format record](../../dev/architecture/compaction.md). |
| The deadline throttle evaluates each owner with the same keeper witness and retains erasure-first ordering. | MOVED | `erasure-removal` binds the owner's witness and standing, the projected completion of actual hits, and forwarding reprioritization to the erasure-first planner. Mutants force the projection or the planner's exclusive flag. |
| The preliminary redaction refusal and mixed-position layout refusal block publication. | GONE BY DESIGN | The owner's live-d21c L2′ ruling retires the preliminary refusal. The live-d21d ruling admits mixed layouts with the same input-addressed identity and retires the layout refusal. `erasure-removal` rejects a mutant that restores the guard. |
| Mixed compaction preserves positioned identities and derives missing legacy origins from the authenticated input address. | MOVED | `erasure-removal` binds layout selection, preserved position bytes, the shared derivation, and null position decoding with a required origin. Its controls reject missing origin admission, loss of a mixed layout on the next pass, and a return to the strict encoder. |

## D21 post-review attachment column reservation

| Law | Disposition | Binding |
| --- | --- | --- |
| Application declarations cannot claim the stored attachment column. | NEW | `captured-erasure` binds the typed refusal and the name shared with storage, the SQL binder after normalization, the DDL executor before staging, and the typed identifier grammar. |

## S3E P6 · Base idle-owner peer

| Classification | Law and control | Binding |
| --- | --- | --- |
| MOVED | The idle requester uses the authenticated Home route and Mark-only request. The principal and destination mutations travel with it. | `n1-idle-floor.json` on `cell/src/head_access/remote_idle_beacon.rs`, `test_n1_idle_floor_mutants` |
| MOVED | The shared ALPN admits the certificate before dispatch, and a member's live membership precedes any placed seat check. The admission bypass mutations travel with both checks. | `remote-port.json` on `cell/src/peer/idle_owner.rs`, `test_the_node_builds_a_shard_front_only_for_remote_shards_and_trusts_only_the_certificate` |
| MOVED | The installed placed protocols reach the common listener, and the host builds no endpoint itself. The omitted registration and invented endpoint mutations travel with the composition. | `remote-port.json` on `host/src/database_runtime/placed.rs` and `host/src/process.rs`, same controls |
| MOVED | The remote descriptor keeps the retired Grant Ask tag, rejects retired scope mail and describes every retained write kind. | `retired-grant-ask-field.json`, `scope-mail-deleted.json`, and `write-kinds.json` on `rust/proto/rtdb.shard.placed.proto` |
| MOVED | The production sealed-changes reader uses the configured writer storage. The wrong-opener mutant stays on the base reader construction. | `sealed-changes.json` on `host/src/process.rs` |

`n1-idle-floor.json` also binds the byte-exact opening and Mark descriptor, the typed retry limit and reply, and the unconditional node registration to omission or replacement controls.

## Authz deny by default post-review

| Classification | Law and control | Binding |
| --- | --- | --- |
| NEW | Account admission requires an explicit login rule and database grant. Default-rule and default-grant substitutions are rejected. | `authz-deny-by-default` on host authentication configuration and account grants |
| NEW | Passwordless root requires explicit local opt-in, a known loopback peer, validated listener binds and a warning. A disabled authenticator refuses client startup. | `authz-deny-by-default` on auth, host assembly, configuration and runtime |
| NEW | A configured whole-database operation requires an unrestricted reader scope and returns `Unsupported(row-visibility)` for a narrower scope. Sessions, replicas and feeds apply their admitted scope. | `authz-deny-by-default` on the right checks, scope projection and serving ports |
| NEW | Cell heads and pool reads use the resolved birth grant, and hidden or unauthorized pool attachments answer exactly as absent. Plain Create and genesis publish an immutable creator grant with the birth. | `authz-deny-by-default` on the register projection, pool admission, heads and lifecycle |
| REBOUND | The native receipt namespace uses raw label authority before deriving the public or scoped read projection. | `anchored-receipts` on the scoped result of session admission |
| REBOUND | A fork-filter opening requires the feed grant or a whole child read. | `fork-filter-opening` on the configured whole-right callback and the capability path |
| REBOUND | An unpublished fork yields no admission birth key. | `route-journal` on the resolved access state |
| REBOUND | Opening a cursor pin requires the same write right as a named hold. | `change-feed` on the whole-right admission gate |
| GONE BY DESIGN | The distinct `rtdb.multi/adapter-access` diagnostic for a present but unauthorized pool name exposed its existence. | `authz-deny-by-default` binds both cases to one typed Gone refusal. |

## Authz diagnostic disclosure post-review

| Classification | Law and control | Binding |
| --- | --- | --- |
| NEW | A nonempty database tag identifies a database series. The controls reject a different tag key and treating an empty tag as a database name. | `authz-deny-by-default` on `CatalogMetric::database_tag` |
| NEW | SQL timers, gauges and counters filter out other databases' series before projecting a row. The controls reject filtering gauges alone and bypassing the filter. | `authz-deny-by-default` on the shared metrics relation scan |
| NEW | Prometheus requires system-database Control to include process-wide rows. The controls reject unconditional inclusion, a Read grant, and Control for a different database. | `authz-deny-by-default` on the health scrape |
| NEW | The SQL authorization catalog requires both unrestricted reader scope and Read admission to the system attachment. The controls reject all-label checks alone and using ReadProtected alone for admission. | `authz-deny-by-default` on `NodeAuthSystemRelation::open` |

## Cell head tenant non-disclosure

| Classification | Law and control | Binding |
| --- | --- | --- |
| REBOUND | Cell route and sealed-read lookups give a denied tenant the same Gone result as absence. | `authz-deny-by-default` checks the tenant before routing or opening terminal evidence. |
