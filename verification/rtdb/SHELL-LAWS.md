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

`d3b8d044b9` (together with `9c1f00bc77`) was reverted as a restoration onto current `origin/main` in lane `shard-restore` per `/Users/sachaichbiah/code/tension-redesign/holistic-rtdb/passes/E-write-admission/RECONCILED.md` ("SHARD-v1 stands (owner ruling, 2026-12-07 21:12)"): the production shard runtime (`writer/src/multi/shard.rs`, `multi/shard/**`), cross-shard read/write plumbing (`cell/src/database_handle/sharded_read.rs`, `session/src/connection/placed_route.rs`, `ShardBase`, `Resolver::open_across`, `ShardParts`, `EngineParts`, `Across`, `merged_changes`, `open_sharded*`), and `node/tests/sharded.rs` are restored and adapted to current APIs (`WriterCore`, Pass B sections, `KeeperTime`, single-record timed writes).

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
| 9 | `writer/src/multi/shard/home.rs` | `home ships every stage-2 record to the shards` | **MOVED BACK** | Restored in `aligned-switch.json` on `writer/src/multi/shard/home.rs` + `shell_gate.py`. |
| 10 | `writer/src/multi/shard/home.rs` | `home's timed globals ship through ships_to_shards` | **MOVED BACK** | Restored in `aligned-switch.json` on `writer/src/multi/shard/home.rs` (adapted from deleted `TimedGlobals::step` to single-record `Record::Tx` in `ships_to_shards` after `9d2d9492d5` retired `Record::{Settle, Refuse}`) + `shell_gate.py`. |
| 11 | `writer/src/multi/shard/topology.rs` | `a shard's global records are the frames home ships` | **MOVED BACK** | Restored in `aligned-switch.json` on `writer/src/multi/shard/topology.rs`. |
| 12 | `writer/src/multi/shard/writer.rs` | `every shard writer folds Prepare, Stream and VersionLease at their versions` | **MOVED BACK** | Restored in `aligned-switch.json` on `writer/src/multi/shard/writer.rs` + `shell_gate.py`. |
| 13 | `writer/src/multi/shard/writer.rs` | `home's writer of shards folds every frame's witness after a split, as its replay of home's log does` | **MOVED BACK** | Restored in `aligned-switch.json` on `writer/src/multi/shard/writer.rs` + `shell_gate.py`. |
| 14 | `writer/src/multi/shard/catalog_flush.rs` | `a root of roots folds the witnesses home's log carries and those its group's first frame carries` | **MOVED BACK** | Restored in `aligned-switch.json` on `writer/src/multi/shard/catalog_flush.rs` + `shell_gate.py`. |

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
| 9 | `writer/src/multi/shard/catalog_flush.rs` | `a shard's root records the frontier and position its entry carries` | **MOVED BACK** | Restored in `shard-image.json` on `writer/src/multi/shard/catalog_flush.rs` + `shell_gate.py`. |
| 10 | `writer/src/multi/shard/catalog_flush.rs` | `a shard's flush publishes its root only when its image is complete, as home's flush does` | **MOVED BACK** | Restored in `shard-image.json` on `writer/src/multi/shard/catalog_flush.rs` + `shell_gate.py`. |
| 11 | `writer/src/multi/shard/exact.rs` | `plan_exact plans every shard's part from its read root and its stream above that root's frontier` | **MOVED BACK** | Restored in `shard-image.json` on `writer/src/multi/shard/exact.rs` + `shell_gate.py`. |
| 12 | `writer/src/multi/shard/exact.rs` | `a part's suffix is its streams' frames in (frontier, v]` | **MOVED BACK** | Restored in `shard-image.json` on `writer/src/multi/shard/exact.rs`. |

### 2.3 `lost-own.json` (12 rules: all 12 MOVED BACK)

| # | Prior file | Rule | Classification | Binding / Citation |
| --- | --- | --- | --- | --- |
| 1 | `writer/src/multi/shard/home/own.rs` | `an unresolved lost append at or below a version blocks completeness through it` | **MOVED BACK** | Restored in `lost-own.json` on `writer/src/multi/shard/home/own.rs` + `shell_gate.py`. |
| 2 | `writer/src/multi/shard/home/own.rs` | `a lost append records its versions as lost and its owed batches with them` | **MOVED BACK** | Restored in `lost-own.json` on `writer/src/multi/shard/home/own.rs` + `shell_gate.py`. |
| 3 | `writer/src/multi/shard/home/own.rs` | `the read back starts below the lowest lost version` | **MOVED BACK** | Restored in `lost-own.json` on `writer/src/multi/shard/home/own.rs` + `shell_gate.py`. |
| 4 | `writer/src/multi/shard/home/own.rs` | `a lost frame the read holds is reported landed and an owed one it does not hold is owed again` | **MOVED BACK** | Restored in `lost-own.json` on `writer/src/multi/shard/home/own.rs` + `shell_gate.py`. |
| 5 | `writer/src/multi/shard/home/own.rs` | `a landed frame is forwarded at most once` | **MOVED BACK** | Restored in `lost-own.json` on `writer/src/multi/shard/home/own.rs` + `shell_gate.py`. |
| 6 | `writer/src/multi/shard/home.rs` | `completeness checks the lost appends` | **MOVED BACK** | Restored in `lost-own.json` on `writer/src/multi/shard/home.rs` + `shell_gate.py`. |
| 7 | `writer/src/multi/shard/own_log.rs` | `the port resolves a lost append only from a read after taking the database over` | **MOVED BACK** | Restored in `lost-own.json` on `writer/src/multi/shard/own_log.rs` + `shell_gate.py`. |
| 8 | `writer/src/multi/shard/own_log.rs` | `the writer's reopen resolves a lost append only from a read after taking the database over` | **MOVED BACK** | Restored in `lost-own.json` on `writer/src/multi/shard/own_log.rs` + `shell_gate.py`. |
| 9 | `writer/src/multi/shard/own_log.rs` | `a failover resolves a lost append only after the takeover and the epoch fence` | **MOVED BACK** | Restored in `lost-own.json` on `writer/src/multi/shard/own_log.rs` + `shell_gate.py`. |
| 10 | `writer/src/multi/shard/own_log.rs` | `a copied tail past U is refused` | **MOVED BACK** | Restored in `lost-own.json` on `writer/src/multi/shard/own_log.rs` + `shell_gate.py`. |
| 11 | `writer/src/multi/shard/own_log.rs` | `an adopted copied tail is bounded by U before the receiver applies it` | **MOVED BACK** | Restored in `lost-own.json` on `writer/src/multi/shard/own_log.rs` + `shell_gate.py`. |
| 12 | `writer/src/multi/shard/own_log.rs` | `a merged copied tail is bounded by U before home's writer applies it` | **MOVED BACK** | Restored in `lost-own.json` on `writer/src/multi/shard/own_log.rs` + `shell_gate.py`. |

### 2.4 `own-wake.json` (13 rules: all 13 MOVED BACK)

| # | Prior file | Rule | Classification | Binding / Citation |
| --- | --- | --- | --- | --- |
| 1 | `writer/src/multi/shard/sharded.rs` | `the wake takes each shard database over, then reads its stream by version above the listed root's frontier, with home's global records over the same versions` | **MOVED BACK** | Restored in `own-wake.json` on `writer/src/multi/shard/sharded.rs` + `shell_gate.py`. |
| 2 | `writer/src/multi/shard/sharded.rs` | `the woken writer replays its stream with the global records, and home learns the replayed head` | **MOVED BACK** | Restored in `own-wake.json` on `writer/src/multi/shard/sharded.rs` + `shell_gate.py`. |
| 3 | `writer/src/multi/shard/sharded.rs` | `a woken root above Stream is the own gate's and one at or below it is home's log's` | **MOVED BACK** | Restored in `own-wake.json` on `writer/src/multi/shard/sharded.rs` + `shell_gate.py`. |
| 4 | `writer/src/multi/shard/sharded.rs` | `the wake ends with home's beacon` | **MOVED BACK** | Restored in `own-wake.json` on `writer/src/multi/shard/sharded.rs` + `shell_gate.py`. |
| 5 | `writer/src/multi/shard/sharded.rs` | `an own log is trimmed only after the root of roots listing its root is published` | **MOVED BACK** | Restored in `own-wake.json` on `writer/src/multi/shard/sharded.rs` + `shell_gate.py`. |
| 6 | `writer/src/multi/shard/sharded.rs` | `an own log is trimmed only through a listed root above Stream, below the own gate's replay start` | **MOVED BACK** | Restored in `own-wake.json` on `writer/src/multi/shard/sharded.rs` + `shell_gate.py`. |
| 7 | `writer/src/multi/shard/own_log.rs` | `the tail across reads home's log through Stream and the own log above it, by version` | **MOVED BACK** | Restored in `own-wake.json` on `writer/src/multi/shard/own_log.rs` + `shell_gate.py`. |
| 8 | `writer/src/multi/shard/writer/adoption.rs` | `a replayed stream applies every global record below a frame before it, then the rest` | **MOVED BACK** | Restored in `own-wake.json` on `writer/src/multi/shard/writer/adoption.rs` + `shell_gate.py`. |
| 9 | `writer/src/multi/shard/writer/adoption.rs` | `a copied adopted tail folds only the giver frames at or below its Place` | **MOVED BACK** | Restored in `own-wake.json` on `writer/src/multi/shard/writer/adoption.rs` + `shell_gate.py`. |
| 10 | `writer/src/multi/shard/home/own.rs` | `resumed_own raises the stream's head to the replayed head` | **MOVED BACK** | Restored in `own-wake.json` on `writer/src/multi/shard/home/own.rs` + `shell_gate.py`. |
| 11 | `writer/src/multi/shard/home.rs` | `a home over a lease resumes above its version and time` | **MOVED BACK** | Restored in `own-wake.json` on `writer/src/multi/shard/home.rs` + `shell_gate.py`. |
| 12 | `writer/src/multi/shard/home.rs` | `a version of the old lease above the stream's head is not complete` | **MOVED BACK** | Restored in `own-wake.json` on `writer/src/multi/shard/home.rs` + `shell_gate.py`. |
| 13 | `writer/src/multi/shard/flush.rs` | `the trim point is the lowest replay start, at most the tail` | **MOVED BACK** | Restored in `own-wake.json` on `writer/src/multi/shard/flush.rs` + `shell_gate.py`. |

### 2.5 Trimmed rules in surviving shells (`d3b8d044b9`) — all 11 MOVED BACK

| Shell | Prior file | Rule | Classification | Binding / Citation |
| --- | --- | --- | --- | --- |
| `funded-clock-range.json` | `session/src/connection/placed_write.rs` | `the anchor chooses only the request's place and the claim is sealed from the evidence alone` | **MOVED BACK** | Restored in `funded-clock-range.json` on `session/src/connection/placed_write.rs` (with `route.anchor` via `placed_route.rs`) + `shell_gate.py`. |
| `funded-clock-range.json` | `resolve/src/resolver/writer_batch.rs` | `an across batch's base is home's part re-cut at the read's version` | **MOVED BACK** | Restored in `funded-clock-range.json` on `resolve/src/resolver/writer_batch.rs` + `shell_gate.py`. |
| `funded-clock-range.json` | `resolve/src/resolver/writer_batch.rs` | `materialization looks an entity up in the base and every other part holding its table, keeping the first found` | **MOVED BACK** | Restored in `funded-clock-range.json` on `resolve/src/resolver/writer_batch.rs` + `shell_gate.py`. |
| `global-stamp.json` | `writer/src/multi/shard/exact.rs` | `an exact image folds a global transaction's table-free effects at its version and the time it took` | **MOVED BACK** | Restored in `global-stamp.json` on `writer/src/multi/shard/exact.rs` + `shell_gate.py`. |
| `global-stamp.json` | `writer/src/multi/shard/writer.rs` | `a live shard writer folds a global transaction's table-free effects at its version and the time it took` | **MOVED BACK** | Restored in `global-stamp.json` on `writer/src/multi/shard/writer.rs` + `shell_gate.py`. |
| `placed-row-keys.json` | `writer/src/multi/shard/writer.rs` | `a DeletePlaced is routed to the place of its row's iid at its locality value` | **MOVED BACK** | Restored in `placed-row-keys.json` on `writer/src/multi/shard/writer.rs` + `shell_gate.py`. |
| `placed-row-keys.json` | `writer/src/multi/shard/writer.rs` | `a placed delete is row work, not home's alone` | **MOVED BACK** | Restored in `placed-row-keys.json` on `writer/src/multi/shard/writer.rs` + `shell_gate.py`. |
| `placed-row-keys.json` | `writer/src/multi/shard/writer.rs` | `a placed delete never gates a grant` | **MOVED BACK** | Restored in `placed-row-keys.json` on `writer/src/multi/shard/writer.rs` + `shell_gate.py`. |
| `window-pending.json` | `writer/src/multi/shard/writer.rs` | `a shard writer judges a write's not_before on its grant's keeper-witnessed lower bound` | **MOVED BACK** | Restored in `window-pending.json` on `writer/src/multi/shard/writer.rs` + `shell_gate.py`. |
| `window-pending.json` | `writer/src/multi/shard/writer.rs` | `a shard writer's window-pending answer releases its versions and writes no frame` | **MOVED BACK** | Restored in `window-pending.json` on `writer/src/multi/shard/writer.rs` + `shell_gate.py`. |
| `window-pending.json` | `writer/src/multi/shard/writer/cross.rs` | `a cross-shard coordinator judges a write's not_before on its grant's keeper-witnessed lower bound and answers window-pending without a frame` | **MOVED BACK** | Restored in `window-pending.json` on `writer/src/multi/shard/writer/cross.rs` + `shell_gate.py`. |

## 3. New shell `shard-clock.json` (shard-restore follow-up, SHARD design review 2026-12-07)

This shell adds two laws and drops none. When `d3b8d044b9` was restored, `sharded.rs::shard_granted` came back judging a workload grant's expiry on `self.options.wall.now()`. A core decision must never read a wall clock, so the expiry is now judged on the keepers' witnessed time.

| Shell | File | Rule | Kind | Mutants (`shell_gate.py`) |
| --- | --- | --- | --- | --- |
| `shard-clock.json` | `writer/src/multi/shard/**/*.rs` | `no shard decision reads a wall clock` | forbid `wall.now(` / `options.wall` | reintroduces `self.options.wall.now()` |
| `shard-clock.json` | `writer/src/multi/shard/sharded.rs` | `a shard grant is refused once the keepers' witnessed upper bound reaches its expiry` | require | wall clock, witnessed `lower()`, strict `>` |

## 4. `own-wake.json`: a copied frame never drops a record (SHARD design ruling, 2026-12-08)

The rule `a copied frame never drops a record` binds `copied_frame` in `rust/crates/tx/src/log_entry.rs`: a frame that carries both a record other than a `Beacon` and sections is refused with `rtdb.shard/copied-frame-ambiguous`. Before this rule, `copied_frame` encoded the sections and silently dropped the record. The `shell_gate.py` test `test_a_copied_frame_never_drops_a_record` kills the mutants that delete the refusal or disable its condition. This adds a law; no law is dropped.
