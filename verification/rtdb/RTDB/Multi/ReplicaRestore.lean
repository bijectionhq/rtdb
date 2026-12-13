import Std
import RTDB.Multi.MultiplexedReplay

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 §8 "Restore to c", V6, §7: a `Restored` takes every shard's global replica back to the cap.

Home's stream carries global records `g_1 < … < g_n` (definitions) at times `t_1 < … < t_n`, then a
`Restored{cap, position}` at version `r`. For every shard `s` other than home, whatever its own head `(p_s, h_s)`:
(a) each definition the shard holds from `g_i` is stamped at home's version and time, `(v_i, t_i)`
(`FoldMeta::apply_global`), not at the shard's head, and the shard's own cut stays where it is;
(b) after the restore the shard's definitions are home's after its own restore: exactly those set by `cap`
(`definitions_set_by`), whichever path the shard takes;
(c) a shard that wrote after the cap (`h_s > cap`, `p_s > 0`) is restored in place at `min(position, p_s)`, so its rows
in `(min(position, p_s), r)` read as never written, which, its rows lying at or below `p_s`, is what home's restore to
`position` reads at N = 1; a shard at or below the cap, or one that never wrote, keeps its rows and its cut and restores
its replica only (`HeadState::restored_shard`);
(d) the live writer (`ShardWriter::apply_restored`) and the multiplexed replay (`Committed::fold_global`) build the same
restore record from the section and the frame's version and call the same `restored_shard`, and fold definitions through
the same `TransactState::fold_global` at the transaction's own time;
(e) at N = 1 every frame folds whole (`RTDB.Multi.MultiplexedReplay.at_one_shard_every_frame_folds_whole`), so no global
fold runs.

Custody groups left fold metadata with the X13 custody exit (f2baec448d), so the custody clauses of (b) have no source.

Production correspondence (`shells/replica-restore.json`):
- `rust/crates/fold-persisted/src/meta/fold_meta.rs`: `FoldMeta::apply_global`, `Defined::set_by`.
- `rust/crates/fold-persisted/src/history/definitions.rs`: `Definitions::define`.
- `rust/crates/fold-persisted/src/history/restore.rs`: `FoldMeta::{restored, restored_global_replica}`,
  `Definitions::{restore, restore_replica}`, `definitions_set_by`.
- `rust/crates/fold-persisted/src/head.rs`: `HeadState::restored_shard`.
- `rust/crates/tx/src/transact/state.rs`, `rust/crates/writer/src/speculation.rs`: `fold_global`.
- `rust/crates/shard/src/owner/writer.rs` (`ShardWriter::apply_global`),
  `rust/crates/shard/src/multi/writer/adoption.rs` (`ShardWriter::apply_restored`), `rust/crates/tx/src/replay.rs`
  (`Committed::{fold_global, fold_global_effects}`).

Not modelled: a full definition history's eviction (home evicts above its image's floor, a shard at `MIN`; the laws take
histories below their limit) and the `changed` cut the restore records.
-/

namespace RTDB.Multi.ReplicaRestore

/-! ## (a) Global definitions are stamped at home's cut -/

/-- A definition in a table's history: the version and time it was set at (`None`: before any time). -/
structure Defined where
  version : Nat
  time : Option Int
  deriving DecidableEq, Repr

/-- `Defined::set_by`. -/
def setBy (cap : Int) (d : Defined) : Bool :=
  match d.time with
  | none => true
  | some t => decide (t ≤ cap)

/-- Each table's definition history. -/
abbrev Defs := Nat → List Defined

/-- `Definitions::define` at the cut `(version, time)`, for a history below its limit. -/
def define (defs : Defs) (table version : Nat) (time : Int) (u : Nat) : List Defined :=
  if u = table then defs u ++ [⟨version, some time⟩] else defs u

/-- `definitions_set_by`: the definitions a restore to `cap` keeps. -/
def keptBy (cap : Int) (defs : Defs) (t : Nat) : List Defined := (defs t).filter (setBy cap)

/-- Fold metadata: the head cut and the definitions. -/
structure FoldMeta where
  headVersion : Nat
  headTime : Int
  defs : Defs

/-- `FoldMeta::apply`: a definition at the head's own cut. -/
def apply (m : FoldMeta) (table : Nat) : FoldMeta := { m with defs := define m.defs table m.headVersion m.headTime }

/-- `FoldMeta::apply_global`: a definition at home's cut `(version, time)`, the shard's own cut kept. -/
def applyGlobal (m : FoldMeta) (table version : Nat) (time : Int) : FoldMeta :=
  { m with defs := define m.defs table version time }

/-- Home's global record: the table it defines, at home's version and time. -/
structure Global where
  table : Nat
  version : Nat
  time : Int

/-- Home folds its record at its own head, which is the record's cut. -/
def homeStep (m : FoldMeta) (g : Global) : FoldMeta := apply { m with headVersion := g.version, headTime := g.time } g.table

def homeFold : FoldMeta → List Global → FoldMeta
  | m, [] => m
  | m, g :: rest => homeFold (homeStep m g) rest

/-- A shard folds home's records through `fold_global`, at home's cut. -/
def shardFold : FoldMeta → List Global → FoldMeta
  | m, [] => m
  | m, g :: rest => shardFold (applyGlobal m g.table g.version g.time) rest

theorem define_keeps (defs : Defs) (table version : Nat) (time : Int) (u : Nat) (d : Defined) (h : d ∈ defs u) :
    d ∈ define defs table version time u := by
  rw [define]
  by_cases hu : u = table
  · rw [ite_eq_left hu]
    exact List.mem_append.mpr (Or.inl h)
  · rw [ite_eq_right hu]
    exact h

theorem define_adds (defs : Defs) (table version : Nat) (time : Int) :
    (⟨version, some time⟩ : Defined) ∈ define defs table version time table := by
  rw [define, ite_eq_left rfl]
  exact List.mem_append.mpr (Or.inr (List.mem_singleton.mpr rfl))

theorem the_shard_keeps_what_it_held : ∀ (s : FoldMeta) (gs : List Global) (t : Nat) (d : Defined),
    d ∈ s.defs t → d ∈ (shardFold s gs).defs t
  | _, [], _, _, h => h
  | s, g :: rest, t, d, h =>
    the_shard_keeps_what_it_held (applyGlobal s g.table g.version g.time) rest t d
      (define_keeps s.defs g.table g.version g.time t d h)

theorem the_shard_holds_each_global_definition_at_home_s_version_and_time :
    ∀ (s : FoldMeta) (gs : List Global) (g : Global), g ∈ gs → (⟨g.version, some g.time⟩ : Defined) ∈ (shardFold s gs).defs g.table
  | _, [], _, h => by cases h
  | s, g' :: rest, g, h => by
    rcases List.mem_cons.mp h with same | later
    · rw [same]
      exact the_shard_keeps_what_it_held (applyGlobal s g'.table g'.version g'.time) rest g'.table
        ⟨g'.version, some g'.time⟩ (define_adds s.defs g'.table g'.version g'.time)
    · exact the_shard_holds_each_global_definition_at_home_s_version_and_time
        (applyGlobal s g'.table g'.version g'.time) rest g later

theorem the_shard_s_cut_stays_where_it_is : ∀ (s : FoldMeta) (gs : List Global),
    (shardFold s gs).headVersion = s.headVersion ∧ (shardFold s gs).headTime = s.headTime
  | _, [] => ⟨rfl, rfl⟩
  | s, g :: rest => the_shard_s_cut_stays_where_it_is (applyGlobal s g.table g.version g.time) rest

theorem a_shard_s_replica_is_home_s_definitions : ∀ (h s : FoldMeta) (gs : List Global),
    s.defs = h.defs → (shardFold s gs).defs = (homeFold h gs).defs
  | _, _, [], e => e
  | h, s, g :: rest, e =>
    a_shard_s_replica_is_home_s_definitions (homeStep h g) (applyGlobal s g.table g.version g.time) rest (by
      show define s.defs g.table g.version g.time = define h.defs g.table g.version g.time
      rw [e])

/-! ## (b) After the restore the shard's definitions are home's -/

/-- Home's `FoldMeta::restored` on the definitions (`Definitions::restore`). -/
def homeRestored (m : FoldMeta) (cap : Int) : FoldMeta := { m with defs := keptBy cap m.defs }

/-- `FoldMeta::restored_global_replica` on the definitions (`Definitions::restore_replica`: replaced only when they
change, so to the same tables). -/
def replicaRestored (m : FoldMeta) (cap : Int) : FoldMeta := { m with defs := keptBy cap m.defs }

theorem after_the_restore_the_shard_s_definitions_are_home_s (h s : FoldMeta) (gs : List Global) (cap : Int)
    (e : s.defs = h.defs) :
    (replicaRestored (shardFold s gs) cap).defs = (homeRestored (homeFold h gs) cap).defs := by
  show keptBy cap (shardFold s gs).defs = keptBy cap (homeFold h gs).defs
  rw [a_shard_s_replica_is_home_s_definitions h s gs e]

theorem a_definition_survives_the_restore_iff_set_by_the_cap (m : FoldMeta) (cap : Int) (t : Nat) (d : Defined) :
    d ∈ (replicaRestored m cap).defs t ↔ d ∈ m.defs t ∧ setBy cap d = true := by
  show d ∈ (m.defs t).filter (setBy cap) ↔ _
  exact List.mem_filter

theorem a_global_definition_after_the_cap_is_gone (m : FoldMeta) (cap : Int) (t version : Nat) (time : Int)
    (after : cap < time) : (⟨version, some time⟩ : Defined) ∉ (replicaRestored m cap).defs t := by
  intro h
  have kept := ((a_definition_survives_the_restore_iff_set_by_the_cap m cap t _).mp h).2
  simp [setBy] at kept
  omega

theorem a_global_definition_by_the_cap_stays (m : FoldMeta) (cap : Int) (t version : Nat) (time : Int)
    (held : (⟨version, some time⟩ : Defined) ∈ m.defs t) (by_cap : time ≤ cap) :
    (⟨version, some time⟩ : Defined) ∈ (replicaRestored m cap).defs t :=
  (a_definition_survives_the_restore_iff_set_by_the_cap m cap t _).mpr ⟨held, by simp [setBy, by_cap]⟩

/-! ## (c) Rows: restored in place after the cap, kept otherwise -/

/-- A shard's head `(position, time)`, the versions of its rows, and its fold metadata. -/
structure Shard where
  position : Nat
  time : Int
  rows : List Nat
  fold : FoldMeta

/-- `HeadState::restored`: refused unless the record lies above the head, the restore position at or below it and the
cap below its time; the rows above `position` read as never written, the definitions go back to the cap. -/
def restoredInPlace (s : Shard) (position : Nat) (cap : Int) (r : Nat) : Option Shard :=
  if r ≤ s.position ∨ s.position < position ∨ s.time ≤ cap then none
  else some { s with rows := s.rows.filter (fun v => decide (v ≤ position)), fold := homeRestored s.fold cap }

/-- `HeadState::restored_shard`. -/
def shardRestored (s : Shard) (position : Nat) (cap : Int) (r : Nat) : Option Shard :=
  if s.position = 0 ∨ s.time ≤ cap then some { s with fold := replicaRestored s.fold cap }
  else restoredInPlace s (min position s.position) cap r

theorem an_idle_shard_keeps_its_rows_and_cut (s : Shard) (position : Nat) (cap : Int) (r : Nat)
    (idle : s.position = 0 ∨ s.time ≤ cap) :
    shardRestored s position cap r = some { s with fold := replicaRestored s.fold cap } := by
  unfold shardRestored
  rw [ite_eq_left idle]

theorem a_shard_that_wrote_after_the_cap_is_restored_in_place (s : Shard) (position : Nat) (cap : Int) (r : Nat)
    (wrote : s.position ≠ 0) (after : cap < s.time) (below : s.position < r) :
    shardRestored s position cap r =
      some { s with rows := s.rows.filter (fun v => decide (v ≤ min position s.position)),
                    fold := homeRestored s.fold cap } := by
  have n1 : ¬ (s.position = 0 ∨ s.time ≤ cap) := by omega
  have m := Nat.min_le_right position s.position
  have n2 : ¬ (r ≤ s.position ∨ s.position < min position s.position ∨ s.time ≤ cap) := by omega
  unfold shardRestored restoredInPlace
  rw [ite_eq_right n1, ite_eq_right n2]

/-- With every row of the shard at or below its head, restoring to `min(position, p_s)` keeps exactly the rows home's
restore to `position` keeps at N = 1. -/
theorem the_shard_keeps_the_rows_a_restore_at_one_shard_keeps (rows : List Nat) (position p : Nat)
    (held : ∀ v ∈ rows, v ≤ p) :
    rows.filter (fun v => decide (v ≤ min position p)) = rows.filter (fun v => decide (v ≤ position)) :=
  List.filter_congr (fun v hv => by
    have atOrBelow := held v hv
    apply decide_eq_decide.mpr
    constructor
    · intro h
      exact Nat.le_trans h (Nat.min_le_left _ _)
    · intro h
      omega)

/-- (b) on either path: the shard's definitions after the restore are exactly those set by the cap. -/
theorem whichever_path_the_shard_s_definitions_are_those_set_by_the_cap (s s' : Shard) (position : Nat) (cap : Int)
    (r : Nat) (restored : shardRestored s position cap r = some s') : s'.fold.defs = keptBy cap s.fold.defs := by
  unfold shardRestored at restored
  by_cases idle : s.position = 0 ∨ s.time ≤ cap
  · rw [ite_eq_left idle] at restored
    have e := Option.some.inj restored
    subst e
    rfl
  · rw [ite_eq_right idle] at restored
    unfold restoredInPlace at restored
    by_cases refused : r ≤ s.position ∨ s.position < min position s.position ∨ s.time ≤ cap
    · rw [ite_eq_left refused] at restored
      cases restored
    · rw [ite_eq_right refused] at restored
      have e := Option.some.inj restored
      subst e
      rfl

/-! ## (d) The writer and the replay restore alike -/

/-- `ShardWriter::apply_restored`: the record from the section and the global record's version, then
`restored_shard` on the durable head. -/
def writerRestore (s : Shard) (position : Nat) (cap : Int) (r : Nat) : Option Shard := shardRestored s position cap r

/-- `Committed::fold_global`'s `Restored` arm: the same record from the section and the frame's version, then
`restored_shard` on the replay's head. -/
def replayRestore (s : Shard) (position : Nat) (cap : Int) (r : Nat) : Option Shard := shardRestored s position cap r

theorem the_writer_and_the_replay_restore_alike (s : Shard) (position : Nat) (cap : Int) (r : Nat) :
    writerRestore s position cap r = replayRestore s position cap r := rfl

/-! ## (e) At N = 1 no global fold runs -/

theorem at_one_shard_every_frame_folds_whole (scope : RTDB.Multi.MultiplexedReplay.Scope)
    (stream : RTDB.Multi.MultiplexedReplay.Stream) :
    RTDB.Multi.MultiplexedReplay.folds false scope stream = .all :=
  RTDB.Multi.MultiplexedReplay.at_one_shard_every_frame_folds_whole scope stream

/-! ## Controls -/

namespace Controls

/-- An idle shard: its head at version 3, time 50, below the cap 100. -/
def idle : FoldMeta := { headVersion := 3, headTime := 50, defs := fun _ => [] }

/-- Mutation: a global definition stamped at the shard's own head time; home's definition at time 200, after the cap,
then survives the restore on the idle shard. -/
def applyAtHead (m : FoldMeta) (table version : Nat) (time : Int) : FoldMeta :=
  { m with defs := define m.defs table m.headVersion m.headTime }

theorem stamping_at_the_shard_s_head_keeps_a_definition_after_the_cap :
    (replicaRestored (applyAtHead idle 0 7 200) 100).defs 0 = [⟨3, some 50⟩] ∧
      (replicaRestored (applyGlobal idle 0 7 200) 100).defs 0 = [] := by
  decide

/-- Mutation: the early return kept for a shard at or below the cap; its replica keeps the definition after the cap. -/
def shardRestoredEarly (s : Shard) (position : Nat) (cap : Int) (r : Nat) : Option Shard :=
  if s.position = 0 ∨ s.time ≤ cap then some s else restoredInPlace s (min position s.position) cap r

def idleShard : Shard := { position := 3, time := 50, rows := [2], fold := applyGlobal idle 0 7 200 }

theorem the_early_return_keeps_a_definition_after_the_cap :
    (shardRestoredEarly idleShard 1 100 9).map (fun s => s.fold.defs 0) = some [⟨7, some 200⟩] ∧
      (shardRestored idleShard 1 100 9).map (fun s => s.fold.defs 0) = some [] := by
  decide

/-- Mutation: an idle shard's rows restored too; its row at 2, written before the cap, is capped away. -/
def shardRestoredRows (s : Shard) (position : Nat) (cap : Int) (r : Nat) : Option Shard :=
  some { s with rows := s.rows.filter (fun v => decide (v ≤ position)), fold := replicaRestored s.fold cap }

theorem restoring_an_idle_shard_s_rows_caps_its_rows_away :
    (shardRestoredRows idleShard 1 100 9).map (·.rows) = some [] ∧
      (shardRestored idleShard 1 100 9).map (·.rows) = some [2] := by
  decide

/-- Mutation: restoring in place at home's position rather than the shard's own last batch below it; a shard whose
head is below home's position is then refused. -/
def shardRestoredAtHome (s : Shard) (position : Nat) (cap : Int) (r : Nat) : Option Shard :=
  if s.position = 0 ∨ s.time ≤ cap then some { s with fold := replicaRestored s.fold cap }
  else restoredInPlace s position cap r

def busyShard : Shard := { position := 4, time := 150, rows := [2, 4], fold := idle }

theorem restoring_at_home_s_position_refuses_a_shard_below_it :
    (shardRestoredAtHome busyShard 6 100 9).isNone = true ∧
      (shardRestored busyShard 6 100 9).map (·.rows) = some [2, 4] := by
  decide

end Controls

end RTDB.Multi.ReplicaRestore
