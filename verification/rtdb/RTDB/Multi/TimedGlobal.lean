import Std
import RTDB.Multi.GlobalGate

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 V6 (home owns every global record; the gate applies to other shards only) and §5 (deadline judged at
ordering): home's own timed write that may write a global record ships at its one `Record::Tx` at `v`, and the gate
holds until that frame lands or `v` is released or passed.

Since 9d2d9492d5 a timed write is one record: no terminal slot, no `Settle` or `Refuse`. Its deadline is judged when
it is decided at its grant, and an expired one is still appended at `v`, as `Outcome::Refused(rtdb/window-expired)`
with no effects.

(a) `Home::grant_for` arms `v` for home's own ask that may write a global record (`ask.global`, from `may_gate`), and
`v` is also outstanding. It stays armed, so no grant to a shard other than home is handed out (`GlobalGate.mayGrant`),
until one of these happens:
- the frame at `v` lands (`append_group`'s `settle_home([version])`);
- a later frame of home's lands while `v` is still outstanding (`HomeState::passed`, a hole);
- `v` is released (`Home::release`) or refused with its batch;
- `v`'s append was lost and home read its stream back (`Home::recover_lost` → `HomeState::recovered_global`), finding
  the frame or learning it never landed.
Nothing else disarms it: an earlier frame of home's, any event of another shard, a lost append itself (since
1169e281fd its `Err` arm keeps an armed version armed, records it in `lost_globals` and takes it out of the outstanding
set, so no later frame of home's passes it), or a read back that failed.
(b) The deadline is judged against `max(sample, granted time)`: a write granted at or after its `before` is refused
with no effects. An expired record gates nothing (`gates_shard_grants`) and folds nothing on shards (`folds_on_shards`),
so `ships_to_shards` is false and it never joins `globals`. An admitted record ships exactly when it gates shard grants
or a shard's replay folds it (design-partner ruling 2026-12-08): a retention-only record (`SetHistoryWindow`, a pin, an
unaddressed hold) ships without gating, and arms nothing beyond what `may_gate` armed at its grant
(`a_retention_only_record_ships_without_gating`).
(c) A shard-scope replay (`Committed::fold_global`, `fold_global_effects`) folds nothing of an expired record, and for
every record it folds exactly what the live shard's `apply_global` applies: the metadata effects that address no table,
and the declared placements (`a_live_shard_and_a_replay_agree_on_every_record`). A record that does not ship carries
none of them.
(d) `HomeResume::of_frames` sorts home's frames by version and keeps those that ship. The live list is `append_group`'s
`globals.push` in landing order. Home's frames land in rising version order (`RTDB.Multi.GroupCommit`), so before any
trim the two lists are equal.
(e) Home's own grants never wait (`GlobalGate.home_never_waits_on_a_global_record`).

A lost append (SHARD-v1 V6, §6.6; the question case `a_lost_append_opens_the_gate` is retired with 1169e281fd): a
possibly-landed armed frame keeps `v` gating until home reads its stream back above its head before the lost group,
after a later append of its own committed. A frame found there is folded as an appended frame is and joins `globals` in
version order when it ships (`recovered_global`'s `partition_point` insert, `insRecovered`); one not found, or a log
that reads nothing back, only leaves the gate; a failed read back leaves it armed. A begun record whose append was lost
stops deferring home's own batches at once (`settle_begun`).

`folds_on_shards`' declared-placement clause is subsumed by `gates_shard_grants`, whose `Effect::Place` arm already
gates (and ships) every transaction that declares a placement (`Transaction::declared_placements` lists exactly its
`Effect::Place` effects): dropping that clause alone changes no record's shipping
(`the_placement_clause_is_subsumed_by_the_gate`).

Production correspondence (`shells/timed-global.json`):
- `rust/crates/tx/src/transact/decide.rs`: `decision_time = now.max(cut.system_time)`, the `time >= before` refusal
  `rtdb/window-expired`, a caller error refused with `Vec::new()` effects (`decideAt`).
- `rust/crates/value/src/error.rs`: `is_caller_error` includes `Conflict`.
- `rust/crates/tx/src/log_entry.rs`: `gates_shard_grants`, `sections_masking` (`gates`), `folds_on_shards`
  (`foldsOnShards`).
- `rust/crates/tx/src/replay.rs`: `fold_global`'s `TxBatch` arm, `fold_global_effects` (`replayFolds`).
- `rust/crates/writer/src/multi/shard/writer.rs`: `ShardWriter::apply_global`'s `TxBatch` arm (`liveApplies`),
  `may_gate`.
- `rust/crates/writer/src/multi/writer.rs` `plan` and `rust/crates/tx/src/transact/entry.rs`
  `TransactionRecord::entry`: the frame's sections are the transaction's metadata sections, then its `TxBatch`.
- `rust/crates/writer/src/multi/shard/home.rs`: `Home::grant_for` arming (`arm`), `HomeState::{settle_home, passed}`,
  `Home::{append_group, release}` (`step`), `ships_to_shards`, `HomeResume::of_frames` (`resumeGlobals`);
  `append_group`'s `Err` arm (`lost_globals`, `settle_begun`), `Home::recover_lost` and
  `HomeState::recovered_global` (`readBack`, `insRecovered`) in `shells/global-gate.json`.
-/

namespace RTDB.Multi.TimedGlobal

open RTDB.Multi.GlobalGate (mayGrant home settle)

/-! ## Effects and their classes -/

/-- The effects of a resolved transaction, by what the V6 paths do with them. -/
inductive Eff where
  /-- `Effect::Meta(FoldMetaEffect::Define { .. })`. -/
  | define
  /-- Any other `Effect::Meta` whose `addressed_table()` is `None`: the history window, pins, an unaddressed hold. -/
  | retention
  /-- `Effect::Meta(ScopedHold { command: Retain(..), .. })`, which addresses a table. -/
  | addressedHold
  /-- `Effect::Place { .. }`, a table's placement class. -/
  | place
  /-- An effect for which `effect_masks` holds: an erase. -/
  | masking
  /-- A row write: a put or a delete. -/
  | row
  deriving DecidableEq, Repr

/-- `gates_shard_grants`'s test on one effect of the frame's `TxBatch`. -/
def gatesEff : Eff → Bool
  | .define => true
  | .place => true
  | .masking => true
  | _ => false

/-- `gates_shard_grants` on home's transaction frame. Its sections are the transaction's metadata sections and its
`TxBatch` (`TransactionRecord::entry`), which `from_entry` decodes back into the one effect list, and its record
folds nothing, so it gates exactly when some effect masks, places or defines. -/
def gates (effects : List Eff) : Bool := effects.any gatesEff

/-- What `fold_global_effects` and `apply_global` fold of one effect: a metadata effect that addresses no table, or a
declared placement. -/
def globalEff : Eff → Bool
  | .define => true
  | .retention => true
  | .place => true
  | _ => false

/-- `folds_on_shards`: some metadata effect addresses no table, or the transaction declares a placement. -/
def foldsOnShards (effects : List Eff) : Bool := effects.any globalEff

/-- `ships_to_shards` on a transaction frame: neither `Prepare`, `Stream` nor `VersionLease`, so it ships iff it gates
shard grants or a shard's replay folds it. -/
def ships (effects : List Eff) : Bool := gates effects || foldsOnShards effects

def globalFold (effects : List Eff) : List Eff := effects.filter globalEff

/-! ## (b) The deadline, judged at ordering -/

/-- Home's own timed write: its `before`, the writer's sample `now`, and the effects its operations decide. -/
structure Timed where
  before : Option Nat
  sample : Nat
  effects : List Eff

/-- `time >= before`, with `time = now.max(cut.system_time)` and the cut's time the grant's. -/
def expired (w : Timed) (granted : Nat) : Bool :=
  match w.before with
  | some b => decide (b ≤ max w.sample granted)
  | none => false

/-- `decide_ops`' outcome. -/
inductive Outcome where
  | admitted
  | refusedExpired
  deriving DecidableEq, Repr

/-- The decision at the grant: a caller error (`rtdb/window-expired` is a `Conflict`) is refused with no effects, and
either way the decision appends one record at `v`. -/
def decideAt (w : Timed) (granted : Nat) : Outcome × List Eff :=
  if expired w granted then (.refusedExpired, []) else (.admitted, w.effects)

theorem a_write_granted_at_or_after_its_deadline_is_expired {w : Timed} {b granted : Nat} (deadline : w.before = some b)
    (late : b ≤ granted) : expired w granted = true := by
  unfold expired
  rw [deadline]
  exact decide_eq_true (Nat.le_trans late (Nat.le_max_right _ _))

theorem a_write_without_a_deadline_never_expires (w : Timed) (granted : Nat) (open_ : w.before = none) :
    expired w granted = false := by
  simp [expired, open_]

theorem a_write_decided_before_its_deadline_is_admitted {w : Timed} {b granted : Nat} (deadline : w.before = some b)
    (sampled : w.sample < b) (early : granted < b) : decideAt w granted = (.admitted, w.effects) := by
  have notExpired : expired w granted = false := by
    unfold expired
    rw [deadline]
    exact decide_eq_false (by
      intro le
      rcases Nat.le_total w.sample granted with h | h
      · rw [Nat.max_eq_right h] at le
        omega
      · rw [Nat.max_eq_left h] at le
        omega)
  simp [decideAt, notExpired]

theorem an_expired_write_is_refused_with_no_effects {w : Timed} {granted : Nat} (late : expired w granted = true) :
    decideAt w granted = (.refusedExpired, []) := by
  simp [decideAt, late]

theorem an_expired_record_gates_nothing {w : Timed} {granted : Nat} (late : expired w granted = true) :
    gates (decideAt w granted).2 = false := by
  rw [an_expired_write_is_refused_with_no_effects late]
  rfl

theorem an_expired_record_never_ships {w : Timed} {granted : Nat} (late : expired w granted = true) :
    ships (decideAt w granted).2 = false := by
  rw [an_expired_write_is_refused_with_no_effects late]
  rfl

/-- Restated (design-partner ruling 2026-12-08): an admitted record ships exactly when it gates shard grants or a
shard's replay folds it. -/
theorem an_admitted_record_ships_exactly_when_it_is_of_the_visible_class {w : Timed} {granted : Nat}
    (inTime : expired w granted = false) :
    ships (decideAt w granted).2 = (gates w.effects || foldsOnShards w.effects) := by
  have admitted : (decideAt w granted).2 = w.effects := by simp [decideAt, inTime]
  rw [admitted]
  rfl

/-! ## (c) The live shard and a shard-scope replay -/

/-- `apply_global`: a live shard applies a record only once home ships it. -/
def liveApplies (effects : List Eff) : List Eff := if ships effects then globalFold effects else []

/-- `fold_global` under `Folds::Global`: a replay folds every frame of home's stream. -/
def replayFolds (effects : List Eff) : List Eff := globalFold effects

theorem a_replay_folds_nothing_of_an_expired_record {w : Timed} {granted : Nat} (late : expired w granted = true) :
    replayFolds (decideAt w granted).2 = [] := by
  rw [an_expired_write_is_refused_with_no_effects late]
  rfl

theorem a_live_shard_and_a_replay_agree_on_an_expired_record {w : Timed} {granted : Nat}
    (late : expired w granted = true) : liveApplies (decideAt w granted).2 = replayFolds (decideAt w granted).2 := by
  rw [an_expired_write_is_refused_with_no_effects late]
  rfl

theorem a_live_shard_and_a_replay_agree_on_a_record_that_ships {effects : List Eff} (shipped : ships effects = true) :
    liveApplies effects = replayFolds effects := by
  simp [liveApplies, replayFolds, shipped]

/-- A record that does not ship carries no definition and no placement. -/
theorem an_unshipped_record_defines_and_places_nothing {effects : List Eff} (unshipped : ships effects = false) :
    ∀ e ∈ effects, gatesEff e = false := by
  intro e he
  cases hg : gatesEff e with
  | false => rfl
  | true =>
    have anyTrue : effects.any gatesEff = true := List.any_eq_true.mpr ⟨e, he, hg⟩
    have shipped : ships effects = true := by
      simp only [ships, gates, anyTrue, Bool.true_or]
    rw [unshipped] at shipped
    cases shipped

/-- A record that does not ship carries nothing a shard folds. -/
theorem an_unshipped_record_folds_nothing_on_shards {effects : List Eff} (unshipped : ships effects = false) :
    globalFold effects = [] := by
  unfold globalFold
  rw [List.filter_eq_nil_iff]
  intro e he folded
  have anyTrue : effects.any globalEff = true := List.any_eq_true.mpr ⟨e, he, folded⟩
  have shipped : ships effects = true := by
    simp only [ships, foldsOnShards, anyTrue, Bool.or_true]
  rw [unshipped] at shipped
  cases shipped

/-- (c) The live shard and a shard-scope replay fold the same of every record of home's stream. -/
theorem a_live_shard_and_a_replay_agree_on_every_record (effects : List Eff) :
    liveApplies effects = replayFolds effects := by
  cases hs : ships effects with
  | true => exact a_live_shard_and_a_replay_agree_on_a_record_that_ships hs
  | false =>
    have empty := an_unshipped_record_folds_nothing_on_shards hs
    simp [liveApplies, replayFolds, hs, empty]

theorem a_live_shard_and_a_replay_agree_without_a_retention_effect {effects : List Eff}
    (noRetention : ∀ e ∈ effects, e ≠ .retention) : liveApplies effects = replayFolds effects :=
  a_live_shard_and_a_replay_agree_on_every_record effects

/-- Home's timed write, decided at its grant: the live shard and a replay agree whether it expired or not, a retention
change included. -/
theorem a_live_shard_and_a_replay_agree_on_home_s_timed_record {w : Timed} {granted : Nat} :
    liveApplies (decideAt w granted).2 = replayFolds (decideAt w granted).2 :=
  a_live_shard_and_a_replay_agree_on_every_record _

/-- A retention-only record gates no grant, ships to every shard, and the live shard and a replay fold it alike. -/
theorem a_retention_only_record_ships_without_gating :
    gates [.retention] = false ∧ ships [.retention] = true ∧ liveApplies [.retention] = replayFolds [.retention] := by
  decide

/-- `folds_on_shards`' declared-placement clause is subsumed by the gate: a record with a `Place` effect gates, so it
ships whether or not that clause is there. -/
theorem the_placement_clause_is_subsumed_by_the_gate {effects : List Eff} (placed : Eff.place ∈ effects) :
    gates effects = true :=
  List.any_eq_true.mpr ⟨.place, placed, rfl⟩

/-! ## (a), (e) The gate over home's events -/

/-- Home's armed versions and its own outstanding grants. -/
structure Gate where
  armed : List Nat
  outstanding : List Nat

/-- `grant_for` for home's ask with `ask.global`: the version is outstanding (`take`) and armed. -/
def arm (v : Nat) (g : Gate) : Gate := { armed := v :: g.armed, outstanding := v :: g.outstanding }

/-- What `recover_lost`'s read back of home's stream answered for a lost frame: found, absent (or a log that reads no
stream back, `SHARD_UNSUPPORTED`), or a read that failed. -/
inductive ReadBack where
  | found
  | absent
  | failed
  deriving DecidableEq, Repr

/-- What can happen to home's versions. -/
inductive Event where
  /-- A frame of home's stream at `w` lands in a group. -/
  | land (w : Nat)
  /-- `Home::release` of versions home was granted and leaves unwritten. -/
  | release (vs : List Nat)
  /-- A refused batch of home's: its frames and released versions. -/
  | refuse (vs : List Nat)
  /-- An append of home's whose outcome is lost: its frames' versions. -/
  | lost (vs : List Nat)
  /-- `recover_lost` read home's stream back for its lost frame at `v`. -/
  | readBack (v : Nat) (r : ReadBack)
  /-- Anything of another shard: its grants, frames, releases. -/
  | other
  deriving DecidableEq, Repr

/-- The versions `settle_home` takes out of the gate. A landing passes every outstanding version below it as a hole
(`passed`), and then settles its own. -/
def settled (outstanding : List Nat) : Event → List Nat
  | .land w => w :: outstanding.filter (fun h => decide (h < w))
  | .release vs => vs
  | .refuse vs => vs
  | .lost _ => []
  | .readBack _ .failed => []
  | .readBack v _ => [v]
  | .other => []

/-- `passed` keeps outstanding only above the landed version; a release, a refusal and a lost append take theirs out. -/
def remaining (outstanding : List Nat) : Event → List Nat
  | .land w => outstanding.filter (fun h => decide (w < h))
  | .release vs => outstanding.filter (fun h => decide (h ∉ vs))
  | .refuse vs => outstanding.filter (fun h => decide (h ∉ vs))
  | .lost vs => outstanding.filter (fun h => decide (h ∉ vs))
  | .readBack _ _ => outstanding
  | .other => outstanding

def step (g : Gate) (e : Event) : Gate :=
  { armed := settle g.armed (settled g.outstanding e), outstanding := remaining g.outstanding e }

theorem a_granted_global_is_armed (v : Nat) (g : Gate) : v ∈ (arm v g).armed := by
  show v ∈ v :: g.armed
  exact List.mem_cons_self

/-- No event of home's arms a version, whatever its frame ships: only `grant_for` arms one (`may_gate`), so a
retention-only record that ships arms nothing beyond what its grant armed. -/
theorem no_event_arms_a_version (g : Gate) (e : Event) : ∀ v ∈ (step g e).armed, v ∈ g.armed := by
  intro v hv
  have kept : v ∈ settle g.armed (settled g.outstanding e) := hv
  unfold settle at kept
  exact List.mem_of_mem_filter kept

theorem a_granted_global_shuts_the_gate (v : Nat) (g : Gate) {shard : Nat} (notHome : shard ≠ home) :
    mayGrant shard (arm v g).armed = false :=
  RTDB.Multi.GlobalGate.a_shard_waits_while_a_global_record_is_armed notHome (a_granted_global_is_armed v g)

theorem an_unsettled_version_stays_armed {g : Gate} {e : Event} {v : Nat} (armed : v ∈ g.armed)
    (kept : v ∉ settled g.outstanding e) : v ∈ (step g e).armed := by
  show v ∈ g.armed.filter (fun a => decide (a ∉ settled g.outstanding e))
  rw [List.mem_filter]
  exact ⟨armed, decide_eq_true kept⟩

/-- `v` is not settled by any event of the run, each judged at the state it happens in. -/
def unsettledThrough (v : Nat) : Gate → List Event → Prop
  | _, [] => True
  | g, e :: es => v ∉ settled g.outstanding e ∧ unsettledThrough v (step g e) es

def run (g : Gate) (es : List Event) : Gate := es.foldl step g

theorem v_stays_armed_until_it_settles :
    ∀ (es : List Event) (g : Gate) (v : Nat), v ∈ g.armed → unsettledThrough v g es → v ∈ (run g es).armed := by
  intro es
  induction es with
  | nil =>
    intro g v armed _
    exact armed
  | cons e rest ih =>
    intro g v armed kept
    have k : v ∉ settled g.outstanding e ∧ unsettledThrough v (step g e) rest := kept
    exact ih (step g e) v (an_unsettled_version_stays_armed armed k.1) k.2

/-- (a) Until `v` settles, no grant to a shard other than home is handed out. -/
theorem no_other_shard_is_granted_until_v_settles (es : List Event) (g : Gate) (v : Nat) {shard : Nat}
    (notHome : shard ≠ home) (kept : unsettledThrough v (arm v g) es) : mayGrant shard (run (arm v g) es).armed = false :=
  RTDB.Multi.GlobalGate.a_shard_waits_while_a_global_record_is_armed notHome
    (v_stays_armed_until_it_settles es (arm v g) v (a_granted_global_is_armed v g) kept)

/-- What settles `v`: its own frame landing, a later frame of home's passing it while outstanding, its release, its
batch's refusal, or a read back of its lost append that answered. -/
theorem what_settles_v {o : List Nat} {e : Event} {v : Nat} (hv : v ∈ settled o e) :
    e = .land v ∨ (∃ w, e = .land w ∧ v < w ∧ v ∈ o) ∨ (∃ vs, e = .release vs ∧ v ∈ vs) ∨
      (∃ vs, e = .refuse vs ∧ v ∈ vs) ∨ (∃ r, e = .readBack v r ∧ r ≠ .failed) := by
  cases e with
  | land w =>
    have hv' : v ∈ w :: o.filter (fun h => decide (h < w)) := hv
    rcases List.mem_cons.mp hv' with same | hole
    · exact Or.inl (by rw [same])
    · rw [List.mem_filter] at hole
      exact Or.inr (Or.inl ⟨w, rfl, of_decide_eq_true hole.2, hole.1⟩)
  | release vs => exact Or.inr (Or.inr (Or.inl ⟨vs, rfl, hv⟩))
  | refuse vs => exact Or.inr (Or.inr (Or.inr (Or.inl ⟨vs, rfl, hv⟩)))
  | lost vs =>
    have none_ : v ∈ ([] : List Nat) := hv
    cases none_
  | readBack w r =>
    cases r with
    | failed =>
      have none_ : v ∈ ([] : List Nat) := hv
      cases none_
    | found =>
      have hv' : v ∈ [w] := hv
      rw [List.mem_singleton] at hv'
      subst hv'
      exact Or.inr (Or.inr (Or.inr (Or.inr ⟨.found, rfl, by decide⟩)))
    | absent =>
      have hv' : v ∈ [w] := hv
      rw [List.mem_singleton] at hv'
      subst hv'
      exact Or.inr (Or.inr (Or.inr (Or.inr ⟨.absent, rfl, by decide⟩)))
  | other =>
    have none_ : v ∈ ([] : List Nat) := hv
    cases none_

theorem the_frame_at_v_landing_opens_the_gate (g : Gate) (v : Nat) : v ∉ (step g (.land v)).armed := by
  show v ∉ settle g.armed (settled g.outstanding (.land v))
  apply RTDB.Multi.GlobalGate.a_settled_version_leaves_the_gate
  show v ∈ v :: g.outstanding.filter (fun h => decide (h < v))
  exact List.mem_cons_self

theorem a_later_frame_of_home_s_passes_an_outstanding_v {g : Gate} {v w : Nat} (outstanding : v ∈ g.outstanding)
    (later : v < w) : v ∉ (step g (.land w)).armed := by
  show v ∉ settle g.armed (settled g.outstanding (.land w))
  apply RTDB.Multi.GlobalGate.a_settled_version_leaves_the_gate
  show v ∈ w :: g.outstanding.filter (fun h => decide (h < w))
  exact List.mem_cons_of_mem _ (List.mem_filter.mpr ⟨outstanding, decide_eq_true later⟩)

theorem a_released_v_opens_the_gate {g : Gate} {v : Nat} {vs : List Nat} (hv : v ∈ vs) :
    v ∉ (step g (.release vs)).armed := by
  show v ∉ settle g.armed (settled g.outstanding (.release vs))
  exact RTDB.Multi.GlobalGate.a_settled_version_leaves_the_gate hv

theorem a_refused_v_opens_the_gate {g : Gate} {v : Nat} {vs : List Nat} (hv : v ∈ vs) :
    v ∉ (step g (.refuse vs)).armed := by
  show v ∉ settle g.armed (settled g.outstanding (.refuse vs))
  exact RTDB.Multi.GlobalGate.a_settled_version_leaves_the_gate hv

theorem an_earlier_frame_of_home_s_keeps_v_armed {g : Gate} {v w : Nat} (armed : v ∈ g.armed) (earlier : w < v) :
    v ∈ (step g (.land w)).armed := by
  apply an_unsettled_version_stays_armed armed
  intro hv
  have hv' : v ∈ w :: g.outstanding.filter (fun h => decide (h < w)) := hv
  rcases List.mem_cons.mp hv' with same | hole
  · omega
  · rw [List.mem_filter] at hole
    have := of_decide_eq_true hole.2
    omega

theorem another_shard_s_event_keeps_v_armed {g : Gate} {v : Nat} (armed : v ∈ g.armed) :
    v ∈ (step g .other).armed :=
  an_unsettled_version_stays_armed armed (by
    intro hv
    have none_ : v ∈ ([] : List Nat) := hv
    cases none_)

/-- (e) Home's own grants never wait, whatever is armed. -/
theorem home_s_own_grants_never_wait (g : Gate) : mayGrant home g.armed = true :=
  RTDB.Multi.GlobalGate.home_never_waits_on_a_global_record g.armed

/-! ## (d) A resumed home ships the same records -/

/-- `sort_by_key` on versions. -/
def ins (v : Nat) : List Nat → List Nat
  | [] => [v]
  | x :: xs => if v ≤ x then v :: x :: xs else x :: ins v xs

def isort : List Nat → List Nat
  | [] => []
  | x :: xs => ins x (isort xs)

theorem ins_below_all {v : Nat} : ∀ {l : List Nat}, (∀ y ∈ l, v < y) → ins v l = v :: l
  | [], _ => rfl
  | x :: xs, below => by
    have hx : v ≤ x := Nat.le_of_lt (below x List.mem_cons_self)
    simp [ins, hx]

theorem isort_of_rising : ∀ {l : List Nat}, l.Pairwise (· < ·) → isort l = l
  | [], _ => rfl
  | x :: xs, rising => by
    have parts := List.pairwise_cons.mp rising
    show ins x (isort xs) = x :: xs
    rw [isort_of_rising parts.2]
    exact ins_below_all parts.1

/-- `HomeResume::of_frames`: home's frames of the log sorted by version, those that ship. -/
def resumeGlobals (homeFrames : List Nat) (shipsAt : Nat → Bool) : List Nat := (isort homeFrames).filter shipsAt

/-- `append_group`'s `globals.push`, in landing order, before any trim. -/
def liveGlobals (landed : List Nat) (shipsAt : Nat → Bool) : List Nat := landed.filter shipsAt

/-- (d) Given that home's frames land in rising version order (`RTDB.Multi.GroupCommit`), a home resumed over the log
ships the records the live home shipped. -/
theorem a_resumed_home_ships_the_same_records {landed : List Nat} (rising : landed.Pairwise (· < ·))
    (shipsAt : Nat → Bool) : resumeGlobals landed shipsAt = liveGlobals landed shipsAt := by
  unfold resumeGlobals liveGlobals
  rw [isort_of_rising rising]

theorem a_resumed_home_never_ships_a_record_that_does_not {homeFrames : List Nat} {shipsAt : Nat → Bool} {v : Nat}
    (quiet : shipsAt v = false) : v ∉ resumeGlobals homeFrames shipsAt := by
  intro hv
  rw [resumeGlobals, List.mem_filter, quiet] at hv
  cases hv.2

/-! ## A lost append keeps its version gating until home reads it back -/

/-- (a) A lost append settles nothing: an armed version of it stays armed. -/
theorem a_lost_append_keeps_v_armed {g : Gate} {v : Nat} (vs : List Nat) (armed : v ∈ g.armed) :
    v ∈ (step g (.lost vs)).armed :=
  an_unsettled_version_stays_armed armed (by
    intro hv
    have none_ : v ∈ ([] : List Nat) := hv
    cases none_)

/-- (a) A lost append takes its versions out of the outstanding set, so no later frame of home's passes them. -/
theorem a_lost_version_is_no_longer_outstanding {g : Gate} {v : Nat} {vs : List Nat} (hv : v ∈ vs) :
    v ∉ (step g (.lost vs)).outstanding := by
  intro h
  have h' : v ∈ g.outstanding.filter (fun x => decide (x ∉ vs)) := h
  exact of_decide_eq_true (List.mem_filter.mp h').2 hv

/-- (a) A later frame of home's landing keeps an armed version that is not outstanding armed. -/
theorem a_later_frame_does_not_pass_a_lost_version {g : Gate} {v w : Nat} (armed : v ∈ g.armed)
    (notOutstanding : v ∉ g.outstanding) (other : w ≠ v) : v ∈ (step g (.land w)).armed := by
  apply an_unsettled_version_stays_armed armed
  intro hv
  have hv' : v ∈ w :: g.outstanding.filter (fun h => decide (h < w)) := hv
  rcases List.mem_cons.mp hv' with same | hole
  · exact other same.symm
  · exact notOutstanding (List.mem_filter.mp hole).1

/-- (a) So after a lost append, until home reads it back, no grant to a shard other than home is handed out: a run of
landings of other versions and events of other shards keeps `v` armed. -/
theorem no_other_shard_is_granted_until_home_reads_a_lost_v_back :
    ∀ (es : List Event) (g : Gate) (v : Nat), v ∈ g.armed → v ∉ g.outstanding →
      (∀ e ∈ es, e = .other ∨ ∃ w, e = .land w ∧ w ≠ v) → v ∈ (run g es).armed := by
  intro es
  induction es with
  | nil =>
    intro g v armed _ _
    exact armed
  | cons e rest ih =>
    intro g v armed notOutstanding only
    have kept : v ∈ (step g e).armed := by
      rcases only e List.mem_cons_self with rfl | ⟨w, rfl, other⟩
      · exact another_shard_s_event_keeps_v_armed armed
      · exact a_later_frame_does_not_pass_a_lost_version armed notOutstanding other
    have stillOut : v ∉ (step g e).outstanding := by
      rcases only e List.mem_cons_self with rfl | ⟨w, rfl, other⟩
      · exact notOutstanding
      · intro h
        have h' : v ∈ g.outstanding.filter (fun x => decide (w < x)) := h
        exact notOutstanding (List.mem_filter.mp h').1
    exact ih (step g e) v kept stillOut (fun e' he' => only e' (List.mem_cons_of_mem _ he'))

theorem a_lost_v_shuts_the_gate_until_read_back {g : Gate} {v : Nat} {vs : List Nat} {shard : Nat}
    (notHome : shard ≠ home) (armed : v ∈ g.armed) (hv : v ∈ vs) (es : List Event)
    (only : ∀ e ∈ es, e = .other ∨ ∃ w, e = .land w ∧ w ≠ v) :
    mayGrant shard (run (step g (.lost vs)) es).armed = false :=
  RTDB.Multi.GlobalGate.a_shard_waits_while_a_global_record_is_armed notHome
    (no_other_shard_is_granted_until_home_reads_a_lost_v_back es _ v (a_lost_append_keeps_v_armed vs armed)
      (a_lost_version_is_no_longer_outstanding hv) only)

/-- (b) A read back that answered, found or absent, takes `v` out of the gate. -/
theorem a_read_back_that_answers_opens_the_gate (g : Gate) (v : Nat) {r : ReadBack} (answered : r ≠ .failed) :
    v ∉ (step g (.readBack v r)).armed := by
  show v ∉ settle g.armed (settled g.outstanding (.readBack v r))
  apply RTDB.Multi.GlobalGate.a_settled_version_leaves_the_gate
  cases r with
  | failed => exact absurd rfl answered
  | found => exact List.mem_singleton.mpr rfl
  | absent => exact List.mem_singleton.mpr rfl

/-- (d) A failed read back leaves `v` armed; the next lost append or a reseat retries. -/
theorem a_failed_read_back_keeps_v_armed {g : Gate} {v w : Nat} (armed : v ∈ g.armed) :
    v ∈ (step g (.readBack w .failed)).armed :=
  an_unsettled_version_stays_armed armed (by
    intro hv
    have none_ : v ∈ ([] : List Nat) := hv
    cases none_)

/-- `recovered_global`'s insert: at `partition_point(global.version < version)`, unless the version is shipped. -/
def insRecovered (v : Nat) (globals : List Nat) : List Nat := if v ∈ globals then globals else ins v globals

/-- (b) What a read back does to the shipped list: a found frame that ships joins it in version order. -/
def recoverGlobals (globals : List Nat) (v : Nat) (r : ReadBack) (shipsAt : Nat → Bool) : List Nat :=
  match r with
  | .found => if shipsAt v then insRecovered v globals else globals
  | _ => globals

theorem mem_ins (v : Nat) : ∀ (l : List Nat) (x : Nat), x ∈ ins v l ↔ x = v ∨ x ∈ l
  | [], x => by simp [ins]
  | y :: ys, x => by
    simp only [ins]
    split
    · simp
    · rw [List.mem_cons, mem_ins v ys x, List.mem_cons]
      constructor
      · rintro (h | h | h)
        · exact Or.inr (Or.inl h)
        · exact Or.inl h
        · exact Or.inr (Or.inr h)
      · rintro (h | h | h)
        · exact Or.inr (Or.inl h)
        · exact Or.inl h
        · exact Or.inr (Or.inr h)

theorem ins_rising (v : Nat) : ∀ (l : List Nat), l.Pairwise (· < ·) → v ∉ l → (ins v l).Pairwise (· < ·)
  | [], _, _ => by simp [ins]
  | y :: ys, rising, fresh => by
    have parts := List.pairwise_cons.mp rising
    have ne : v ≠ y := fun h => fresh (by rw [h]; exact List.mem_cons_self)
    have freshTail : v ∉ ys := fun h => fresh (List.mem_cons_of_mem _ h)
    simp only [ins]
    split
    · rename_i le
      have lt : v < y := Nat.lt_of_le_of_ne le ne
      refine List.pairwise_cons.mpr ⟨?_, rising⟩
      intro x hx
      rcases List.mem_cons.mp hx with rfl | hx'
      · exact lt
      · exact Nat.lt_trans lt (parts.1 x hx')
    · rename_i gt
      refine List.pairwise_cons.mpr ⟨?_, ins_rising v ys parts.2 freshTail⟩
      intro x hx
      rcases (mem_ins v ys x).mp hx with rfl | hx'
      · exact Nat.lt_of_not_le gt
      · exact parts.1 x hx'

/-- (b) The shipped list stays in rising version order through a read back. -/
theorem a_read_back_keeps_the_shipped_list_in_version_order {globals : List Nat} (rising : globals.Pairwise (· < ·))
    (v : Nat) (r : ReadBack) (shipsAt : Nat → Bool) : (recoverGlobals globals v r shipsAt).Pairwise (· < ·) := by
  cases r with
  | found =>
    show (if shipsAt v then insRecovered v globals else globals).Pairwise (· < ·)
    split
    · unfold insRecovered
      split
      · exact rising
      · rename_i fresh
        exact ins_rising v globals rising fresh
    · exact rising
  | absent => exact rising
  | failed => exact rising

/-- (b) A found frame that ships is shipped after the read back; nothing else joins the list. -/
theorem a_found_frame_that_ships_is_shipped (globals : List Nat) (v : Nat) {shipsAt : Nat → Bool}
    (shipping : shipsAt v = true) : v ∈ recoverGlobals globals v .found shipsAt := by
  show v ∈ (if shipsAt v then insRecovered v globals else globals)
  rw [if_pos shipping]
  unfold insRecovered
  split
  · assumption
  · exact (mem_ins v globals v).mpr (Or.inl rfl)

theorem a_read_back_adds_only_its_own_shipping_frame (globals : List Nat) (v x : Nat) (r : ReadBack)
    (shipsAt : Nat → Bool) (hx : x ∈ recoverGlobals globals v r shipsAt) : x ∈ globals ∨ (x = v ∧ shipsAt v = true ∧
      r = .found) := by
  cases r with
  | found =>
    have hx' : x ∈ (if shipsAt v then insRecovered v globals else globals) := hx
    split at hx'
    · rename_i shipping
      unfold insRecovered at hx'
      split at hx'
      · exact Or.inl hx'
      · rcases (mem_ins v globals x).mp hx' with rfl | h
        · exact Or.inr ⟨rfl, shipping, rfl⟩
        · exact Or.inl h
    · exact Or.inl hx'
  | absent => exact Or.inl hx
  | failed => exact Or.inl hx

/-- (c) `settle_begun`: a begun record whose append was lost leaves `begun` at once, so it defers none of home's own
batches, while the gate is left as it is. -/
def settleBegun (begun vs : List Nat) : List Nat := begun.filter (fun b => decide (b ∉ vs))

theorem a_lost_begun_record_stops_deferring_at_once {begun vs : List Nat} {v : Nat} (hv : v ∈ vs) :
    v ∉ settleBegun begun vs := by
  intro h
  exact of_decide_eq_true (List.mem_filter.mp h).2 hv

/-! ## Controls -/

namespace Controls

/-- Mutation: home's own global write granted without arming its version. -/
def armUnarmed (v : Nat) (g : Gate) : Gate := { g with outstanding := v :: g.outstanding }

theorem leaving_v_unarmed_grants_a_shard_above_it :
    mayGrant 1 (armUnarmed 5 ⟨[], []⟩).armed = true ∧ mayGrant 1 (arm 5 ⟨[], []⟩).armed = false := by
  decide

/-- Mutation: the record ships as the request asked, whatever the decision. -/
def shipsRequested (w : Timed) (granted : Nat) : Bool := gates w.effects

def lateDefinition : Timed := { before := some 5, sample := 3, effects := [.define] }

theorem shipping_an_expired_record_sends_a_refused_definition :
    shipsRequested lateDefinition 6 = true ∧ ships (decideAt lateDefinition 6).2 = false := by
  decide

/-- Mutation: a replay folds the request's effects of an expired record. -/
def replayFoldsRequested (w : Timed) (granted : Nat) : List Eff := globalFold w.effects

theorem folding_an_expired_record_s_effects_disagrees_with_the_live_shard :
    replayFoldsRequested lateDefinition 6 = [.define] ∧ liveApplies (decideAt lateDefinition 6).2 = [] := by
  decide

/-- Mutation: the deadline judged at the writer's sample alone, not at the granted time. -/
def expiredAtSample (w : Timed) : Bool :=
  match w.before with
  | some b => decide (b ≤ w.sample)
  | none => false

theorem judging_at_the_sample_admits_a_write_granted_past_its_deadline :
    expiredAtSample lateDefinition = false ∧ expired lateDefinition 6 = true := by
  decide

/-- Mutation: a landing settles only its own version, so a hole of home's below it stays armed. -/
def settledWithoutPassing (outstanding : List Nat) : Event → List Nat
  | .land w => [w]
  | e => settled outstanding e

theorem not_passing_keeps_a_hole_armed_for_ever :
    settle [3] (settledWithoutPassing [3] (.land 5)) = [3] ∧ (step ⟨[3], [3]⟩ (.land 5)).armed = [] := by
  decide

/-- Mutation: `folds_on_shards` without its metadata clause (or `ships_to_shards` shipping only what gates): a
retention-only record is then folded by a replay and never shipped. -/
def shipsGatingOnly (effects : List Eff) : Bool := gates effects

def liveAppliesGatingOnly (effects : List Eff) : List Eff := if shipsGatingOnly effects then globalFold effects else []

theorem shipping_only_what_gates_disagrees_on_a_retention_only_record :
    liveAppliesGatingOnly [.retention] = [] ∧ replayFolds [.retention] = [.retention] ∧
      liveApplies [.retention] = [.retention] := by
  decide

/-- Mutation: the `Err` arm settles the lost version (`settle_home` for `settle_begun`), the behaviour before
1169e281fd. A frame that did land then opens the gate, and a shard is granted above it without receiving it. -/
def settledLostOpening (outstanding : List Nat) : Event → List Nat
  | .lost vs => vs
  | e => settled outstanding e

theorem settling_a_lost_global_grants_a_shard_above_a_frame_that_landed :
    mayGrant 1 (settle [5] (settledLostOpening [5] (.lost [5]))) = true ∧
      mayGrant 1 (step ⟨[5], [5]⟩ (.lost [5])).armed = false := by
  decide

/-- Mutation: a read back never settles (no `settle_home` after recovery): the gate then stays shut for ever. -/
def settledNeverAfterReadBack (outstanding : List Nat) : Event → List Nat
  | .readBack _ _ => []
  | e => settled outstanding e

theorem never_settling_after_a_read_back_shuts_the_gate_for_ever :
    mayGrant 1 (settle [5] (settledNeverAfterReadBack [] (.readBack 5 .absent))) = false ∧
      mayGrant 1 (step ⟨[5], []⟩ (.readBack 5 .absent)).armed = true := by
  decide

/-- Mutation: a found frame is not pushed to the shipped list; a shard then never receives a record that landed. -/
def recoverGlobalsDropping (globals : List Nat) (v : Nat) (r : ReadBack) (shipsAt : Nat → Bool) : List Nat := globals

theorem dropping_the_push_loses_a_landed_record :
    recoverGlobalsDropping [2] 5 .found (fun _ => true) = [2] ∧
      recoverGlobals [2] 5 .found (fun _ => true) = [2, 5] := by
  decide

/-- Mutation: a resumed home ships every frame of home's. -/
def resumeEverything (homeFrames : List Nat) (shipsAt : Nat → Bool) : List Nat := isort homeFrames

theorem a_resume_that_ships_everything_differs :
    resumeEverything [2, 4] (fun v => decide (v = 4)) = [2, 4] ∧
      resumeGlobals [2, 4] (fun v => decide (v = 4)) = [4] := by
  decide

end Controls

end RTDB.Multi.TimedGlobal
