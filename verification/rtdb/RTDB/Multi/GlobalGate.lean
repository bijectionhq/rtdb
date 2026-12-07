import Std
import RTDB.Multi.LostOwn
import RTDB.Writer.Sequencer

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 V6 (§4 "Writes never stall on another shard", §10): the global-record gate holds for shards other than home and
never for home.

(a) While any home version that holds, or may hold, a global record of the visible class is armed (uncommitted and
unreleased), no grant to a shard other than home is handed out, and the sequencer refuses one at or above the oldest such
version (`GlobalGate::Shard`'s ceiling).
(b) A grant to home never waits on a global record (`GlobalGate::Owner` has no ceiling).
(c) Every committed global record above a shard's `globals_through` ships with its next grant, and the shard writer folds
every shipped record (`take_granted`) before it decides at the grant: its applied mark then covers every committed global
record.
(d) A global record leaves home's list only once every placed shard has applied it; a placed shard that never asked
counts as having applied none.
(e) Each version granted at a batch is a frame of its decision or released (`decide_granted`), and home settles both a
refused batch's versions and an accepted batch's frames and released versions (`settle_home`, `Home::release`): an armed
version left unwritten opens the gate whether its decision answered, failed or its attempt failed before submission.
(f) At N = 1 the writer's grant takes the owner gate, which never stops a grant (`RTDB.Writer.Sequencer`).

Production correspondence (`shells/global-gate.json`):
- `rust/crates/writer/src/multi/sequencer.rs`: `GlobalGate::{Owner, Shard}`, `GlobalGate::ceiling`, the ceiling check in
  `Sequencer::grant_on` (`RTDB.Writer.Sequencer.Gate`).
- `rust/crates/writer/src/multi/shard/home.rs`: `Home::{grant_for, grant_slot_for}` (`mayGrant`, `grantShips`),
  `Home::begin_record` and `grant_for`'s arming of home's own global write, `HomeState::settle_home` (`settle`),
  `Home::append_group` (settling, and `globals.push` of each committed record that ships), `Home::release`.
- `rust/crates/writer/src/multi/shard/writer.rs`: `ShardWriter::decide_granted` (`planAll`; `take_granted` first,
  `appliedAfter`), `may_gate` in `attempt`'s asks.
- `rust/crates/writer/src/multi.rs`: `Speculation::grant` with `GlobalGate::Owner`.

Versions and shards are naturals; home is shard 0.
-/

namespace RTDB.Multi.GlobalGate

open RTDB.Multi.LostOwn (foldl_min_le_mem)

/-- `ShardId::HOME`. -/
def home : Nat := 0

/-! ## (a), (b) The gate -/

/-- `grant_for`'s `gate == GlobalGate::Owner || state.armed.is_empty()`: whether the grant is handed out now rather than
waiting for the armed records to commit or be released. -/
def mayGrant (shard : Nat) (armed : List Nat) : Bool := decide (shard = home) || armed.isEmpty

theorem a_shard_waits_while_a_global_record_is_armed {shard g : Nat} {armed : List Nat} (notHome : shard ≠ home)
    (pending : g ∈ armed) : mayGrant shard armed = false := by
  unfold mayGrant
  cases armed with
  | nil => cases pending
  | cons a rest => simp [notHome]

theorem home_never_waits_on_a_global_record (armed : List Nat) : mayGrant home armed = true := by
  simp [mayGrant]

/-- The sequencer's own check behind the wait: a shard's grant whose last version reaches the oldest uncommitted global
record is refused. -/
theorem a_shard_grant_reaching_an_uncommitted_global_is_refused {g last : Nat} (positive : 0 < g) (reaches : g ≤ last) :
    (RTDB.Writer.Sequencer.Gate.shard (some g)).passes last = true := by
  simp only [RTDB.Writer.Sequencer.Gate.passes, RTDB.Writer.Sequencer.Gate.ceiling, decide_eq_true_eq]
  omega

theorem home_s_gate_never_stops_a_grant (last : Nat) : RTDB.Writer.Sequencer.Gate.owner.passes last = false :=
  RTDB.Writer.Sequencer.the_owner_gate_never_stops_a_grant last

/-! ## (c), (d) Shipping and keeping the committed global records -/

/-- `.min().unwrap_or(state.appended)` over the placed shards' applied marks. -/
def oldest (placed : List Nat) (applied : Nat → Nat) (appended : Nat) : Nat :=
  match placed.map applied with
  | [] => appended
  | a :: rest => (a :: rest).foldl min a

theorem oldest_le {placed : List Nat} {applied : Nat → Nat} {appended s : Nat} (hs : s ∈ placed) :
    oldest placed applied appended ≤ applied s := by
  have mem : applied s ∈ placed.map applied := List.mem_map.mpr ⟨s, hs, rfl⟩
  unfold oldest
  revert mem
  cases placed.map applied with
  | nil =>
    intro mem
    cases mem
  | cons a rest =>
    intro mem
    exact foldl_min_le_mem (a :: rest) a (applied s) mem

/-- `globals_applied` once the grant's ask is recorded: the asking shard at its `globals_through`, every other shard as
it last asked, and a shard that never asked at `0` (`unwrap_or(Version(0))`). -/
def appliedAfterAsk (asked : Nat → Option Nat) (shard through : Nat) (s : Nat) : Nat :=
  (if s = shard then some through else asked s).getD 0

/-- What a grant hands the asking shard and what home keeps. -/
structure Shipping where
  shipped : List Nat
  kept : List Nat

/-- `grant_for`: record the ask, ship every committed global record above the shard's mark, keep those above the oldest
mark of any placed shard. -/
def grantShips (placed : List Nat) (asked : Nat → Option Nat) (appended : Nat) (globals : List Nat)
    (shard through : Nat) : Shipping :=
  { shipped := globals.filter (fun g => decide (through < g)),
    kept := globals.filter (fun g => decide (oldest placed (appliedAfterAsk asked shard through) appended < g)) }

theorem every_committed_global_above_the_shard_s_mark_ships {placed : List Nat} {asked : Nat → Option Nat}
    {appended : Nat} {globals : List Nat} {shard through g : Nat} (held : g ∈ globals) (above : through < g) :
    g ∈ (grantShips placed asked appended globals shard through).shipped := by
  show g ∈ globals.filter (fun g => decide (through < g))
  rw [List.mem_filter]
  exact ⟨held, decide_eq_true above⟩

theorem a_global_leaves_home_only_once_every_placed_shard_applied_it {placed : List Nat} {asked : Nat → Option Nat}
    {appended : Nat} {globals : List Nat} {shard through g : Nat} (held : g ∈ globals)
    (dropped : g ∉ (grantShips placed asked appended globals shard through).kept) :
    ∀ s ∈ placed, g ≤ appliedAfterAsk asked shard through s := by
  intro s hs
  have notKept : ¬ (oldest placed (appliedAfterAsk asked shard through) appended < g) := by
    intro lt
    apply dropped
    show g ∈ globals.filter (fun g => decide (oldest placed (appliedAfterAsk asked shard through) appended < g))
    rw [List.mem_filter]
    exact ⟨held, decide_eq_true lt⟩
  have le := oldest_le (appended := appended) hs (applied := appliedAfterAsk asked shard through)
  omega

theorem foldl_max_ge (l : List Nat) : ∀ (start : Nat), start ≤ l.foldl max start := by
  induction l with
  | nil =>
    intro start
    exact Nat.le_refl _
  | cons x rest ih =>
    intro start
    rw [List.foldl_cons]
    exact Nat.le_trans (Nat.le_max_left start x) (ih (max start x))

theorem foldl_max_ge_mem (l : List Nat) : ∀ (start v : Nat), v ∈ l → v ≤ l.foldl max start := by
  induction l with
  | nil =>
    intro start v h
    cases h
  | cons x rest ih =>
    intro start v h
    rw [List.foldl_cons]
    rcases List.mem_cons.mp h with hx | hr
    · rw [hx]
      exact Nat.le_trans (Nat.le_max_right start x) (foldl_max_ge rest (max start x))
    · exact ih (max start x) v hr

/-- `take_granted`, then the decisions: the shard's applied mark once it folded the shipped records, each of which
`apply_global` takes above its mark. -/
def appliedAfter (through : Nat) (shipped : List Nat) : Nat := shipped.foldl max through

/-- Before it decides at its grant, the shard has applied every committed global record home holds. -/
theorem a_shard_has_applied_every_committed_global_before_it_decides {placed : List Nat} {asked : Nat → Option Nat}
    {appended : Nat} {globals : List Nat} {shard through g : Nat} (held : g ∈ globals) :
    g ≤ appliedAfter through (grantShips placed asked appended globals shard through).shipped := by
  unfold appliedAfter
  by_cases above : through < g
  · exact foldl_max_ge_mem _ through g (every_committed_global_above_the_shard_s_mark_ships held above)
  · exact Nat.le_trans (by omega) (foldl_max_ge _ through)

/-! ## (e) An armed version left unwritten opens the gate -/

/-- `settle_home`: the versions home will not append leave the armed set. -/
def settle (armed versions : List Nat) : List Nat := armed.filter (fun a => decide (a ∉ versions))

theorem a_settled_version_leaves_the_gate {armed versions : List Nat} {v : Nat} (hv : v ∈ versions) :
    v ∉ settle armed versions := by
  intro h
  unfold settle at h
  rw [List.mem_filter] at h
  exact (of_decide_eq_true h.2) hv

/-- How a granted request's decision ended in `decide_granted`. -/
inductive Decided where
  | append
  | answer
  | notYet
  | failed
  | moved
  deriving DecidableEq, Repr

/-- A granted version: a frame when its decision appends, else released. -/
def placeVersion : Decided → Nat → List Nat × List Nat
  | .append, v => ([v], [])
  | _, v => ([], [v])

/-- `decide_granted`'s frames and released versions over a batch. -/
def planAll : List (Decided × Nat) → List Nat × List Nat
  | [] => ([], [])
  | (d, v) :: rest => ((placeVersion d v).1 ++ (planAll rest).1, (placeVersion d v).2 ++ (planAll rest).2)

theorem placed_or_released (d : Decided) (v : Nat) : v ∈ (placeVersion d v).1 ++ (placeVersion d v).2 := by
  cases d <;> simp [placeVersion]

theorem every_granted_version_is_a_frame_or_released :
    ∀ (ds : List (Decided × Nat)) (d : Decided) (v : Nat), (d, v) ∈ ds → v ∈ (planAll ds).1 ++ (planAll ds).2 := by
  intro ds
  induction ds with
  | nil =>
    intro d v h
    cases h
  | cons x rest ih =>
    intro d v h
    obtain ⟨d', v'⟩ := x
    have joined : ∀ w, w ∈ (placeVersion d' v').1 ++ (placeVersion d' v').2 ∨ w ∈ (planAll rest).1 ++ (planAll rest).2 →
        w ∈ (planAll ((d', v') :: rest)).1 ++ (planAll ((d', v') :: rest)).2 := by
      intro w hw
      show w ∈ ((placeVersion d' v').1 ++ (planAll rest).1) ++ ((placeVersion d' v').2 ++ (planAll rest).2)
      rcases hw with hw | hw
      · rcases List.mem_append.mp hw with h1 | h2
        · exact List.mem_append.mpr (Or.inl (List.mem_append.mpr (Or.inl h1)))
        · exact List.mem_append.mpr (Or.inr (List.mem_append.mpr (Or.inl h2)))
      · rcases List.mem_append.mp hw with h3 | h4
        · exact List.mem_append.mpr (Or.inl (List.mem_append.mpr (Or.inr h3)))
        · exact List.mem_append.mpr (Or.inr (List.mem_append.mpr (Or.inr h4)))
    rcases List.mem_cons.mp h with same | later
    · have hv : v = v' := (Prod.mk.inj same).2
      rw [hv]
      exact joined v' (Or.inl (placed_or_released d' v'))
    · exact joined v (Or.inr (ih d v later))

/-- Home settles a batch's frames and released versions, whether it refuses the batch or appends it (and an append whose
outcome is lost settles its frames too): every granted version of the batch leaves the gate, however its decision
ended. -/
theorem every_granted_version_leaves_the_gate (armed : List Nat) (ds : List (Decided × Nat)) (d : Decided) (v : Nat)
    (granted : (d, v) ∈ ds) : v ∉ settle armed ((planAll ds).1 ++ (planAll ds).2) :=
  a_settled_version_leaves_the_gate (every_granted_version_is_a_frame_or_released ds d v granted)

/-! ## Controls -/

namespace Controls

/-- Mutation: a shard granted while a global record is armed. -/
def mayGrantIgnoringTheGate (shard : Nat) (armed : List Nat) : Bool := true

theorem granting_past_an_armed_global_lets_a_shard_decide_above_it :
    mayGrantIgnoringTheGate 1 [5] = true ∧ mayGrant 1 [5] = false := by
  decide

/-- Mutation: home gated on its own global records, which commit only after its grant: home waits on itself. -/
def mayGrantGatingHome (shard : Nat) (armed : List Nat) : Bool := armed.isEmpty

theorem gating_home_deadlocks_on_its_own_record :
    mayGrantGatingHome home [5] = false ∧ mayGrant home [5] = true := by
  decide

/-- Mutation: the oldest mark over the shards that asked only; a placed shard that never asked is skipped. -/
def oldestOfAsked (placed : List Nat) (asked : Nat → Option Nat) (appended : Nat) : Nat :=
  match placed.filterMap asked with
  | [] => appended
  | a :: rest => (a :: rest).foldl min a

def asked : Nat → Option Nat := fun s => if s = 1 then some 9 else none

theorem skipping_a_shard_that_never_asked_trims_a_global_it_never_applied :
    [5].filter (fun g => decide (oldestOfAsked [1, 2] asked 0 < g)) = [] ∧
      (grantShips [1, 2] asked 0 [5] 1 9).kept = [5] := by
  decide

/-- Mutation: an answered decision's version neither written nor released: it stays armed. -/
def placeVersionDroppingAnswers : Decided → Nat → List Nat × List Nat
  | .append, v => ([v], [])
  | .answer, _ => ([], [])
  | _, v => ([], [v])

theorem dropping_an_answer_s_release_keeps_the_gate_shut :
    settle [4] ((placeVersionDroppingAnswers .answer 4).1 ++ (placeVersionDroppingAnswers .answer 4).2) = [4] ∧
      settle [4] ((planAll [(.answer, 4)]).1 ++ (planAll [(.answer, 4)]).2) = [] := by
  decide

/-- Mutation: a shard deciding before it folds the shipped records stays below a committed global. -/
theorem deciding_before_folding_the_shipped_records_misses_one :
    appliedAfter 2 [] < 5 ∧ 5 ≤ appliedAfter 2 (grantShips [1] asked 0 [5] 1 2).shipped := by
  decide

end Controls

end RTDB.Multi.GlobalGate
