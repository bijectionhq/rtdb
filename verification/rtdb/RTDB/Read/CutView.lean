import Logkeeper.Catalog

set_option autoImplicit false

/-!
# RTDB.Read.CutView

The cut view's admission (`spec/read.allium`, `CutView` CV1, CV3) over log
positions: a read selects a cut `c` of the retained interval `[floor, head]`.
A cut below the floor in force is retired; a cut past the head the view
replayed is ahead; every other cut is admitted.

Rust owner: `rtdb_value::cut_selection::{cut_retired, cut_ahead, select_cut}`
(RTDB Link area `cut_view`, Verus area `cut_view`). Every cut read's floor
and head check calls it: `rtdb_database::read::{require_floor, MinCut::admits}`,
`rtdb_history::basis` (`select_basis`), `rtdb_fold_persisted::history::retention`
(`check_retained_version`), `rtdb_database::{held_read, read_capture, visibility}`.

Bijection states the boundary law over this carrier
(`Bijection.Laws.Boundary.CutView`): the view is a selection of a kernel `Cut`.

Laws:
* `select_admitted_iff`: admitted exactly inside `[floor, head]`;
* `order_irrelevant`: on a well-formed interval (`floor ≤ head + 1`, every
  retained interval), checking the head first gives the same verdict, so no
  opener's order of checks is a decision;
* `stricter_floor`: a higher floor admits only cuts a lower one admits, so a
  floor re-read after the replay (`h' ≥ h`) can only refuse more (CV6);
* `Controls.unordered_needs_wellformed`: on an inverted interval the two
  orders disagree, so `order_irrelevant` needs its premise;
* `epochSelect` (`select_epoch_spec`): freshness is the same selection whose
  coordinate is the epoch, floor and head the expected epoch
  (`epoch_admitted_iff`, `epoch_retired_iff`, `epoch_ahead_iff`); the catalog
  instance and the composition with the epoch history are `RTDB.Read.EpochView`.
-/

namespace RTDB.Read.CutView

/-- What a cut view decides of a requested cut (`CutSelection`). -/
inductive Selection where
  | admitted
  | retired
  | ahead
  deriving DecidableEq, Repr

/-- CV1 (`cut_retired_spec`). -/
def retired (floor position : Nat) : Bool := decide (position < floor)

/-- CV3 (`cut_ahead_spec`). -/
def ahead (head position : Nat) : Bool := decide (head < position)

/-- The one selection (`select_cut_spec`): retired first, then ahead. -/
def select (floor head position : Nat) : Selection :=
  if retired floor position then .retired else if ahead head position then .ahead else .admitted

/-- The same checks, head first. -/
def selectHeadFirst (floor head position : Nat) : Selection :=
  if ahead head position then .ahead else if retired floor position then .retired else .admitted

theorem select_admitted_iff (floor head position : Nat) :
    select floor head position = .admitted ↔ floor ≤ position ∧ position ≤ head := by
  unfold select retired ahead
  by_cases a : position < floor
  · simp [a] <;> omega
  · by_cases b : head < position <;> simp [a, b] <;> omega

theorem select_retired_iff (floor head position : Nat) :
    select floor head position = .retired ↔ position < floor := by
  unfold select retired ahead
  by_cases a : position < floor
  · simp [a]
  · by_cases b : head < position <;> simp [a, b] <;> omega

theorem order_irrelevant {floor head : Nat} (wf : floor ≤ head + 1) (position : Nat) :
    select floor head position = selectHeadFirst floor head position := by
  unfold select selectHeadFirst retired ahead
  by_cases a : position < floor
  · have b : ¬ head < position := by omega
    simp [a, b]
  · by_cases b : head < position <;> simp [a, b]

theorem stricter_floor {floor floor' head position : Nat} (le : floor ≤ floor')
    (h : select floor' head position = .admitted) : select floor head position = .admitted := by
  rw [select_admitted_iff] at *
  omega

theorem longer_head {floor head head' position : Nat} (le : head ≤ head')
    (h : select floor head position = .admitted) : select floor head' position = .admitted := by
  rw [select_admitted_iff] at *
  omega

/-- An epoch expectation is a cut view whose coordinate is the epoch
(`select_epoch_spec`, `rtdb_value::epochs::StructuralEpochs::check`): the
expected epoch is both its floor and its head, and its position is the epoch in
force at the read's cut. -/
def epochSelect (expected observed : Nat) : Selection := select expected expected observed

/-- An epoch is admitted exactly at the expected epoch. -/
theorem epoch_admitted_iff (expected observed : Nat) :
    epochSelect expected observed = .admitted ↔ observed = expected := by
  unfold epochSelect
  rw [select_admitted_iff]
  constructor
  · intro h
    omega
  · intro h
    omega

/-- Below the floor: the cut is older than what the caller derived from. -/
theorem epoch_retired_iff (expected observed : Nat) :
    epochSelect expected observed = .retired ↔ observed < expected :=
  select_retired_iff expected expected observed

/-- Past the head: a change advanced the epoch since the caller derived. -/
theorem epoch_ahead_iff (expected observed : Nat) :
    epochSelect expected observed = .ahead ↔ expected < observed := by
  unfold epochSelect select retired ahead
  by_cases a : observed < expected
  · have b : ¬ expected < observed := by omega
    simp [a, b]
  · by_cases b : expected < observed <;> simp [a, b]

/-- A selected local row may have an ancestor origin only through the
minimum birth cut on the path from that ancestor. -/
def onHistory (same : Bool) (inherited : Option Nat) (position : Nat) : Prop :=
  same = true ∨ ∃ cap, inherited = some cap ∧ position ≤ cap

theorem inherited_iff (cap position : Nat) :
    onHistory false (some cap) position ↔ position ≤ cap := by
  simp [onHistory]

theorem unrelated_refused (position : Nat) : ¬ onHistory false none position := by
  simp [onHistory]

theorem regrowth_cannot_restore (cap position head : Nat)
    (lost : cap < position) (regrown : position ≤ head) :
    select 0 head position = .admitted ∧ ¬ onHistory false (some cap) position :=
  ⟨(select_admitted_iff _ _ _).mpr ⟨Nat.zero_le _, regrown⟩,
    fun h => (Nat.not_le_of_lt lost) ((inherited_iff _ _).mp h)⟩

/-- A restored session joins versions only at the selected database key.
A foreign acknowledgment cannot make a locally admissible read wait. -/
theorem restored_floor (db source floor incoming head position : Nat) :
    select (if db = source then max floor incoming else floor) head position = .admitted ↔
      select floor head position = .admitted ∧ (db = source → incoming ≤ position) := by
  simp only [select_admitted_iff]
  split <;> omega

/-- Crossing a second fork intersects the prefix already inherited.
The receiving line may have advanced arbitrarily far in the meantime. -/
theorem fork_descent (first second position : Nat) :
    onHistory false (some (min first second)) position ↔
      onHistory false (some first) position ∧ onHistory false (some second) position := by
  simp only [inherited_iff, Nat.le_min]

/-- Selection inside the parent bounds does not establish survival.
Each retained restore link separately excludes its open interval. -/
theorem fork_survival (floor head position cap marker : Nat) :
    select floor head position = .admitted ∧ ¬ (cap < position ∧ position < marker) ↔
      floor ≤ position ∧ position ≤ head ∧ (position ≤ cap ∨ marker ≤ position) := by
  rw [select_admitted_iff]
  omega

/-- Exact selection on a fixed database and fixed bounds.
An undo witness contains the first matching marker, cap and normalized
cap time. Otherwise the interval decides. All exact requests are in
domain, including refused ones. This concerns version selection before
opening time or page evidence. -/
theorem undo_reply_exact {W : Type} (floor head : Nat) (left right : Nat → Option W) :
    Logkeeper.Catalog.Factors.Equivalent
      (fun (undo : Nat → Option W) (p : Nat) =>
        some ((undo p).elim (Sum.inr (select floor head p)) Sum.inl : Sum W Selection))
      left right ↔ left = right := by
  constructor
  · intro same
    funext p
    have answer := Option.some.inj (same p)
    have recovered := congrArg (Sum.elim some (fun _ : Selection => (none : Option W))) answer
    cases hl : left p <;> cases hr : right p <;> simp [hl, hr, Option.elim] at recovered ⊢
    exact recovered
  · rintro rfl p
    rfl

namespace Historical

/-- Streaming adjacency in recorded order. The empty suffix must finish
exactly at the independent upper bound, including the wide endpoint 2^64. -/
def chain (start stop : Nat) : List (Nat × Nat) → Bool
  | [] => decide (start = stop)
  | (lo, hi) :: rest =>
    decide (lo = start ∧ start < hi ∧ hi ≤ stop) && chain hi stop rest

def covers (start stop : Nat) (parts : List (Nat × Nat)) : Bool :=
  decide (start < stop) && chain start stop parts

/-- Count occurrences, so even identical repeated intervals count twice. -/
def hits (cell : Nat) : List (Nat × Nat) → Nat
  | [] => 0
  | (lo, hi) :: rest => (if lo ≤ cell ∧ cell < hi then 1 else 0) + hits cell rest

private theorem chain_exact {start stop : Nat} {parts : List (Nat × Nat)}
    (h : chain start stop parts = true) (cell : Nat) :
    hits cell parts = if start ≤ cell ∧ cell < stop then 1 else 0 := by
  induction parts generalizing start with
  | nil =>
    simp [chain] at h
    subst start
    simp only [hits]
    split <;> omega
  | cons part rest ih =>
    obtain ⟨lo, hi⟩ := part
    simp only [chain, Bool.and_eq_true, decide_eq_true_eq] at h
    obtain ⟨⟨same, advances, bounded⟩, tail⟩ := h
    subst lo
    rw [hits, ih tail]
    by_cases first : start ≤ cell ∧ cell < hi <;>
      by_cases later : hi ≤ cell ∧ cell < stop <;>
      by_cases inside : start ≤ cell ∧ cell < stop <;>
      simp [first, later, inside] <;> omega

theorem covers_exact {start stop : Nat} {parts : List (Nat × Nat)}
    (h : covers start stop parts = true) (cell : Nat) :
    hits cell parts = if start ≤ cell ∧ cell < stop then 1 else 0 := by
  simp only [covers, Bool.and_eq_true] at h
  exact chain_exact h.2 cell

/-- The selected database supplies one ordering authority through the
admitted schema inventory. Home also holds the separate non-cell tables. -/
def singleLog (placed : Bool) : Option Nat := if placed then none else some 0

theorem singleLog_iff (placed : Bool) (owner : Nat) :
    singleLog placed = some owner ↔ placed = false ∧ owner = 0 := by
  cases placed <;> simp [singleLog, eq_comm]

/-- At the writer's durable row root, staged writes can extend the line
only without changing database or the latest retained restore marker. -/
structure Prefix where
  database : Nat
  position : Nat
  time : Int
  marker : Option Nat
  placed : Bool
  deriving DecidableEq

def extension (root suffix : Prefix) (last : Option (Nat × Int)) : Bool :=
  decide (singleLog root.placed = some 0 ∧ singleLog suffix.placed = some 0 ∧
    root.database = suffix.database ∧ root.position < suffix.position ∧ root.marker = suffix.marker ∧
    last = some (suffix.position, suffix.time))

theorem extension_iff (root suffix : Prefix) (last : Option (Nat × Int)) :
    extension root suffix last = true ↔
      root.placed = false ∧ suffix.placed = false ∧ root.database = suffix.database ∧
      select (root.position + 1) suffix.position suffix.position = .admitted ∧
      root.marker = suffix.marker ∧ last = some (suffix.position, suffix.time) := by
  have step : root.position + 1 ≤ suffix.position ↔ root.position < suffix.position := by omega
  simp [extension, singleLog_iff, select_admitted_iff, step]

/-- The owner's cut is an observation, never a replacement predecessor.
Lease expiry may refine the refusal reason but cannot yield a partition. -/
inductive Pin where
  | whole
  | missing (owner : Nat)
  | observed (owner : Nat) (atCut : Prefix) (held : Bool)

def partition (selected : Prefix) (database : Nat) (whole : Bool) (pin : Pin) :
    Option Prefix :=
  match pin with
  | .whole =>
    if singleLog selected.placed = some 0 ∧ selected.database = database ∧ whole = true
    then some selected else none
  | .missing _ | .observed .. => none

theorem partition_iff (selected result : Prefix) (database : Nat) (whole : Bool) (pin : Pin) :
    partition selected database whole pin = some result ↔
      selected.placed = false ∧ selected.database = database ∧ whole = true ∧
      pin = .whole ∧ selected = result := by
  cases pin with
  | whole =>
    by_cases clear : selected.placed = false <;>
      by_cases same : selected.database = database <;>
      cases whole <;> simp [partition, singleLog_iff, clear, same]
  | missing => simp [partition]
  | observed => simp [partition]

theorem whole_exact (selected : Prefix) (h : selected.placed = false)
    (cell : Nat) (inside : cell < 2 ^ 64) :
    partition selected selected.database true .whole = some selected ∧
    hits cell [(0, 2 ^ 64)] = 1 := by
  refine ⟨(partition_iff selected selected selected.database true .whole).mpr ⟨h, rfl, rfl, rfl, rfl⟩, ?_⟩
  have full : covers 0 (2 ^ 64) [(0, 2 ^ 64)] = true := by decide
  simpa [inside] using covers_exact full cell

/-- Even when the original cut survives a restore, its staged extension
cannot use the new fold. The old selection itself remains unchanged. -/
theorem restore_separates (root suffix : Prefix) (last : Option (Nat × Int))
    (clear : root.placed = false) (changed : root.marker ≠ suffix.marker) :
    partition root root.database true .whole = some root ∧ extension root suffix last = false := by
  refine ⟨(partition_iff root root root.database true .whole).mpr
    ⟨clear, rfl, rfl, rfl, rfl⟩, ?_⟩
  simp [extension, changed]

/-- At position 3 the cell either belonged to 1 until the handoff at 5,
or belonged to 2 throughout. Observing owner 2 at 6 and its live lease
cannot distinguish the two histories. These are candidate histories only. -/
theorem moved_owner_hidden (observe : Nat → Bool → Nat) :
    let moved := fun p : Nat => if p < 5 then 1 else 2
    let stayed := fun _ : Nat => 2
    ¬ (observe (moved 6) true = moved 3 ∧ observe (stayed 6) true = stayed 3) := by
  change ¬ (observe 2 true = 1 ∧ observe 2 true = 2)
  omega

theorem refusal_controls :
    covers 0 8 [(0, 3), (3, 8)] = true ∧ covers 0 8 [] = false ∧
    covers 0 8 [(0, 3)] = false ∧ covers 0 8 [(3, 8), (0, 3)] = false ∧
    covers 0 8 [(0, 3), (0, 3), (3, 8)] = false ∧
    extension ⟨1, 3, 100, none, false⟩ ⟨1, 10, 100, some 10, false⟩ (some (10, 100)) = false ∧
    partition ⟨1, 3, 100, none, false⟩ 1 true (.observed 0 ⟨1, 3, 100, none, false⟩ true) = none := by
  decide

end Historical

/-- History tests the newest links first. The cap and marker themselves survive. -/
def classify (floor head pos : Nat) : List (Nat × Nat) → Sum (Nat × Nat) Selection
  | [] => .inr (select floor head pos)
  | link :: tail =>
    if link.1 < pos ∧ pos < link.2 then .inl link else classify floor head pos tail

theorem restore_precedes_collection (floor head pos cap marker : Nat)
    (tail : List (Nat × Nat)) (inside : cap < pos ∧ pos < marker) :
    classify floor head pos ((cap, marker) :: tail) = .inl (cap, marker) := by
  simp [classify, inside]

theorem history_admitted_iff (floor head pos : Nat) (links : List (Nat × Nat)) :
    classify floor head pos links = .inr .admitted ↔
      (∀ link ∈ links, ¬ (link.1 < pos ∧ pos < link.2)) ∧ floor ≤ pos ∧ pos ≤ head := by
  induction links with
  | nil => simp [classify, select_admitted_iff]
  | cons link tail ih =>
    by_cases hit : link.1 < pos ∧ pos < link.2
    · simp only [classify, ite_eq_left hit, reduceCtorEq, false_iff, List.forall_mem_cons]
      intro h
      exact h.1.1 hit
    · rw [classify, ite_eq_right hit, ih, List.forall_mem_cons]
      simp only [hit, not_false_eq_true, true_and]

namespace Controls

theorem undone_marker :
    select 0 14 10 = .admitted ∧ ¬ ((10 : Nat) ≤ 3 ∨ 13 ≤ (10 : Nat)) := by decide

theorem foreign_floor :
    select (if (1 : Nat) = 2 then max 5 35 else 5) 5 5 = .admitted ∧
      select (max 5 35) 5 5 = .retired := by decide

theorem reused_position :
    onHistory true none 35 ∧ ¬ onHistory false (some 23) 35 ∧
      select 0 35 35 = .admitted := by
  exact ⟨Or.inl rfl, (regrowth_cannot_restore 23 35 35 (by decide) (by decide)).2, by decide⟩


/-- On an inverted interval (floor 5 above head 2), cut 3 is retired by one
order and ahead by the other. -/
theorem unordered_needs_wellformed :
    select 5 2 3 = .retired ∧ selectHeadFirst 5 2 3 = .ahead := by decide

/-- Elaborated soundness: a cut below the floor refuses. -/
theorem below_floor_retired : select 10 20 9 = .retired := by decide

/-- Elaborated completeness: the floor itself and the head itself are admitted. -/
theorem ends_admitted : select 10 20 10 = .admitted ∧ select 10 20 20 = .admitted := by decide

/-- Raising the epoch view's head past the expected epoch admits an epoch a
change advanced since; lowering its floor admits an older one. `epochSelect`
refuses both, so each of its bounds is needed. -/
theorem epoch_needs_both_bounds :
    select 4 5 5 = .admitted ∧ epochSelect 4 5 = .ahead ∧
      select 3 4 3 = .admitted ∧ epochSelect 4 3 = .retired := by decide

end Controls

end RTDB.Read.CutView
