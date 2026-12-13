import Std
import RTDB.Multi.LostOwn
import RTDB.Multi.GlobalGate

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 V8 (§8 merge, park; §9 split steps 2-5; V5, V6): a split's handoff gives the receiver the giver's state for the
moved places.

For a `Place{R -> (B, epoch)}` at version `v` moving places `R` from giver `H` to receiver `B`:
(a) once `H` applied the `Place` it routes no request anchored in `R` (`rtdb.shard/moved`), so every version above `v`
that `H` decides lies outside `R`;
(b) `B` adopts only once home holds `H` complete through `v` (`Home::complete_through`), else it is refused Busy;
(c) `B`'s state after `adopt` is `H`'s root plus `H`'s frames in `(frontier, v]`, each restricted to the places `B` owns
once the handoff lands; restricted to `R` it equals `H`'s state at `v`, and by (a) at every later version;
(d) `Adopted` is idempotent, keyed by `v`: a second `adopt` appends nothing;
(e) the `Adopted` reference `[first, last]` spans the `Place` and every frame of the tail, wherever home's arrival-order
log put them;
(f) `Adopted` never masks, commits beyond an erasure, and (being neither a definition, a placement nor masking) its
appender is never armed: it gates no grant (`RTDB.Multi.GlobalGate` covers the gate);
(h) a merge's `take_back` refuses a tail holding a transaction at or below the receiver's head with nothing applied, so
`merge_into_home` flushes the giver and retries, and `retire` ends a shard only once it owns no place.
(g) At N = 1 no `Place` or `Adopted` is written and every other reserved kind stays refused: `RTDB.Writer.ShardRecords`.

Production correspondence (`shells/split-handoff.json`):
- `rust/crates/shard/src/multi/topology.rs`: `split`, `adopt`, `give_back`, `take_back`, `retire`,
  `merge_into_home`, `global_records`, `reference`.
- `rust/crates/shard/src/multi/writer/adoption.rs`: `ShardWriter::{apply_tail, append_adopted, adopted}`.
- `rust/crates/shard/src/owner/writer.rs`: `ShardWriter::route`.
- `rust/crates/tx/src/log_entry.rs`: `masking`, `commits_beyond_erasure` for `Adopted`.

A write is `(version, place)`; a state is the writes it has applied. Global records, interleaved by version in
`apply_tail`, are bound in the shell and not modelled here.
-/

namespace RTDB.Multi.SplitHandoff

open RTDB.Multi.LostOwn (foldl_min_le foldl_min_le_mem)
open RTDB.Multi.GlobalGate (foldl_max_ge foldl_max_ge_mem)

/-! ## (a) The giver routes nothing of `R` after the `Place` -/

/-- `ShardWriter::route`'s anchor check: the request runs only where the placement map puts its anchor. -/
def routes (owner : Nat → Nat) (shard anchor : Nat) : Bool := decide (owner anchor = shard)

/-- The placement map after `Place{R -> B}`. -/
def placed (owner : Nat → Nat) (inR : Nat → Bool) (receiver : Nat) : Nat → Nat :=
  fun p => if inR p then receiver else owner p

theorem after_the_place_the_giver_routes_nothing_of_the_moved_places {owner : Nat → Nat} {inR : Nat → Bool}
    {giver receiver anchor : Nat} (other : receiver ≠ giver) (moved : inR anchor = true) :
    routes (placed owner inR receiver) giver anchor = false := by
  unfold routes placed
  rw [ite_eq_left moved]
  exact decide_eq_false other

/-! ## (b) Adoption waits for the giver's completeness -/

/-- `adopt`'s guards, in order: already adopted answers nothing; an incomplete giver is refused Busy. -/
inductive Adoption where
  | already
  | incomplete
  | adopts
  deriving DecidableEq, Repr

def adoption (adopted : List Nat) (complete : Bool) (place : Nat) : Adoption :=
  if place ∈ adopted then .already else if complete then .adopts else .incomplete

theorem an_incomplete_giver_is_never_adopted {adopted : List Nat} {place : Nat} :
    adoption adopted false place ≠ .adopts := by
  unfold adoption
  by_cases h : place ∈ adopted
  · rw [ite_eq_left h]
    decide
  · rw [ite_eq_right h]
    decide

/-! ## (c) The receiver's state restricted to `R` is the giver's at `v` -/

theorem filterKeeps {α : Type} (p : α → Bool) (a : α) (l : List α) (h : p a = true) :
    (a :: l).filter p = a :: l.filter p := List.filter_cons_of_pos h

theorem filterDrops {α : Type} (p : α → Bool) (a : α) (l : List α) (h : ¬ p a = true) :
    (a :: l).filter p = l.filter p := List.filter_cons_of_neg h

theorem filter_filter_of_imp {α : Type} (p q : α → Bool) (imp : ∀ x, p x = true → q x = true) :
    ∀ (l : List α), (l.filter q).filter p = l.filter p := by
  intro l
  induction l with
  | nil => rfl
  | cons a rest ih =>
    by_cases hq : q a = true
    · rw [List.filter_cons_of_pos hq]
      by_cases hp : p a = true
      · rw [List.filter_cons_of_pos hp, List.filter_cons_of_pos hp, ih]
      · rw [List.filter_cons_of_neg hp, List.filter_cons_of_neg hp, ih]
    · have hp : ¬ p a = true := fun h => hq (imp a h)
      rw [List.filter_cons_of_neg hq, List.filter_cons_of_neg hp, ih]

theorem filter_eq_self_of_all {α : Type} (q : α → Bool) :
    ∀ (l : List α), (∀ x ∈ l, q x = true) → l.filter q = l := by
  intro l
  induction l with
  | nil => intro _; rfl
  | cons a rest ih =>
    intro all
    rw [List.filter_cons_of_pos (all a (List.mem_cons.mpr (Or.inl rfl)))]
    rw [ih (fun x hx => all x (List.mem_cons.mpr (Or.inr hx)))]

/-- `H`'s state at `v`: its root plus its frames at or below `v`. -/
def giverAt (root frames : List (Nat × Nat)) (v : Nat) : List (Nat × Nat) :=
  root ++ frames.filter (fun f => decide (f.1 ≤ v))

/-- `adopt`: the receiver opened over `H`'s root takes `H`'s frames in `(frontier, v]` (`log.tail`), each restricted to
the places it owns (`retaining_places` with `owns`). -/
def adopted (root frames : List (Nat × Nat)) (frontier v : Nat) (owns : Nat → Bool) : List (Nat × Nat) :=
  root ++ ((frames.filter (fun f => decide (frontier < f.1 ∧ f.1 ≤ v))).filter (fun f => owns f.2))

/-- The restriction of a state to `R`. -/
def within (inR : Nat → Bool) (state : List (Nat × Nat)) : List (Nat × Nat) := state.filter (fun f => inR f.2)

theorem the_receiver_holds_the_giver_s_state_for_the_moved_places (root frames : List (Nat × Nat))
    (frontier v : Nat) (owns inR : Nat → Bool) (covers : ∀ p, inR p = true → owns p = true)
    (aboveRoot : ∀ f ∈ frames, frontier < f.1) :
    within inR (adopted root frames frontier v owns) = within inR (giverAt root frames v) := by
  unfold within adopted giverAt
  rw [List.filter_append, List.filter_append]
  congr 1
  rw [filter_filter_of_imp (α := Nat × Nat) (fun f => inR f.2) (fun f => owns f.2) (fun f h => covers f.2 h)]
  have same : frames.filter (fun f => decide (frontier < f.1 ∧ f.1 ≤ v)) = frames.filter (fun f => decide (f.1 ≤ v)) := by
    have both : ∀ (l : List (Nat × Nat)), (∀ f ∈ l, frontier < f.1) →
        l.filter (fun f => decide (frontier < f.1 ∧ f.1 ≤ v)) = l.filter (fun f => decide (f.1 ≤ v)) := by
      intro l
      induction l with
      | nil => intro _; rfl
      | cons a rest ih =>
        intro above
        have ha : frontier < a.1 := above a (List.mem_cons.mpr (Or.inl rfl))
        have tail := ih (fun f hf => above f (List.mem_cons.mpr (Or.inr hf)))
        by_cases hv : a.1 ≤ v
        · have p1 : decide (frontier < a.1 ∧ a.1 ≤ v) = true := decide_eq_true ⟨ha, hv⟩
          have p2 : decide (a.1 ≤ v) = true := decide_eq_true hv
          rw [filterKeeps (fun f => decide (frontier < f.1 ∧ f.1 ≤ v)) a rest p1,
            filterKeeps (fun f => decide (f.1 ≤ v)) a rest p2, tail]
        · have n1 : ¬ decide (frontier < a.1 ∧ a.1 ≤ v) = true := fun h => hv (of_decide_eq_true h).2
          have n2 : ¬ decide (a.1 ≤ v) = true := fun h => hv (of_decide_eq_true h)
          rw [filterDrops (fun f => decide (frontier < f.1 ∧ f.1 ≤ v)) a rest n1,
            filterDrops (fun f => decide (f.1 ≤ v)) a rest n2, tail]
    exact both frames aboveRoot
  rw [same]

/-- By (a), every frame `H` writes above `v` lies outside `R`: `H`'s state restricted to `R` stops changing at `v`. -/
theorem the_giver_s_moved_places_stop_at_the_place (root frames : List (Nat × Nat)) (v later : Nat) (inR : Nat → Bool)
    (quiet : ∀ f ∈ frames, v < f.1 → inR f.2 = false) (after : v ≤ later) :
    within inR (giverAt root frames later) = within inR (giverAt root frames v) := by
  unfold within giverAt
  rw [List.filter_append, List.filter_append]
  congr 1
  have each : ∀ (l : List (Nat × Nat)), (∀ f ∈ l, v < f.1 → inR f.2 = false) →
      (l.filter (fun f => decide (f.1 ≤ later))).filter (fun f => inR f.2) =
        (l.filter (fun f => decide (f.1 ≤ v))).filter (fun f => inR f.2) := by
    intro l
    induction l with
    | nil => intro _; rfl
    | cons a rest ih =>
      intro q
      have tail := ih (fun f hf => q f (List.mem_cons.mpr (Or.inr hf)))
      by_cases hv : a.1 ≤ v
      · have p1 : decide (a.1 ≤ later) = true := decide_eq_true (by omega)
        have p2 : decide (a.1 ≤ v) = true := decide_eq_true hv
        rw [filterKeeps (fun f => decide (f.1 ≤ later)) a rest p1, filterKeeps (fun f => decide (f.1 ≤ v)) a rest p2]
        by_cases hr : inR a.2 = true
        · rw [filterKeeps (fun f => inR f.2) a _ hr, filterKeeps (fun f => inR f.2) a _ hr, tail]
        · rw [filterDrops (fun f => inR f.2) a _ hr, filterDrops (fun f => inR f.2) a _ hr, tail]
      · have n2 : ¬ decide (a.1 ≤ v) = true := fun h => hv (of_decide_eq_true h)
        rw [filterDrops (fun f => decide (f.1 ≤ v)) a rest n2]
        have out : inR a.2 = false := q a (List.mem_cons.mpr (Or.inl rfl)) (by omega)
        by_cases hl : a.1 ≤ later
        · have p1 : decide (a.1 ≤ later) = true := decide_eq_true hl
          rw [filterKeeps (fun f => decide (f.1 ≤ later)) a rest p1]
          have nr : ¬ inR a.2 = true := by rw [out]; decide
          rw [filterDrops (fun f => inR f.2) a _ nr, tail]
        · have n1 : ¬ decide (a.1 ≤ later) = true := fun h => hl (of_decide_eq_true h)
          rw [filterDrops (fun f => decide (f.1 ≤ later)) a rest n1, tail]
  exact each frames quiet

/-! ## (d) `Adopted` once per `Place` -/

/-- `append_adopted`: nothing when the `Place` is adopted already, else one `Adopted` frame and the mark. -/
def appendAdopted (marks : List Nat) (place : Nat) : Option (List Nat) :=
  if place ∈ marks then none else some (place :: marks)

theorem a_second_adoption_appends_nothing (marks : List Nat) (place : Nat) {after : List Nat}
    (first : appendAdopted marks place = some after) : appendAdopted after place = none := by
  unfold appendAdopted at first ⊢
  by_cases h : place ∈ marks
  · rw [ite_eq_left h] at first
    cases first
  · rw [ite_eq_right h] at first
    cases first
    rw [ite_eq_left (List.mem_cons.mpr (Or.inl rfl))]

/-! ## (e) The reference spans the `Place` and the tail -/

/-- `reference`: the least and greatest log position of the tail's frames and the `Place`. -/
def reference (lsns : List Nat) (place : Nat) : Nat × Nat := (lsns.foldl min place, lsns.foldl max place)

theorem the_reference_spans_the_place_and_every_tail_frame (lsns : List Nat) (place : Nat) :
    ∀ x, (x = place ∨ x ∈ lsns) → (reference lsns place).1 ≤ x ∧ x ≤ (reference lsns place).2 := by
  intro x hx
  show lsns.foldl min place ≤ x ∧ x ≤ lsns.foldl max place
  rcases hx with hp | hl
  · rw [hp]
    exact ⟨foldl_min_le lsns place, foldl_max_ge lsns place⟩
  · exact ⟨foldl_min_le_mem lsns place x hl, foldl_max_ge_mem lsns place x hl⟩

/-! ## (f) `Adopted`'s classes -/

/-- The record kinds `masking` and `commits_beyond_erasure` classify here. -/
inductive Kind where
  | place
  | adopted
  | beacon
  deriving DecidableEq, Repr

/-- `masking`: neither a `Place` nor an `Adopted` hides a version a cut reads. -/
def masking : Kind → Bool
  | .place => false
  | .adopted => false
  | .beacon => false

/-- `commits_beyond_erasure` for the shard records. -/
def beyondErasure : Kind → Bool
  | .place => true
  | .adopted => true
  | .beacon => false

theorem an_adoption_never_masks_and_commits_beyond_erasure :
    masking .adopted = false ∧ beyondErasure .adopted = true := ⟨rfl, rfl⟩

/-! ## (h) A merge never applies a tail below the receiver's head -/

/-- `apply_tail`'s guard: a frame holding a transaction at or below the receiver's head refuses the whole tail. -/
def tailBelowHead (applied : Nat) (tail : List (Nat × Bool)) : Bool :=
  tail.any (fun f => decide (f.1 ≤ applied) && f.2)

/-- `apply_tail`: refused with the state unchanged, or the state plus the tail. -/
def applyTail (state : List Nat) (applied : Nat) (tail : List (Nat × Bool)) : Option (List Nat) :=
  if tailBelowHead applied tail then none else some (state ++ tail.map (·.1))

theorem a_tail_below_the_head_applies_nothing {state : List Nat} {applied version : Nat} {tail : List (Nat × Bool)}
    (held : (version, true) ∈ tail) (below : version ≤ applied) : applyTail state applied tail = none := by
  have hit : tailBelowHead applied tail = true := by
    unfold tailBelowHead
    rw [List.any_eq_true]
    exact ⟨(version, true), held, by simp [below]⟩
  unfold applyTail
  rw [ite_eq_left hit]

/-- `retire`: a shard other than home ends only once it owns no place. -/
def retires (shard : Nat) (owned : List Nat) : Bool := decide (shard ≠ 0) && owned.isEmpty

theorem a_shard_owning_a_place_is_never_retired {shard p : Nat} {owned : List Nat} (holds : p ∈ owned) :
    retires shard owned = false := by
  unfold retires
  cases owned with
  | nil => cases holds
  | cons a rest => simp

/-! ## Controls -/

namespace Controls

/-- Mutation: the giver keeps deciding `R` work after the `Place`; the version above `v` reaches neither shard. -/
theorem a_giver_deciding_moved_work_loses_it_to_the_receiver :
    giverAt [] [(5, 1)] 5 ≠ giverAt [] [(5, 1)] 4 ∧
      within (fun p => decide (p = 1)) (adopted [] [(5, 1)] 0 4 (fun _ => true)) = [] := by
  decide

/-- Mutation: adopting while the giver holds an unwritten grant below `v`; its later frame is missing from `B`. -/
theorem adopting_before_completeness_misses_a_late_frame :
    adopted [] [] 0 6 (fun _ => true) = [] ∧ giverAt [] [(5, 1)] 6 = [(5, 1)] := by
  decide

/-- Mutation: `Adopted` appended on every call. -/
def appendEveryTime (marks : List Nat) (place : Nat) : Option (List Nat) := some (place :: marks)

theorem appending_every_time_writes_two_adoptions :
    appendEveryTime [4] 4 = some [4, 4] ∧ appendAdopted [4] 4 = none := by
  decide

/-- Mutation: the reference without the `Place`; a `Place` logged before every tail frame falls outside it. -/
def referenceWithoutPlace (lsns : List Nat) : Nat × Nat := (lsns.foldl min (lsns.headD 0), lsns.foldl max (lsns.headD 0))

theorem a_reference_without_the_place_misses_it :
    (referenceWithoutPlace [7, 9]).1 = 7 ∧ (reference [7, 9] 3).1 = 3 := by
  decide

/-- Mutation: the tail applied over the receiver's head. -/
def applyTailBlindly (state : List Nat) (tail : List (Nat × Bool)) : List Nat := state ++ tail.map (·.1)

theorem applying_a_tail_below_the_head_folds_a_version_twice :
    applyTailBlindly [3] [(3, true)] = [3, 3] ∧ applyTail [3] 3 [(3, true)] = none := by
  decide

end Controls

end RTDB.Multi.SplitHandoff
