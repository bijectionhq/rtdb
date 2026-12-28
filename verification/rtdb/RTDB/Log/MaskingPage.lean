import RTDB.Log.Contract
import Logkeeper.Catalog
import Logkeeper.Fold

set_option autoImplicit false

/-!
# The masking frontier of a sealed prefix

The masking bit is in RTDB's own record: one byte of the sealed frame, under the segment key and bound by
the record's plain commitment. A log knows nothing of it. `maskingPage` folds the bits of one page of a
sealed prefix over the frontier of the cut before it, and `Boundary` says which part of that fold a reader
can still observe.

The frontier at a root is in the root's reference. The frontier at a parked or ended head can pass the
root's, and is in the head's annex. A fresh read needs neither: a masking record of its cut is at or below
its target.

Lean was not run on this file.
-/

namespace RTDB.Log.MaskingPage

/-- The input is the sequence of positions and masking bits read from one
sealed prefix. Authentication of that prefix and selection of the opening
floor are separate obligations. -/
def maskingPage (bound : Nat) : List (Nat × Bool) → Nat → Nat → Option (Nat × Nat)
  | [], last, next => if last < next then some (last, next) else none
  | (pos, bit) :: rows, last, next =>
    if last < next ∧ pos = next ∧ pos ≤ bound ∧ pos < 18446744073709551615 then
      maskingPage bound rows (if bit then pos else last) (pos + 1)
    else none

/-- A second page resumes at exactly the cursor returned by the first. -/
theorem maskingPage_more {bound last next mid cursor : Nat} {xs : List (Nat × Bool)}
    (ys : List (Nat × Bool)) (h : maskingPage bound xs last next = some (mid, cursor)) :
    maskingPage bound (xs ++ ys) last next = maskingPage bound ys mid cursor := by
  induction xs generalizing last next with
  | nil =>
    simp only [maskingPage] at h
    split at h
    · cases h
      rfl
    · contradiction
  | cons row xs ih =>
    rcases row with ⟨pos, bit⟩
    rw [maskingPage] at h
    split at h
    · rename_i ok
      rw [List.cons_append, maskingPage, ite_eq_left ok]
      exact ih h
    · contradiction

/-- The result is the greatest masking position including the opening
floor. At completion (after = bound + 1) the pages cover the whole suffix. -/
theorem maskingPage_result {bound last next out after : Nat} {rows : List (Nat × Bool)}
    (h : maskingPage bound rows last next = some (out, after)) :
    last ≤ out ∧ out < after ∧ (out = last ∨ (out, true) ∈ rows) ∧
      (∀ i, (i, true) ∈ rows → i ≤ out) ∧ after = next + rows.length := by
  induction rows generalizing last next with
  | nil =>
    rw [maskingPage] at h
    split at h
    · rename_i ok
      cases h
      exact ⟨Nat.le_refl _, ok, .inl rfl, by simp, rfl⟩
    · contradiction
  | cons row rows ih =>
    rcases row with ⟨pos, bit⟩
    rw [maskingPage] at h
    split at h
    · rename_i ok
      obtain ⟨lt, rfl, _, _⟩ := ok
      obtain ⟨floor, below, source, greatest, count⟩ := ih h
      refine ⟨?_, below, ?_, ?_, ?_⟩
      · cases bit
        · exact floor
        · exact Nat.le_trans (Nat.le_of_lt lt) floor
      · rcases source with same | mem
        · cases bit
          · exact .inl same
          · exact .inr (List.mem_cons.mpr (.inl (Prod.ext same rfl)))
        · exact .inr (List.mem_cons.mpr (.inr mem))
      · intro i mem
        rcases List.mem_cons.mp mem with eq | tail
        · cases eq
          exact floor
        · exact greatest i tail
      · rw [List.length_cons]
        omega
    · contradiction

theorem maskingPage_controls :
    maskingPage 6 [(4, false), (5, true), (6, false)] 2 4 = some (5, 7) ∧
    maskingPage 6 [(4, false), (6, true)] 2 4 = none ∧
    maskingPage 5 [(6, true)] 2 6 = none ∧
    maskingPage 6 [(4, true)] 4 4 = none ∧
    maskingPage 18446744073709551615 [(18446744073709551615, false)] 2 18446744073709551615 = none := by
  decide

/-! Substitution inside one selected predecessor. The event alphabet
ranges over possible authenticated inputs to the fold. It cannot certify
the origin of a page or authorize switching segments. -/
namespace Boundary

open _root_.Logkeeper.Catalog.Factors
open _root_.Logkeeper.Fold (guarded)

abbrev accepts (bound : Nat) (s : Nat × Nat) (row : Nat × Bool) : Prop :=
  row.1 = s.2 ∧ row.1 ≤ bound ∧ row.1 < 18446744073709551615

def advance (s : Nat × Nat) (row : Nat × Bool) : Nat × Nat :=
  (if row.2 then row.1 else s.1, row.1 + 1)

/-- The existing page producer supplies both the legal run and its endpoint.
An empty page still has to start above the opening floor. -/
theorem page_iff (bound last next : Nat) (rows : List (Nat × Bool)) (out : Nat × Nat) :
    maskingPage bound rows last next = some out ↔
      last < next ∧ guarded (accepts bound) advance (last, next) rows ∧
        rows.foldl advance (last, next) = out := by
  induction rows generalizing last next with
  | nil => by_cases h : last < next <;> simp [maskingPage, guarded, h]
  | cons row rows ih =>
    obtain ⟨pos, bit⟩ := row
    rw [maskingPage, _root_.Logkeeper.Fold.guarded_cons, List.foldl_cons]
    change (if last < next ∧ pos = next ∧ pos ≤ bound ∧ pos < 18446744073709551615 then
        maskingPage bound rows (if bit then pos else last) (pos + 1) else none) = some out ↔
      last < next ∧ ((pos = next ∧ pos ≤ bound ∧ pos < 18446744073709551615) ∧
        guarded (accepts bound) advance (advance (last, next) (pos, bit)) rows) ∧ _
    split
    · rename_i h
      have valid : (if bit then pos else last) < pos + 1 := by
        split <;> omega
      rw [ih]
      exact ⟨fun ⟨_, legal, result⟩ => ⟨h.1, ⟨h.2, legal⟩, result⟩,
        fun ⟨_, ⟨_, legal⟩, result⟩ => ⟨valid, legal, result⟩⟩
    · rename_i h
      exact ⟨(by intro impossible; cases impossible),
        fun ⟨floor, ⟨range, _⟩, _⟩ => False.elim (h ⟨floor, range⟩)⟩

/-- Hoist both range tests out of the scan. The remaining guard is exactly
the positional comparison in the zip. Empty input consumes no position. -/
theorem preflight (bound : Nat) (s : Nat × Nat) (rows : List (Nat × Bool)) :
    guarded (accepts bound) advance s rows ↔
      (rows = [] ∨ (s.2 + rows.length ≤ bound + 1 ∧
        s.2 + rows.length ≤ 18446744073709551615)) ∧
      guarded (fun (t : Nat × Nat) (r : Nat × Bool) => r.1 = t.2) advance s rows := by
  induction rows generalizing s with
  | nil => simp [guarded]
  | cons row rows ih =>
    rw [_root_.Logkeeper.Fold.guarded_cons, _root_.Logkeeper.Fold.guarded_cons, ih]
    simp only [accepts, advance, List.length_cons]
    constructor
    · rintro ⟨⟨atNext, within, room⟩, range, positions⟩
      refine ⟨.inr ?_, atNext, positions⟩
      rcases range with empty | bounds
      · subst rows
        simp only [List.length_nil]
        omega
      · omega
    · rintro ⟨empty | bounds, atNext, positions⟩
      · cases empty
      · exact ⟨⟨atNext, by omega, by omega⟩, .inr (by omega), positions⟩

/-- The scan driver asks where work remains. The checkpoint reader only
gets a frontier after reaching the end and applying the carried floor. -/
def probe (bound hot : Nat) (s : Nat × Nat) (work : Bool) : Option Nat :=
  if work then (if s.2 ≤ bound then some s.2 else none)
  else (if s.2 = bound + 1 then some (max s.1 hot) else none)

def view (bound hot : Nat) (s : Nat × Nat) :=
  future (_root_.Logkeeper.Fold.guardStep (accepts bound) advance) (probe bound hot) (some s)

/-- Necessity uses only possible plain records through the fixed end.
No claim that these records can be fetched on the current invocation. -/
private theorem plain_tail {bound hot a b next : Nat}
    (room : bound < 18446744073709551615) (n : Nat) (count : next + n = bound + 1)
    (same : view bound hot (a, next) = view bound hot (b, next)) :
    max a hot = max b hot := by
  induction n generalizing next with
  | zero =>
    have answer := ((step_iff (accepts bound) advance (probe bound hot) _ _).mp same).1 false
    have done : next = bound + 1 := by omega
    simpa [probe, done] using answer
  | succ n ih =>
    have move := ((step_iff (accepts bound) advance (probe bound hot) _ _).mp same).2.2
    exact ih (next := next + 1) (by omega)
      (move (next, false) ⟨rfl, by change next ≤ bound; omega,
        by change next < 18446744073709551615; omega⟩)

/-- Exact kernel of the two readers for well-formed cursors. The scope
(bound and carried floor) is fixed by the caller, never inferred from rows. -/
theorem minimal {bound hot : Nat} (room : bound < 18446744073709551615)
    (x y : Nat × Nat) (left : x.2 ≤ bound + 1) (right : y.2 ≤ bound + 1) :
    view bound hot x = view bound hot y ↔
      x.2 = y.2 ∧ max x.1 hot = max y.1 hot := by
  constructor
  · intro same
    have work := ((step_iff (accepts bound) advance (probe bound hot) x y).mp same).1 true
    have cursor : x.2 = y.2 := by
      by_cases hx : x.2 ≤ bound <;> by_cases hy : y.2 ≤ bound <;>
        simp [probe, hx, hy] at work <;> omega
    refine ⟨cursor, ?_⟩
    obtain ⟨a, i⟩ := x
    obtain ⟨b, j⟩ := y
    change i = j at cursor
    subst j
    exact plain_tail room (bound + 1 - i) (next := i) (by change i ≤ bound + 1 at left; omega) same
  · intro pair
    apply (replace_iff (accepts bound) advance (probe bound hot) x y).mpr
    refine ⟨fun s t => s.2 = t.2 ∧ max s.1 hot = max t.1 hot, pair, ?_⟩
    rintro s t ⟨cursor, floor⟩
    refine ⟨fun q => by simp [probe, cursor, floor], fun e => by simp [accepts, cursor], ?_⟩
    rintro ⟨pos, bit⟩ _
    cases bit <;> simp [advance, floor]

/-- Transport the actual page, retaining the right to substitute again.
The right scan need not start with the identical raw masking frontier. -/
theorem resume {bound hot a b i j : Nat} {rows : List (Nat × Bool)} {out : Nat × Nat}
    (same : view bound hot (a, i) = view bound hot (b, j)) (valid : b < j)
    (page : maskingPage bound rows a i = some out) :
    ∃ other, maskingPage bound rows b j = some other ∧ view bound hot out = view bound hot other := by
  obtain ⟨_, legal, rfl⟩ := (page_iff _ _ _ _ _).mp page
  obtain ⟨runs, residual⟩ := guarded_residual (accepts bound) advance (probe bound hot) same legal
  exact ⟨_, (page_iff _ _ _ _ _).mpr ⟨valid, runs, rfl⟩, residual⟩

/-- A replacement produced by a successful opening scan already has a
valid floor. No extra validity or second successful suffix is required. -/
theorem resume_opened {bound hot a b i j floor start : Nat}
    {front rows : List (Nat × Bool)} {out : Nat × Nat}
    (opened : maskingPage bound front floor start = some (b, j))
    (same : view bound hot (a, i) = view bound hot (b, j))
    (page : maskingPage bound rows a i = some out) :
    ∃ other, maskingPage bound (front ++ rows) floor start = some other ∧
      view bound hot out = view bound hot other := by
  rw [maskingPage_more rows opened]
  exact resume same (maskingPage_result opened).2.1 page

/-- The selected root exposes the surviving queue before the next
settlement. A later successful root carries only the survivors forward.
The empty continuation reads this root, without fabricating a ledger that
pays nothing. Failed attempts never enter this list of installed cuts. -/
theorem summary_iff {H C D L : Type} {bound : Nat} (hot : Nat)
    (room : bound < 18446744073709551615) (cut : H → Nat × Nat)
    (within : ∀ h, (cut h).2 ≤ bound + 1) (owed : H → List D) (save : H → C)
    (resolved : L → D → Bool) :
    let settle := fun (ds : List D) (ledger : L) => ds.filter (fun d => !(resolved ledger d))
    Preserves save (fun h => (view bound hot (cut h),
      fun path : List L => path.foldl settle (owed h))) ↔
    Preserves save (fun h => ((cut h).2, max (cut h).1 hot, owed h)) := by
  intro settle
  constructor
  · intro sufficient x y merged
    have pair := sufficient x y merged
    obtain ⟨cursor, floor⟩ := (minimal (hot := hot) room _ _ (within x) (within y)).mp
      (congrArg Prod.fst pair)
    exact Prod.ext cursor (Prod.ext floor (congrFun (congrArg Prod.snd pair) []))
  · intro sufficient x y merged
    have pair := sufficient x y merged
    have rest := congrArg Prod.snd pair
    refine Prod.ext ((minimal (hot := hot) room _ _ (within x) (within y)).mpr
      ⟨congrArg Prod.fst pair, congrArg Prod.fst rest⟩) ?_
    have debt : owed x = owed y := congrArg Prod.snd rest
    exact congrArg (fun ds => fun path : List L => path.foldl settle ds) debt

/-- At the very same scan cut, even universal payment on the next
installation cannot justify deleting the queue from the current root. -/
theorem before_payment :
    let settle := fun (ds : List Nat) (_ : Unit) => ds.filter (fun _ => false)
    let ask := fun (ds : List Nat) (path : List Unit) => (probe 6 2 (4, 7) false, path.foldl settle ds)
    ask [3] [()] = ask [] [()] ∧ ask [3] [] ≠ ask [] [] := by
  decide

theorem pending_control :
    let a : List (Nat × Nat) := [(3, 17)]
    let b : List (Nat × Nat) := [(4, 17)]
    let paid := fun d : Nat × Nat => d == (3, 17)
    a.length = b.length ∧ a.map Prod.snd = b.map Prod.snd ∧
    a.filter (fun d => !(paid d)) = [] ∧ b.filter (fun d => !(paid d)) = b := by
  decide

theorem controls :
    maskingPage 6 [(4, true)] 2 4 = some (4, 5) ∧
    maskingPage 6 [(4, false)] 2 4 = some (2, 5) ∧
    probe 6 2 (4, 5) false = probe 6 2 (2, 5) false ∧
    maskingPage 6 [(5, false), (6, false)] 4 5 = some (4, 7) ∧
    maskingPage 6 [(5, false), (6, false)] 2 5 = some (2, 7) ∧
    probe 6 2 (4, 7) false ≠ probe 6 2 (2, 7) false ∧
    probe 6 2 (2, 5) true ≠ probe 6 2 (2, 6) true ∧
    maskingPage 6 [(5, false), (5, false)] 2 5 = none ∧
    maskingPage 5 [(6, false)] 2 6 = none ∧ maskingPage 6 [(6, false)] 2 6 = some (2, 7) := by
  decide

theorem carried_merges : view 6 4 (4, 5) = view 6 4 (2, 5) :=
  (minimal (hot := 4) (by decide : 6 < 18446744073709551615) (4, 5) (2, 5) (by decide) (by decide)).mpr (by decide)

end Boundary

end RTDB.Log.MaskingPage
