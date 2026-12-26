import RTDB.System.Compose.GroupCut

set_option autoImplicit false

/-!
See spec/writer.allium.

One table at a flush cut, as `rust/crates/fold-persisted/src/live/coverage.rs` reads it: the oldest
position it holds live and the position its files reach. `decide` there names the files a cut owes, what
leaves the live index and whether a root may claim the cut.

* `liveThrough_iff`: the oldest position answers for every live row of the table.
* `rootable_iff`: production's two reads, one over the rows and one over the batch times, are
  `GroupCut.Rootable`.
* `needsFile_iff`: a table needs a file exactly when a row is live through the cut and no file reaches it.
* `timesLeave_le`: no batch time leaves past the position its own files reach. `GroupCut.settle` lets the
  times leave with the rows, which is the case where the times' files reach the cut (`timesLeave_whole`).

The laws over whole groups are proved on the production function in `verification/verus/root_cover`.
-/

namespace RTDB.System.Compose.CutCoverage

def liveThrough (oldest : Option Nat) (cut : Nat) : Bool :=
  match oldest with
  | some first => decide (first ≤ cut)
  | none => false

def reachesCut (flushed : Option Nat) (cut : Nat) : Bool :=
  match flushed with
  | some tail => decide (cut ≤ tail)
  | none => false

def needsFile (oldest flushed : Option Nat) (cut : Nat) : Bool :=
  liveThrough oldest cut && !reachesCut flushed cut

def timesLeave (flushed : Option Nat) (cut : Nat) : Nat :=
  match flushed with
  | some tail => if tail < cut then tail else cut
  | none => 0

/-- No report means the table was never rewritten.
A report of no gap means the walk accounted for every row through the cut. -/
def rebuildGap (first : Nat) (report : Option (Option Nat)) : Option Nat :=
  report.getD (some first)

theorem rebuildGap_clear (first cut : Nat) (report : Option (Option Nat)) :
    liveThrough (rebuildGap first report) cut = false ↔
      match report with
      | none => cut < first
      | some gap => liveThrough gap cut = false := by
  cases report <;> simp [rebuildGap, liveThrough, Option.getD]

def recordLoss (prior : Option Nat) (pos cut : Nat) (found : Bool) : Option Nat :=
  if pos ≤ cut ∧ found = false then some (min (prior.getD pos) pos) else prior

theorem recordLoss_clear (prior : Option Nat) (pos cut : Nat) (found : Bool) :
    recordLoss prior pos cut found = none ↔ prior = none ∧ (cut < pos ∨ found = true) := by
  by_cases low : pos ≤ cut
  · cases found <;> simp [recordLoss, low, Nat.not_lt.mpr low]
  · simp [recordLoss, low, Nat.lt_of_not_le low]

/-- `oldest` is what production passes for the live positions `ps` at `cut`. -/
def Views (oldest : Option Nat) (ps : List Nat) (cut : Nat) : Prop :=
  (∀ p ∈ ps, ∃ first, oldest = some first ∧ first ≤ p) ∧
    ∀ first, oldest = some first → first ≤ cut → ∃ p ∈ ps, p ≤ cut

theorem liveThrough_iff {oldest : Option Nat} {ps : List Nat} {cut : Nat}
    (views : Views oldest ps cut) : liveThrough oldest cut = false ↔ ∀ p ∈ ps, cut < p := by
  constructor
  · intro clear p member
    obtain ⟨first, same, below⟩ := views.1 p member
    subst same
    have above : ¬ first ≤ cut := of_decide_eq_false clear
    exact Nat.lt_of_lt_of_le (Nat.lt_of_not_le above) below
  · intro clear
    cases oldest with
    | none => rfl
    | some first =>
      refine decide_eq_false (fun low => ?_)
      obtain ⟨p, member, below⟩ := views.2 first rfl low
      exact Nat.not_lt_of_le below (clear p member)

theorem rootable_iff {rows times : Option Nat} {cut : Nat} {h : GroupCut.Head}
    (rowViews : Views rows (h.live.live.map fun r => r.1) cut) (timeViews : Views times h.times cut) :
    (liveThrough rows cut = false ∧ liveThrough times cut = false) ↔ GroupCut.Rootable cut h := by
  rw [liveThrough_iff rowViews, liveThrough_iff timeViews]
  constructor
  · intro clear
    exact ⟨fun r member => clear.1 r.1 (List.mem_map.mpr ⟨r, member, rfl⟩), clear.2⟩
  · intro clear
    refine ⟨fun p member => ?_, clear.2⟩
    obtain ⟨r, held, same⟩ := List.mem_map.mp member
    subst same
    exact clear.1 r held

theorem needsFile_iff (oldest flushed : Option Nat) (cut : Nat) :
    needsFile oldest flushed cut = true ↔
      liveThrough oldest cut = true ∧ reachesCut flushed cut = false := by
  unfold needsFile
  cases liveThrough oldest cut <;> cases reachesCut flushed cut <;> simp

theorem timesLeave_le (tail cut : Nat) : timesLeave (some tail) cut ≤ tail := by
  show (if tail < cut then tail else cut) ≤ tail
  split
  · exact Nat.le_refl tail
  · rename_i high
    exact Nat.le_of_not_lt high

theorem timesLeave_whole {tail cut : Nat} (reaches : cut ≤ tail) : timesLeave (some tail) cut = cut := by
  show (if tail < cut then tail else cut) = cut
  exact ite_eq_right (Nat.not_lt_of_le reaches)

end RTDB.System.Compose.CutCoverage
