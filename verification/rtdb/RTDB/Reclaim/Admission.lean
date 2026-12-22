import RTDB.Reclaim.Kernel
import RTDB.Core.Encoding

set_option autoImplicit false

/-!
Physical admission of one immutable object before retirement settlement.
A bucket number names one nonempty provider destination. Absent reads
project to the initial register. The first successful admission creates
revision one. A probe may install the initial register without an edit.
-/

namespace RTDB.Reclaim.Admission

open Kernel.Reservation
open RTDB.Core.Encoding

abbrev State := Gate × Option Nat

def start : State := (.available 0 0, none)

inductive Edit where
  | admit
  | send
  | answer
  | ship (bucket : Nat)
  | close

/-- A proposal against one observed register. A stale conditional
replacement does not perform the proposed transition. -/
def propose (limit : Nat) (edit : Edit) : State → Option State
  | (.closed, _) => none
  | (.available revision debt, target) =>
    match edit with
    | .admit =>
      if revision + debt < limit then some (.available (revision + 1) debt, target) else none
    | .send =>
      if revision + debt + 2 ≤ limit then some (.available (revision + 1) (debt + 1), target) else none
    | .answer =>
      if 0 < debt ∧ revision < limit then some (.available (revision + 1) (debt - 1), target) else none
    | .ship bucket =>
      if revision + debt < limit then registerTransfer bucket (.available revision debt, target)
      else none
    | .close => if debt = 0 then some (.closed, target) else none

/-- One successful edit per revision. A selected bucket required at
least one edit independent of all outstanding creates. -/
def cost : Option Nat → Nat
  | none => 0
  | some _ => 1

def Valid (limit : Nat) : State → Prop
  | (.available revision debt, target) =>
    debt + cost target ≤ revision ∧ revision + debt ≤ limit
  | (.closed, target) => cost target ≤ limit

inductive Issued (limit : Nat) : State → Prop where
  | initial : Issued limit start
  | install {a b} (prior : Issued limit a) (edit : Edit) (cas : propose limit edit a = some b) :
    Issued limit b

variable {limit revision debt : Nat} {target : Option Nat} {a b : State} {edit : Edit}

/-- Forget the finite guard to reuse the existing transfer and
sampled-revision laws for arbitrary successful operations. -/
theorem gate (cas : propose limit edit a = some b) : CustodyChange a b := by
  obtain ⟨g, t⟩ := a
  cases g with
  | closed => simp [propose] at cas
  | available r n =>
    cases edit <;> simp only [propose] at cas <;> split at cas <;> try contradiction
    · cases Option.some.inj cas
      exact .ordinary (.admit _ _)
    · cases Option.some.inj cas
      exact .ordinary (.send _ _)
    · rename_i ok
      cases Option.some.inj cas
      cases n with
      | zero => exact False.elim (Nat.lt_irrefl 0 ok.1)
      | succ n => exact .ordinary (.answer _ _)
    · exact .ship cas
    · rename_i quiet
      cases Option.some.inj cas
      subst n
      exact .ordinary (.close _)

theorem sound (ok : Valid limit a) (cas : propose limit edit a = some b) : Valid limit b := by
  obtain ⟨g, t⟩ := a
  cases g with
  | closed => simp [propose] at cas
  | available r n =>
    simp only [Valid] at ok
    cases edit <;> simp only [propose, registerTransfer] at cas <;>
      repeat' first | split at cas | contradiction
    all_goals cases Option.some.inj cas
    all_goals simp only [Valid, cost] at ok ⊢
    all_goals first | constructor <;> omega | omega

theorem Issued.valid (issued : Issued limit a) : Valid limit a := by
  induction issued with
  | initial => simp [Valid, start, cost]
  | install _ _ cas ih => exact sound ih cas

private theorem admissions (bound : revision ≤ limit) :
    Issued limit (.available revision 0, none) := by
  induction revision with
  | zero => exact .initial
  | succ r ih =>
    exact .install (ih (by omega)) .admit (by simp [propose, show r < limit by omega])

private theorem issueOpen (ok : Valid limit (.available revision debt, target)) :
    Issued limit (.available revision debt, target) := by
  simp only [Valid] at ok
  induction debt generalizing revision with
  | zero =>
    cases target with
    | none => exact admissions (by omega)
    | some bucket =>
      simp only [cost] at ok
      cases revision with
      | zero => exact False.elim (by omega)
      | succ r =>
        exact .install (admissions (limit := limit) (revision := r) (by omega)) (.ship bucket)
          (by simp [propose, registerTransfer, show r < limit by omega])
  | succ n ih =>
    cases revision with
    | zero => exact False.elim (by omega)
    | succ r =>
      exact .install (ih (revision := r) (by constructor <;> omega)) .send
        (by simp [propose, show r + n + 2 ≤ limit by omega])

/-- The arithmetic validator recognizes precisely the reachable
records at any finite limit, including zero and exact exhaustion. -/
theorem reachable : Issued limit a ↔ Valid limit a := by
  refine ⟨Issued.valid, ?_⟩
  obtain ⟨g, t⟩ := a
  cases g with
  | available => exact issueOpen
  | closed =>
    intro bound
    have issued : Issued limit (.available (cost t) 0, t) := issueOpen (by
      simp only [Valid] at bound ⊢
      constructor <;> omega)
    exact .install issued .close (by simp [propose])

/-- Pay every outstanding reply, with the physical revision limit at
each step. There is no advance on an empty suffix. -/
def drain (limit : Nat) : Nat → State → Option State
  | 0, s => some s
  | n + 1, s => (propose limit .answer s).bind (drain limit n)

theorem drain_exact (r : Nat) (within : r ≤ limit) (n : Nat) :
    drain limit n (.available r n, target) =
      if r + n ≤ limit then some (.available (r + n) 0, target) else none := by
  induction n generalizing r with
  | zero => simp [drain, within]
  | succ n ih =>
    by_cases room : r < limit
    · simp only [drain, propose, Nat.zero_lt_succ, room, and_self, ite_true, Nat.add_sub_cancel,
        Option.bind_some, ih _ room]
      rw [show r + 1 + n = r + (n + 1) by omega]
    · simp [drain, propose, room, show ¬r + (n + 1) ≤ limit by omega]

/-- A send fits exactly when all resulting replies could be recorded.
This includes the final revision, where even the send cannot fit. -/
theorem capacity :
    (propose limit .send (.available revision debt, target)).isSome =
      (drain limit (debt + 1) (.available (revision + 1) (debt + 1), target)).isSome := by
  by_cases room : revision < limit
  · rw [drain_exact _ room]
    simp only [propose]
    split <;> split <;> first | rfl | omega
  · simp [drain, propose, show ¬ revision + debt + 2 ≤ limit by omega,
      show ¬ revision + 1 < limit by omega]

/-- With one slot left, a create would fit by itself and strand its
answer. A non-sending admission can still use that slot. -/
theorem last (r : Nat) :
    propose (r + 1) .admit (.available r 0, target) = some (.available (r + 1) 0, target) ∧
    propose (r + 1) .send (.available r 0, target) = none ∧
    propose (r + 1) .answer (.available (r + 1) 1, target) = none := by
  simp [propose]

/-- Index the trace by delivered successes, with a stutter for any
uninstalled proposal, refused request or step at a different name. -/
def advance (limit : Nat) (s : State) : Option Edit → State
  | none => s
  | some e => (propose limit e s).getD s

theorem advance_step (limit : Nat) (s : State) (event : Option Edit) :
    CustodyChange s (advance limit s event) := by
  have stay : CustodyChange s s := .ordinary (.unchanged _)
  cases event with
  | none => exact stay
  | some e =>
    simp only [advance]
    cases cas : propose limit e s with
    | none => exact stay
    | some next => exact gate cas

private theorem fixed {s t : State} (change : CustodyChange s t)
    (same : s.1 = t.1) : s = t := by
  cases change with
  | ordinary => exact Prod.ext same rfl
  | ship cas =>
    obtain ⟨g, dest⟩ := s
    cases g with
    | closed => simp [registerTransfer] at cas
    | available r n =>
      simp only [registerTransfer] at cas
      split at cas
      · cases Option.some.inj cas
        exact False.elim ((Nat.ne_of_lt (Nat.lt_succ_self r)) (Gate.available.inj same).1)
      · contradiction

/-- A successful close compares the observed revision with that of a
quiescent open register. Even if the provider derives comparison tags
from contents, no different debt or bucket could have intervened. -/
theorem stale_probe (history : Nat → State) (event : Nat → Option Edit)
    (run : ∀ t, history (t + 1) = advance limit (history t) (event t))
    {sample last : Nat} (order : sample ≤ last)
    (old : (history sample).1 = .available revision debt)
    (compared : (history last).1 = .available revision 0) :
    debt = 0 ∧ ∀ t, sample ≤ t → t ≤ last → history t = history sample := by
  have steps (t : Nat) : CustodyChange (history t) (history (t + 1)) := by
    rw [run]
    exact advance_step _ _ _
  have edits (t : Nat) : Change (history t).1 (history (t + 1)).1 := (steps t).gate
  have stable (t : Nat) (lo : sample ≤ t) (hi : t ≤ last) :
      (history t).1 = .available revision debt := by
    rcases same_revision_debt (state := fun i => (history i).1) edits lo old with same | higher
    · exact same
    have impossible := revision_floor (state := fun i => (history i).1)
      edits hi (floor := revision + 1) higher
    simp [compared, AtLeast] at impossible
    exact False.elim (Nat.not_succ_le_self _ impossible)
  refine ⟨(Gate.available.inj ((stable last order (Nat.le_refl _)).symm.trans compared)).2, ?_⟩
  intro t lo hi
  induction lo with
  | refl => rfl
  | @step i prior ih =>
    have inside := Nat.le_trans (Nat.le_succ i) hi
    have unchanged := fixed (steps i) ((stable i prior inside).trans (stable _ (Nat.le.step prior) hi).symm)
    exact unchanged.symm.trans (ih inside)

/-- An attempted retry answers its own send only if it was admitted.
A refused attempt leaves the register unchanged. -/
def retry (limit : Nat) (s : State) : State :=
  ((propose limit .send s).bind (propose limit .answer)).getD s

def repeatRetry (limit : Nat) (s : State) : Nat → State
  | 0 => s
  | n + 1 => retry limit (repeatRetry limit s n)

/-- An unanswered send still blocks closing after any number of
fully answered retries, including a suffix of capacity refusals. -/
theorem lost (blocked : 0 < debt) (count : Nat) :
    propose limit .close (repeatRetry limit (.available revision debt, target) count) = none := by
  have pending (k : Nat) : ∃ r, repeatRetry limit (.available revision debt, target) k =
      (.available r debt, target) := by
    induction k with
    | zero => exact ⟨revision, rfl⟩
    | succ k ih =>
      obtain ⟨r, before⟩ := ih
      rw [repeatRetry, before]
      by_cases fits : r + debt + 2 ≤ limit
      · exact ⟨r + 2, by simp [retry, propose, fits, show r + 1 < limit by omega]⟩
      · exact ⟨r, by simp [retry, propose, fits]⟩
  obtain ⟨r, same⟩ := pending count
  rw [same]
  simp [propose, Nat.ne_of_gt blocked]

end RTDB.Reclaim.Admission
