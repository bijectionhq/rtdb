import Std

namespace RTDB.Transaction.Submission

def isolated (operations guards : Nat) (alternative timed : Bool) : Prop :=
  operations = 1 ∧ guards = 0 ∧ alternative = false ∧ timed = false

def filled (entries limit : Nat) : Prop :=
  0 < entries ∧ entries ≤ limit

/-- Every accepted sweep or reclamation page names exactly one operation and a first entry.
The cap includes this entry. -/
theorem maintenance_page {Op Entry Guard : Type} {ops : List Op} {guards : List Guard}
    {entries : List Entry} {alternative timed : Bool} {limit : Nat}
    (alone : isolated ops.length guards.length alternative timed)
    (size : filled entries.length limit) :
    (∃ op, ops = [op]) ∧ guards = [] ∧ alternative = false ∧ timed = false ∧
      ∃ first rest, entries = first :: rest ∧ rest.length < limit := by
  obtain ⟨single, empty, alt, time⟩ := alone
  refine ⟨?_, by simpa using empty, alt, time, ?_⟩
  · cases ops with
    | nil => simp at single
    | cons op tail =>
      have h : tail = [] := by simpa using single
      exact ⟨op, by rw [h]⟩
  · cases entries with
    | nil => simp [filled] at size
    | cons first rest =>
      exact ⟨first, rest, rfl, Nat.lt_of_succ_le size.2⟩

/-- A guard or cancellation can identify a row even if the mutations are all erases. -/
def cutOnly (guards : Nat) (alternative : Bool) (cancelled : Nat) (erases : Bool) : Prop :=
  guards + cancelled = 0 ∧ alternative = false ∧ erases = true

theorem no_disclosed_rows {G D : Type} (guards : List G) (cancelled : List D)
    (alternative erases : Bool) :
    cutOnly guards.length alternative cancelled.length erases ↔
      guards = [] ∧ cancelled = [] ∧ alternative = false ∧ erases = true := by
  simp [cutOnly, and_assoc]

/-- Binding can be postponed only while the primary arm can lose to an alternative. -/
def defersBindings (primary alternative conditional binds : Bool) : Prop :=
  primary = true ∧ alternative = true ∧ conditional = true ∧ binds = true

theorem a_single_arm_never_defers {ops guards cancelled : Nat}
    {primary alternative timed erases conditional binds : Bool}
    (single : isolated ops guards alternative timed ∨ cutOnly guards alternative cancelled erases) :
    ¬ defersBindings primary alternative conditional binds := by
  intro deferred
  have absent : alternative = false := single.elim (fun h => h.2.2.1) (fun h => h.2.1)
  exact Bool.false_ne_true (absent.symm.trans deferred.2.1)

end RTDB.Transaction.Submission
