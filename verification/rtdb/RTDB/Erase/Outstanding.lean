import RTDB.Erase.PendingRoot

/-!
# Evidence owed by a family receipt

An unproven erase reports the original date of each relative that can still hold a row.
The progress record and the collection ledger each have a way to discharge a relative.
Reading the ledger can fail, in which case there is no report.
-/

namespace RTDB.Erase.Outstanding

def NeedsReview (count : Nat) : Prop := 0 < count

def RootOwed (disposed judged : Bool) : Prop := disposed = false ∧ judged = false

def lateDebt {T D E : Type} (since : T) : Except E (Option D) → Except E (Option T)
  | .error reason => .error reason
  | .ok none => .ok (some since)
  | .ok (some _) => .ok none

theorem omission_requires_disposal {T D E : Type} (since : T) (reading : Except E (Option D)) :
    lateDebt since reading = .ok none ↔ ∃ witness, reading = .ok (some witness) := by
  cases reading with
  | error => simp [lateDebt]
  | ok record => cases record <;> simp [lateDebt]

/-- A published root can still name an older dirty file.
If the relative is listed and live, even an audit of newer roots cannot hide that debt. -/
theorem a_live_copy_keeps_its_date {Db T D E : Type} {relatives : List Db} {db : Db}
    (listed : db ∈ relatives) (since : T)
    {rules : PendingRoot.Rules} (sound : rules.Sound) {s : PendingRoot.State}
    (reached : PendingRoot.Reach rules s) (passed : s.passed = true)
    {root file : Nat} (published : s.covered root = true)
    (named : s.names root file = true) (dirty : s.dirty file = true)
    {judged : Bool} (complete : judged = true → ∀ r, s.owed r = true → s.judged r = true) :
    NeedsReview relatives.length ∧ RootOwed false judged ∧
      lateDebt since (.ok none : Except E (Option D)) = .ok (some since) := by
  refine ⟨List.length_pos_of_mem listed, ⟨rfl, ?_⟩, rfl⟩
  cases h : judged with
  | false => rfl
  | true =>
    have clean := PendingRoot.a_published_root_is_clean sound reached passed published named
      (fun r _ owed => complete h r owed)
    exact (PendingRoot.both dirty clean).elim

def Originates (units resolves : Nat) : Prop := 0 < units ∧ resolves = 0

def Reopens (moved originating closes : Bool) : Prop :=
  originating = true ∧ closes = true ∧ moved = false

def Covered (reading : Option Bool) : Prop := reading = some true

def borrowedJob {T : Type} (own source : Nat) (reading : Option (T × Bool)) : Option (Nat × T) :=
  if own < source then
    match reading with
    | some (progress, true) => some (source, progress)
    | _ => none
  else none

theorem borrowing_preserves_the_paying_job {T : Type} {own source selected : Nat}
    {reading : Option (T × Bool)} {payment : T}
    (accepted : borrowedJob own source reading = some (selected, payment)) :
    own < source ∧ selected = source ∧ reading = some (payment, true) := by
  by_cases later : own < source
  · cases reading with
    | none => simp [borrowedJob, later] at accepted
    | some pair =>
      obtain ⟨progress, same⟩ := pair
      cases same with
      | false => simp [borrowedJob, later] at accepted
      | true =>
        simp [borrowedJob, later] at accepted
        exact ⟨later, accepted.1.symm, by rw [accepted.2]⟩
  · simp [borrowedJob, later] at accepted

/-- Every reopened discharge must have its own coverage at the same later position.
The receipt cannot borrow a resolution's payment or move it across recovery media. -/
theorem reopened_payment_is_covered {Db T : Type} {units resolves own source selected : Nat}
    {moved origin closes : Bool} (kind : origin = true ↔ Originates units resolves)
    (reopened : Reopens moved origin closes) {reading : Option (T × Bool)} {payment : T}
    (accepted : borrowedJob own source reading = some (selected, payment))
    (coverage : Nat → Db → Option Bool) (db : Db) (paid : Covered (coverage source db)) :
    0 < units ∧ resolves = 0 ∧ moved = false ∧ closes = true ∧ own < selected ∧
      coverage selected db = some true ∧ reading = some (payment, true) := by
  obtain ⟨later, same, exactJob⟩ := borrowing_preserves_the_paying_job accepted
  obtain ⟨nonempty, original⟩ := kind.mp reopened.1
  subst selected
  exact ⟨nonempty, original, reopened.2.2, reopened.2.1, later, paid, exactJob⟩

#print axioms borrowing_preserves_the_paying_job
#print axioms reopened_payment_is_covered
#print axioms omission_requires_disposal
#print axioms a_live_copy_keeps_its_date

end RTDB.Erase.Outstanding
