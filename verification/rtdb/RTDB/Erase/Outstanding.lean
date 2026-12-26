import RTDB.Erase.PendingRoot

/-!
# Roots recorded after the last word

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

#print axioms omission_requires_disposal
#print axioms a_live_copy_keeps_its_date

end RTDB.Erase.Outstanding
