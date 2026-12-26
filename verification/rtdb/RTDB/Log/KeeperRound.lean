import Std

/-! A release round reports one answer per requested member, in order.
A final absence settles directly.
An outstanding duty carries whether its store answered during the attempt. -/

set_option autoImplicit false

namespace RTDB.Log.KeeperRound

def request (member repeated : Bool) : Prop := member = true ∧ repeated = false

def complete (requested received : Nat) (ordered : Bool) : Prop :=
  requested = received ∧ ordered = true

def settle (outstanding : Option Bool) (recorded : Bool) : Option Bool :=
  match outstanding with
  | none => some false
  | some false => if recorded then some true else none
  | some true => none

def sameIssue (stored observed : Nat) : Prop := stored = observed

def sameDuty (db segment members issue : Bool) : Prop :=
  db = true ∧ segment = true ∧ members = true ∧ issue = true

def scope (dutyHere dropHere : Bool) (named erased : Nat) : Prop :=
  dutyHere = true ∧ dropHere = true ∧ named = erased

def openGenesis (stored requested : Nat) (sameDatabase : Bool) : Prop :=
  stored = requested ∧ sameDatabase = true

/-- Opening an installed predecessor and settling its retirement cannot change the segment. -/
theorem opened_retirement (stored requested erased : Nat) (sameDatabase dutyHere dropHere : Bool) :
    (openGenesis stored requested sameDatabase ∧ scope dutyHere dropHere requested erased) ↔
      stored = requested ∧ stored = erased ∧ sameDatabase = true ∧ dutyHere = true ∧ dropHere = true := by
  constructor
  · rintro ⟨⟨name, db⟩, duty, drop, retired⟩
    exact ⟨name, name.trans retired, db, duty, drop⟩
  · rintro ⟨name, retired, db, duty, drop⟩
    exact ⟨⟨name, db⟩, duty, drop, name.symm.trans retired⟩

#print axioms opened_retirement

/-- Pairwise equality on a zipped prefix establishes exact membership only with the length check. -/
theorem complete_iff {α : Type} [DecidableEq α] (replies owed : List α) :
    complete owed.length replies.length ((replies.zip owed).all fun p => decide (p.1 = p.2)) ↔
      replies = owed := by
  induction replies generalizing owed with
  | nil => cases owed <;> simp [complete]
  | cons x xs ih =>
      cases owed with
      | nil => simp [complete]
      | cons y ys =>
          by_cases eq : x = y
          · subst y
            simpa [complete] using ih ys
          · simp [complete, eq]

/-- Changing the store incarnation cannot authorize a second request to the same keeper. -/
theorem repeated_keeper_refused {α : Type} (keeper : α → Nat) (earlier later : α)
    (before between : List α) (member : Bool) (same : keeper earlier = keeper later) :
    ¬ request member (decide (keeper later ∈ (before ++ earlier :: between).map keeper)) := by
  simp [request, same]

/-- A receipt says whether the operator's statement was used.
No such receipt exists while the original store is answering. -/
theorem settled_iff (outstanding : Option Bool) (recorded stated : Bool) :
    settle outstanding recorded = some stated ↔
      (outstanding = none ∧ stated = false) ∨
      (outstanding = some false ∧ recorded = true ∧ stated = true) := by
  cases outstanding with
  | none => cases recorded <;> cases stated <;> decide
  | some answered => cases answered <;> cases recorded <;> cases stated <;> decide

/-- A duty comparison and a regional retirement refer to the same segment and exact issue time. -/
theorem same_retirement (db segment members dutyHere dropHere : Bool)
    (stored observed named erased : Nat)
    (duty : sameDuty db segment members (decide (stored = observed)))
    (retired : scope dutyHere dropHere named erased) :
    sameIssue stored observed ∧ named = erased ∧ members = true := by
  have issued : stored = observed := of_decide_eq_true duty.2.2.2
  exact ⟨issued, retired.2.2, duty.2.2.1⟩

end RTDB.Log.KeeperRound
