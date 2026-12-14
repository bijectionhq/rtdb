/- The Control observation for one authenticated principal and full issued retry key. -/
namespace RTDB.Trust.ReceiptScope

abbrev Actor := Nat
abbrev Birth := Nat
abbrev Namespace := Nat

inductive Entry (α : Type) where
  | absent
  | present (value : α)
  | unreadable
  deriving DecidableEq, Repr

structure OriginalSlot where
  birth : Birth
  grantNamespace : Namespace
  deriving DecidableEq, Repr

inductive Disposition where
  | pending
  | recorded
  | terminal
  deriving DecidableEq, Repr

inductive Decision where
  | order (slot : OriginalSlot)
  | resolve (slot : OriginalSlot) (disposition : Disposition)
  | rebound
  | indeterminate
  deriving DecidableEq, Repr

abbrev ControlIndex := Actor → Entry Birth
abbrev BirthHistory := Birth → Entry OriginalSlot
abbrev Receipts := OriginalSlot → Entry Disposition

def installBirth (index : ControlIndex) (actor : Actor) (birth : Birth) : ControlIndex :=
  fun each =>
    if each = actor then
      match index actor with
      | .absent => .present birth
      | current => current
    else index each

def retireBirth (index : ControlIndex) (actor : Actor) (receiptRetired : Bool) : ControlIndex :=
  fun each => if each = actor ∧ receiptRetired = true then .absent else index each

def settle (index : ControlIndex) (actor : Actor) (named : Birth) (candidate : Namespace)
    (history : BirthHistory) (receipts : Receipts) (disclose : Birth → Bool) : Decision :=
  match index actor with
  | .absent | .unreadable => .indeterminate
  | .present original =>
    if !disclose original then .indeterminate else
    match history original with
    | .unreadable => .indeterminate
    | .absent =>
      if original ≠ named then .rebound else
      let slot : OriginalSlot := ⟨original, candidate⟩
      match receipts slot with
      | .absent => .order slot
      | .present _ | .unreadable => .indeterminate
    | .present slot =>
      if slot.birth ≠ original then .indeterminate else
      match receipts slot with
      | .present found => .resolve slot found
      | .absent | .unreadable => .indeterminate

theorem first_claim_selects_birth (index : ControlIndex) (actor : Actor) (birth : Birth)
    (empty : index actor = .absent) :
    installBirth index actor birth actor = .present birth := by
  simp [installBirth, empty]

theorem original_birth_is_immutable (index : ControlIndex) (actor : Actor) (first replacement : Birth)
    (held : index actor = .present first) :
    installBirth index actor replacement actor = .present first := by
  simp [installBirth, held]

theorem only_receipt_retirement_clears_the_binding (index : ControlIndex) (actor : Actor) :
    retireBirth index actor false actor = index actor ∧
    retireBirth index actor true actor = .absent := by
  simp [retireBirth]

theorem another_actor_cannot_change_lookup (index : ControlIndex) (actor other : Actor)
    (different : actor ≠ other) (named : Birth) (candidate : Namespace)
    (history : BirthHistory) (receipts : Receipts) (disclose : Birth → Bool) :
    settle (installBirth index other named) actor named candidate history receipts disclose =
    settle index actor named candidate history receipts disclose := by
  simp [settle, installBirth, different]

theorem first_claim_precedes_order (index : ControlIndex) (actor : Actor)
    (named : Birth) (candidate : Namespace) (history : BirthHistory)
    (receipts : Receipts) (disclose : Birth → Bool) (empty : index actor = .absent) :
    settle index actor named candidate history receipts disclose = .indeterminate := by
  simp [settle, empty]

theorem lost_reply_stays_at_the_original_slot (index : ControlIndex) (actor : Actor)
    (named : Birth) (candidate : Namespace) (history : BirthHistory)
    (receipts : Receipts) (disclose : Birth → Bool) (slot : OriginalSlot)
    (bound : index actor = .present slot.birth) (known : history slot.birth = .present slot)
    (found : receipts slot = .present .recorded) (allowed : disclose slot.birth = true) :
    settle index actor named candidate history receipts disclose = .resolve slot .recorded := by
  simp [settle, bound, known, found, allowed]

theorem rebind_with_proved_original_absence_releases_the_key (index : ControlIndex)
    (actor : Actor) (named original : Birth) (candidate : Namespace) (history : BirthHistory)
    (receipts : Receipts) (disclose : Birth → Bool)
    (bound : index actor = .present original) (different : original ≠ named)
    (unbound : history original = .absent) (allowed : disclose original = true) :
    settle index actor named candidate history receipts disclose = .rebound := by
  simp [settle, bound, different, unbound, allowed]

theorem unreadable_original_history_preserves_indeterminacy (index : ControlIndex)
    (actor : Actor) (named original : Birth) (candidate : Namespace) (history : BirthHistory)
    (receipts : Receipts) (disclose : Birth → Bool)
    (bound : index actor = .present original) (unknown : history original = .unreadable) :
    settle index actor named candidate history receipts disclose = .indeterminate := by
  simp [settle, bound, unknown]

end RTDB.Trust.ReceiptScope

#print axioms RTDB.Trust.ReceiptScope.first_claim_selects_birth
#print axioms RTDB.Trust.ReceiptScope.original_birth_is_immutable
#print axioms RTDB.Trust.ReceiptScope.only_receipt_retirement_clears_the_binding
#print axioms RTDB.Trust.ReceiptScope.another_actor_cannot_change_lookup
#print axioms RTDB.Trust.ReceiptScope.first_claim_precedes_order
#print axioms RTDB.Trust.ReceiptScope.lost_reply_stays_at_the_original_slot
#print axioms RTDB.Trust.ReceiptScope.rebind_with_proved_original_absence_releases_the_key
#print axioms RTDB.Trust.ReceiptScope.unreadable_original_history_preserves_indeterminacy
