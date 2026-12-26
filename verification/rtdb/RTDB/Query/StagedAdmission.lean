import Std

/-! A staged row overlay pays for both lists before combining edits at equal keys.
A staged instant overlay has its own table storage and cannot stamp the acceptance time. -/

namespace RTDB.Query.StagedAdmission

def editBudget (added removed limit : Nat) : Prop := added + removed ≤ limit

/-- Once a prefix has exceeded the limit, no later field can restore its budget. -/
def nextBytes (prior : Option Nat) (more cap : Nat) : Option Nat :=
  prior.bind fun used => if used + more ≤ cap then some (used + more) else none

theorem charge_in_parts (prior : Option Nat) (left right cap : Nat) :
    nextBytes (nextBytes prior left cap) right cap = nextBytes prior (left + right) cap := by
  cases prior with
  | none => rfl
  | some used =>
    by_cases fits : used + left ≤ cap
    · simp [nextBytes, fits, Nat.add_assoc]
    · have over : ¬used + (left + right) ≤ cap := by omega
      simp [nextBytes, fits, over]

/-- A prior edit is absent, a retraction (false), or an addition (true). -/
def mayFollow (prior : Option Bool) (adding : Bool) : Prop :=
  match prior with
  | none => True
  | some wasAddition => wasAddition = false ∧ adding = true

theorem two_edits_are_a_replacement (first second : Bool) :
    mayFollow (some first) second ↔ first = false ∧ second = true := by
  rfl

theorem no_third_edit (a b c : Bool) : ¬(mayFollow (some a) b ∧ mayFollow (some b) c) := by
  cases b <;> simp [mayFollow]

def storage (instant : Bool) (rows series limit : Nat) : Prop :=
  if instant then rows = 0 ∧ series ≤ limit else series = 0

def lifetime (expires accepted absolute relative : Bool) : Prop :=
  accepted = false ∧ (expires = false → absolute = false ∧ relative = false)

inductive EditIssue where
  | address
  | payload

def editIssue (address selected : Bool) (payload : Option Bool) : Option EditIssue :=
  if address && selected then
    match payload with
    | some false => some .payload
    | _ => none
  else some .address

theorem edit_admitted (address selected : Bool) (payload : Option Bool) :
    editIssue address selected payload = none ↔
      address = true ∧ selected = true ∧ payload ≠ some false := by
  cases payload with
  | none => cases address <;> cases selected <;> simp [editIssue]
  | some ok => cases address <;> cases selected <;> cases ok <;> simp [editIssue]

theorem unselected_refused_first (address : Bool) (payload : Option Bool) :
    editIssue address false payload = some .address := by
  simp [editIssue]

theorem every_input_edit_counts {α : Type} (added removed : List α) (limit : Nat) :
    editBudget added.length removed.length limit ↔ (removed ++ added).length ≤ limit := by
  simp [editBudget, Nat.add_comm]

theorem mixed_storage_refused (instant : Bool) {rows series : Nat} (limit : Nat)
    (hasRows : 0 < rows) (hasSeries : 0 < series) : ¬storage instant rows series limit := by
  cases instant <;> simp [storage, Nat.ne_of_gt hasRows, Nat.ne_of_gt hasSeries]

theorem staged_samples_are_unaccepted (expires absolute relative : Bool) :
    ¬lifetime expires true absolute relative := by
  simp [lifetime]

end RTDB.Query.StagedAdmission
