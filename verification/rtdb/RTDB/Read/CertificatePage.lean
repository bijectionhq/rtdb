set_option autoImplicit false

/-!
# RTDB.Read.CertificatePage

What a client accepts as the opening, the window and the continuation of a certified page.

The caller authenticates every seal, digest and frame.
These rules judge the positions, the times and the presence flags that remain.
The area `certificate_page` links them to `rtdb-adapter-api` `certificate_step`.
-/

namespace RTDB.Read.CertificatePage

/-! ## Birth -/

def atOrAfter (position after : Nat) : Prop := after ≤ position

def realPosition (position : Nat) : Prop := 0 < position

/-- None of three kinds of evidence is present. -/
def bare (a b c : Bool) : Prop := a = false ∧ b = false ∧ c = false

def origin (position : Nat) (frame sealed : Bool) : Prop :=
  position = 0 ∧ frame = false ∧ sealed = false

def atBirth (position : Nat) (stated : Option Int) (through : Nat) (signed : Option Int) : Prop :=
  realPosition position ∧ position = through ∧ stated = signed

/-- A strict prefix has no signed time to compare. The endpoint has one. -/
def withinBirth (position : Nat) (stated : Option Int) (through : Nat) (signed : Option Int) : Prop :=
  position < through ∨ (position = through ∧ stated = signed)

def registryBase (after : Nat) (selected : Option Nat) (start : Nat) : Option Nat :=
  if selected = some after ∧ after + 1 < start then some (start - 1) else none

def birthInputs {α β : Type} (certificate : Bool) (sealed : Option α) (frame : Option β) : Option (α × β) :=
  match certificate, sealed, frame with
  | false, some sealBytes, some opening => some (sealBytes, opening)
  | _, _, _ => none

inductive BirthRoot (α : Type) where
  | genesis (root : Option α)
  | imported (root : α) (opened : Bool)

def birthRoot {α : Type} : BirthRoot α → Option (Option α)
  | .genesis root => some root
  | .imported root true => some (some root)
  | .imported _ false => none

/-- An enlarged window starts after the signed cursor and ends right before the record that opened the gap. -/
theorem registry_gap {after start base : Nat} {selected : Option Nat}
    (gap : registryBase after selected start = some base) :
    selected = some after ∧ after < base ∧ base + 1 = start := by
  unfold registryBase at gap
  split at gap
  · rename_i enlarged
    have wide := enlarged.2
    have ends : start - 1 = base := Option.some.inj gap
    exact ⟨enlarged.1, by omega, by omega⟩
  · cases gap

/-- An exact birth read is the inherited one that stops at the endpoint. -/
theorem exact_birth (position : Nat) (stated : Option Int) (through : Nat) (signed : Option Int) :
    atBirth position stated through signed ↔
      realPosition position ∧ withinBirth position stated through signed ∧ position = through := by
  unfold atBirth withinBirth
  constructor
  · rintro ⟨real, same, time⟩
    exact ⟨real, Or.inr ⟨same, time⟩, same⟩
  · rintro ⟨real, before | ⟨_, time⟩, same⟩
    · exact absurd same (Nat.ne_of_lt before)
    · exact ⟨real, same, time⟩

theorem birth_opens_its_own_frame {α β : Type} (certificate : Bool) (sealed : Option α) (frame : Option β)
    (sealBytes : α) (opening : β) :
    birthInputs certificate sealed frame = some (sealBytes, opening) ↔
      certificate = false ∧ sealed = some sealBytes ∧ frame = some opening := by
  cases certificate <;> cases sealed <;> cases frame <;> simp [birthInputs]

/-- An import never passes for a genesis without a root. -/
theorem an_import_opens_its_root {α : Type} (root stated : α) (opened : Bool) :
    (birthRoot (.imported root opened) = some (some stated) ↔ opened = true ∧ root = stated) ∧
      birthRoot (.imported root opened) ≠ some none := by
  cases opened <;> simp [birthRoot]

/-- The empty cut answers only a cursor that stands at the start, and it opens nothing. -/
theorem the_empty_cut {position : Nat} {frame sealed : Bool} (empty : origin position frame sealed) :
    (∀ after, atOrAfter position after → after = 0) ∧ bare false frame sealed := by
  unfold origin at empty
  unfold atOrAfter bare
  obtain ⟨zero, lone⟩ := empty
  exact ⟨fun after reached => by omega, rfl, lone⟩

/-! ## Certificates -/

/-- Only the strongest kind of seal, with its genesis and its bytes, opens a frame. -/
def sealInlined (strongest : Bool) (genesis sealBytes : Nat) : Prop :=
  strongest = true ∧ 0 < genesis ∧ 0 < sealBytes

def digestSized (length : Nat) : Prop := length = 32

def signedTime (signed stated : Option Int) : Prop := signed = none ∨ stated = signed

def completes (complete : Bool) (endsAt requested : Option Nat) : Prop :=
  complete = true ↔ endsAt = requested

def versionAgrees (stated requested : Nat) : Prop := stated = requested

def ownerOpening (window selection : Bool) : Prop := window = false ∧ selection = false

def coversDatabase (tables : Nat) : Prop := tables = 0

theorem a_digest_is_a_whole_genesis {strongest : Bool} {genesis sealBytes : Nat} (sized : digestSized genesis) :
    sealInlined strongest genesis sealBytes ↔ strongest = true ∧ 0 < sealBytes := by
  unfold digestSized at sized
  subst sized
  simp [sealInlined]

/-- A signed time cannot be left out of the statement. -/
theorem a_signed_time_is_stated (time : Int) (stated : Option Int) :
    signedTime (some time) stated ↔ stated = some time := by
  simp [signedTime]

theorem an_early_end_is_incomplete {complete : Bool} {endsAt requested : Option Nat}
    (early : endsAt ≠ requested) : completes complete endsAt requested ↔ complete = false := by
  simp [completes, early]

theorem one_version_answers {a b requested : Nat}
    (one : versionAgrees a requested) (other : versionAgrees b requested) : a = b := by
  unfold versionAgrees at one other
  omega

theorem an_owner_opening_binds_no_window (window selection : Bool) :
    ownerOpening window selection ↔ bare window selection false := by
  simp [ownerOpening, bare]

theorem a_named_table_narrows {tables : Nat} (named : 0 < tables) : ¬ coversDatabase tables := by
  unfold coversDatabase
  omega

/-! ## Change pages -/

def changePage (resumes : Bool) (position after : Nat) (owner inherited : Bool) : Prop :=
  resumes = true ∧ atOrAfter position after ∧ owner = false ∧ inherited = false

def inheritedPage (resumes : Bool) (position after : Nat) : Prop :=
  resumes = true ∧ atOrAfter position after ∧ realPosition position

def inheritedEvidence (sealed frame certificate owner : Bool) : Prop :=
  bare sealed frame certificate ∧ owner = false

def ownerPage (resumes : Bool) (position after complete : Nat) : Prop :=
  resumes = true ∧ atOrAfter position after ∧ position ≤ complete

def ownerEvidence (sameOwner sealed frame certificate inherited : Bool) : Prop :=
  sameOwner = true ∧ bare sealed frame certificate ∧ inherited = false

/-- Event keys are digests of 32 bytes. An end, where there is one, is a later whole key. -/
def eventWindow (start stop : Option Nat) (later : Bool) : Prop :=
  start = some 32 ∧ ∀ size, stop = some size → size = 32 ∧ later = true

inductive Route where
  | refuse
  | checkEvents
  | advanced

def ownerRoute (resumed after position complete : Nat) (barePage : Bool) : Route :=
  if barePage = false ∨ resumed ≠ after ∨ position < after ∨ complete < position then .refuse
  else if after = position then .checkEvents
  else .advanced

/-- A page of the shard itself differs from an inherited one only at the origin. -/
theorem an_own_page_with_a_cut {resumes : Bool} {position after : Nat} {owner inherited : Bool}
    (admitted : changePage resumes position after owner inherited) :
    inheritedPage resumes position after ↔ realPosition position := by
  unfold changePage at admitted
  simp [inheritedPage, admitted.1, admitted.2.1]

theorem owner_evidence_is_not_inherited {sameOwner sealed frame certificate inherited : Bool}
    (admitted : ownerEvidence sameOwner sealed frame certificate inherited) (owner : Bool) :
    inherited = false ∧ (inheritedEvidence sealed frame certificate owner ↔ owner = false) := by
  unfold ownerEvidence at admitted
  exact ⟨admitted.2.2, by simp [inheritedEvidence, admitted.2.1]⟩

theorem a_window_ends_on_a_later_key {start : Option Nat} {size : Nat} {later : Bool}
    (admitted : eventWindow start (some size) later) : start = some 32 ∧ size = 32 ∧ later = true := by
  unfold eventWindow at admitted
  exact ⟨admitted.1, admitted.2 size rfl⟩

theorem not_refused {resumed after position complete : Nat} {barePage : Bool}
    (admitted : ¬ (barePage = false ∨ resumed ≠ after ∨ position < after ∨ complete < position)) :
    barePage = true ∧ resumed = after ∧ ownerPage true position after complete := by
  unfold ownerPage atOrAfter
  refine ⟨?_, ?_, rfl, ?_, ?_⟩
  · cases barePage with
    | true => rfl
    | false => exact (admitted (Or.inl rfl)).elim
  · exact Decidable.byContradiction fun other => admitted (Or.inr (Or.inl other))
  · exact Nat.le_of_not_lt fun low => admitted (Or.inr (Or.inr (Or.inl low)))
  · exact Nat.le_of_not_lt fun high => admitted (Or.inr (Or.inr (Or.inr high)))

/-- A page that needs no event order has passed whole versions, and none beyond the owner's complete position. -/
theorem an_advanced_page_moves {resumed after position complete : Nat} {barePage : Bool}
    (route : ownerRoute resumed after position complete barePage = .advanced) :
    resumed = after ∧ after < position ∧ position ≤ complete := by
  unfold ownerRoute at route
  split at route
  · cases route
  · rename_i admitted
    have bounds := not_refused admitted
    unfold ownerPage atOrAfter at bounds
    have low := bounds.2.2.2.1
    split at route
    · cases route
    · rename_i moved
      exact ⟨bounds.2.1, Nat.lt_of_le_of_ne low moved, bounds.2.2.2.2⟩

/-- Event keys order a page only within the version it resumes in. -/
theorem checked_events_stay_in_one_version {resumed after position complete : Nat} {barePage : Bool}
    (route : ownerRoute resumed after position complete barePage = .checkEvents) :
    after = position ∧ ownerPage true position after complete := by
  unfold ownerRoute at route
  split at route
  · cases route
  · rename_i admitted
    split at route
    · rename_i same
      exact ⟨same, (not_refused admitted).2.2⟩
    · cases route

/-! ## Scan pages -/

def scanItem {α : Type} (count : Nat) (item : Option α) : Option α :=
  if count = 1 then item else none

/-- A page either ends its scan with rows or continues a section. -/
def scanShape (complete continued : Bool) : Prop := complete = (!continued)

def scanNext {α : Type} (keyset ranked metadata : Bool) (next : Option α) : Except Unit (Option α) :=
  if keyset || ranked || metadata then .error () else .ok next

def ownerHistory {α : Type} (epoch : Nat) (time : Option Int) (statedEpoch : Nat) (statedTime : Option Int)
    (candidate : α) : Option α :=
  if epoch = statedEpoch then if time = statedTime then some candidate else none else none

/-- A cursor of another cut is refused. An absent one is not. -/
def boundToken {α : Type} : Option (Bool × α) → Option (Option α)
  | none => some none
  | some (true, token) => some (some token)
  | some (false, _) => none

def scanTokens {α : Type} (before after : Option (Bool × α)) : Option (Option α × Option α) :=
  (boundToken before).bind fun predecessor => (boundToken after).map fun successor => (predecessor, successor)

theorem one_answer_alone {α : Type} (count : Nat) (item : Option α) (value : α) :
    scanItem count item = some value ↔ count = 1 ∧ item = some value := by
  by_cases one : count = 1 <;> simp [scanItem, one]

theorem a_scan_ends_or_continues (complete continued : Bool) :
    scanShape complete continued ↔ (complete = true ↔ continued = false) := by
  cases complete <;> cases continued <;> simp [scanShape]

theorem a_scan_cursor_stands_alone {α : Type} (keyset ranked metadata : Bool) (next cursor : Option α) :
    scanNext keyset ranked metadata next = .ok cursor ↔ bare keyset ranked metadata ∧ next = cursor := by
  cases keyset <;> cases ranked <;> cases metadata <;> simp [scanNext, bare]

/-- A history is released only for its own epoch and time, and an absent time matches only an absent one. -/
theorem history_keeps_its_epoch {α : Type} (epoch : Nat) (time : Option Int) (statedEpoch : Nat)
    (statedTime : Option Int) (candidate value : α) :
    ownerHistory epoch time statedEpoch statedTime candidate = some value ↔
      epoch = statedEpoch ∧ time = statedTime ∧ candidate = value := by
  by_cases sameEpoch : epoch = statedEpoch <;> by_cases sameTime : time = statedTime <;>
    simp [ownerHistory, sameEpoch, sameTime]

theorem tokens_keep_their_slots {α : Type} (before after : α) :
    scanTokens (some (true, before)) (some (true, after)) = some (some before, some after) := rfl

theorem a_foreign_cursor_refuses_both {α : Type} (token : α) (other : Option (Bool × α)) :
    scanTokens (some (false, token)) other = none ∧ scanTokens other (some (false, token)) = none := by
  refine ⟨rfl, ?_⟩
  rcases other with _ | ⟨_ | _, _⟩ <;> rfl

end RTDB.Read.CertificatePage
