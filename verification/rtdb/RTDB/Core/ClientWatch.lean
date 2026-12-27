namespace RTDB.Core.ClientWatch
inductive WatchAdmission where
  | answer
  | join
  | register
  deriving DecidableEq, Repr

inductive PrincipalStep where
  | keep
  | select
  | refuse
  deriving DecidableEq, Repr

inductive LaneUpkeep where
  | keep
  | close
  | rotate
  deriving DecidableEq, Repr

inductive LaneAfterRelease where
  | carries
  | idles
  | drained
  deriving DecidableEq, Repr

inductive LostRegistration where
  | unrelated
  | oldGone
  | keepOld
  | unplaced
  deriving DecidableEq, Repr

inductive RegistrationRole where
  | stale
  | leaving
  | current
  deriving DecidableEq, Repr

inductive ReplyForm where
  | subscribed
  | unsubscribed
  | refusal
  | changed
  | rescan
  | otherEvent
  | unreadable
  deriving DecidableEq, Repr

inductive LeavingStep where
  | stay
  | progress
  | ended
  | abandon
  deriving DecidableEq, Repr

def sessionReclaimable (handles : Nat) (idle_expired : Bool) : Prop :=
  handles = 1 ∧ idle_expired

def nextIdentity (last : Nat) : Option Nat :=
  if last + 1 < 2 ^ 64 then some (last + 1) else none

def watchAdmission (known_change : Bool) (start : Nat) (after : Nat) : WatchAdmission :=
  if known_change then .answer else if start ≤ after then .join else .register

def passesCut (pos : Nat) (cut : Nat) : Prop :=
  cut < pos

def eventIsUsable (through : Nat) (start : Nat) (resumable : Bool) : Prop :=
  start ≤ through ∧ resumable

def principalStep (selected : Bool) (same : Bool) : PrincipalStep :=
  if selected then (if same then .keep else .refuse) else .select

def forgetsPrincipal (refused : Bool) (principal_lane : Bool) : Prop :=
  refused ∧ principal_lane

def laneAccepts (full : Bool) (retiring : Bool) : Prop :=
  full = false ∧ retiring = false

def laneUpkeep (idle : Bool) (idle_expired : Bool) (rotation_due : Bool) : LaneUpkeep :=
  if idle then (if idle_expired then .close else .keep)
  else if rotation_due then .rotate else .keep

def laneAfterRelease (empty : Bool) (retiring : Bool) : LaneAfterRelease :=
  if empty then (if retiring then .drained else .idles) else .carries

def registrationMoves (current : Bool) (leaving : Bool) : Prop :=
  current ∧ leaving = false

def registrationRole (leaving : Bool) (current : Bool) : RegistrationRole :=
  if leaving then .leaving else if current then .current else .stale

def lostRegistration (role : RegistrationRole) (has_old : Bool) : LostRegistration :=
  match role with
  | .current => if has_old then .keepOld else .unplaced
  | .leaving => .oldGone
  | .stale => .unrelated

def keepsOld (failed_is_current : Bool) (has_old : Bool) : Prop :=
  failed_is_current ∧ has_old

def movesFromFullLane (overflow : Bool) (shared : Bool) : Prop :=
  overflow = false ∨ shared

def pageEndsRegistration (ended : Bool) (stopped : Bool) : Prop :=
  ended ∨ stopped

def leavingStep (form : ReplyForm) : LeavingStep :=
  match form with
  | .subscribed => .stay
  | .changed => .progress
  | .refusal | .unsubscribed | .rescan => .ended
  | .otherEvent | .unreadable => .abandon

def confirmationBatchFull (pending : Nat) (most : Nat) : Prop :=
  most ≤ pending

def confirmationsCorrespond (replies : Nat) (asked : Nat) (same_scopes : Bool) : Prop :=
  replies = asked ∧ same_scopes

/-- A live client handle rules out reclamation, even after expiry. -/
theorem live_handle (handles : Nat) (expired : Bool) (live : 1 < handles) :
    ¬ sessionReclaimable handles expired := by
  intro h
  exact (Nat.ne_of_gt live) h.1

/-- Exhaustion is permanent within the identity space, and every issued number is fresh. -/
theorem fresh_identity (last : Nat) :
    (nextIdentity last = none ↔ 2 ^ 64 ≤ last + 1) ∧
    ∀ n, nextIdentity last = some n → last < n ∧ n < 2 ^ 64 := by
  unfold nextIdentity
  split <;> simp <;> omega

/-- A registration that a waiter joins can carry every resumable update past its cut. -/
theorem joined_news (known : Bool) (start cut pos : Nat)
    (joined : watchAdmission known start cut = .join) (news : passesCut pos cut) :
    eventIsUsable pos start true := by
  unfold watchAdmission at joined
  split at joined
  · contradiction
  split at joined
  · exact ⟨Nat.le_trans ‹start ≤ cut› (Nat.le_of_lt news), rfl⟩
  · contradiction

/-- A selected principal changes only after a refusal on its own lane. -/
theorem principal_stands (refused own : Bool) (kept : ¬ forgetsPrincipal refused own) :
    (refused = false ∨ own = false) ∧ principalStep true false = .refuse := by
  cases refused <;> cases own <;> simp_all [forgetsPrincipal, principalStep]

theorem idle_never_rotates (expired due : Bool) :
    laneUpkeep true expired due ≠ .rotate := by
  simp [laneUpkeep]
  split <;> decide

theorem drained_takes_nothing (empty retiring full : Bool)
    (drained : laneAfterRelease empty retiring = .drained) :
    ¬ laneAccepts full retiring := by
  cases empty <;> cases retiring <;> simp_all [laneAfterRelease, laneAccepts]

/-- A move cannot overlap its predecessor, even if both flags are set. -/
theorem move_iff_current (current leaving : Bool) :
    registrationMoves current leaving ↔ registrationRole leaving current = .current := by
  cases current <;> cases leaving <;> simp [registrationMoves, registrationRole]

theorem fallback_iff (role : RegistrationRole) (old : Bool) :
    lostRegistration role old = .keepOld ↔ keepsOld (decide (role = .current)) old := by
  cases role <;> cases old <;> simp [lostRegistration, keepsOld]

theorem overflow_stops_iff (overflow shared : Bool) :
    ¬ movesFromFullLane overflow shared ↔ overflow = true ∧ shared = false := by
  cases overflow <;> cases shared <;> simp [movesFromFullLane]

theorem page_continues_iff (ended stopped : Bool) :
    ¬ pageEndsRegistration ended stopped ↔ ended = false ∧ stopped = false := by
  cases ended <;> cases stopped <;> simp [pageEndsRegistration]

theorem progress_iff_change (reply : ReplyForm) :
    leavingStep reply = .progress ↔ reply = .changed := by
  cases reply <;> decide

/-- A complete answer to a full batch has at least the dispatch threshold of replies. -/
theorem full_batch_replies (asked replies limit : Nat) (same : Bool)
    (sent : confirmationBatchFull asked limit) (ok : confirmationsCorrespond replies asked same) :
    limit ≤ replies ∧ same = true := by
  exact ⟨ok.1.symm ▸ sent, ok.2⟩

end RTDB.Core.ClientWatch
