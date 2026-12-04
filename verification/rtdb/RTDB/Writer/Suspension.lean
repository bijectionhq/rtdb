import Std

namespace RTDB.Writer.Suspension

structure Request where
  epoch : Nat
  key : Nat
  deriving DecidableEq

structure Receipt where
  request : Request
  fence : Nat
  deriving DecidableEq

structure Resume where
  suspension : Receipt
  key : Nat
  through : Nat
  deriving DecidableEq

inductive Record where
  | vacant
  | suspending (request : Request) (retired : Nat)
  | suspended (receipt : Receipt) (verified retired : Nat)
  | resuming (resume : Resume) (retired : Nat)
  | resumed (resume : Resume) (successor retired : Nat)

def Record.retiredThrough : Record → Nat
  | .vacant => 0
  | .suspending _ retired | .suspended _ _ retired
  | .resuming _ retired | .resumed _ _ retired => retired

def Record.blocksCommits : Record → Bool
  | .suspending .. | .suspended .. => true
  | .vacant | .resuming .. | .resumed .. => false

inductive Step : Record → Record → Prop where
  | beginFirst (request : Request) (live : 0 < request.epoch) :
      Step .vacant (.suspending request 0)
  | beginNext (previous : Resume) (successor retired : Nat) (request : Request)
      (live : retired < request.epoch) :
      Step (.resumed previous successor retired) (.suspending request retired)
  | decide (receipt : Receipt) (retired : Nat) :
      Step (.suspending receipt.request retired) (.suspended receipt receipt.fence retired)
  | verify (receipt : Receipt) (verified through retired : Nat) (advance : verified ≤ through) :
      Step (.suspended receipt verified retired) (.suspended receipt through retired)
  | clear (resume : Resume) (retired parkVersion : Nat)
      (allRetired : retired ≤ parkVersion) (oldRetired : resume.suspension.request.epoch ≤ parkVersion) :
      Step (.suspended resume.suspension resume.through retired) (.resuming resume parkVersion)
  | install (resume : Resume) (retired successor : Nat) (fresh : retired < successor) :
      Step (.resuming resume retired) (.resumed resume successor retired)

theorem a_transition_never_unretires_an_epoch {before after : Record} (step : Step before after) :
    before.retiredThrough ≤ after.retiredThrough := by
  cases step <;> simp [Record.retiredThrough] <;> assumption

theorem clearing_retires_the_park_and_requires_its_verified_cut (receipt : Receipt)
    (verified retired parkVersion : Nat) (resume : Resume)
    (step : Step (.suspended receipt verified retired) (.resuming resume parkVersion)) :
    verified = resume.through ∧ receipt = resume.suspension ∧
      retired ≤ parkVersion ∧ receipt.request.epoch ≤ parkVersion := by
  cases step
  exact ⟨rfl, rfl, by assumption, by assumption⟩

theorem the_successor_epoch_is_fresh (resume : Resume) (retired successor : Nat)
    (step : Step (.resuming resume retired) (.resumed resume successor retired)) :
    retired < successor := by
  cases step
  assumption

def suspensionReply (record : Record) (request : Request) : Option Receipt :=
  match record with
  | .suspended receipt .. => if receipt.request = request then some receipt else none
  | _ => none

def resumeDecision (record : Record) (request : Request) (key : Nat) : Option Resume :=
  match record with
  | .resuming resume _ | .resumed resume _ _ =>
      if resume.suspension.request = request ∧ resume.key = key then some resume else none
  | _ => none

theorem verification_preserves_the_suspend_reply (receipt : Receipt) (request : Request)
    (before through retired : Nat) :
    suspensionReply (.suspended receipt before retired) request =
      suspensionReply (.suspended receipt through retired) request := rfl

theorem installing_the_successor_preserves_the_resume_decision (resume : Resume)
    (request : Request) (key successor retired : Nat) :
    resumeDecision (.resuming resume retired) request key =
      resumeDecision (.resumed resume successor retired) request key := rfl

inductive ScopeDecision where
  | allowed | suspended | gone
  deriving DecidableEq

def scopeDecision (record : Record) (epoch : Option Nat) : ScopeDecision :=
  match epoch with
  | none => .allowed
  | some bound =>
      if bound ≤ record.retiredThrough then .gone
      else if record.blocksCommits then .suspended else .allowed

theorem an_epoch_call_is_rejected_under_suspension (record : Record) (epoch : Nat)
    (suspended : record.blocksCommits = true) :
    scopeDecision record (some epoch) ≠ .allowed := by
  by_cases retired : epoch ≤ record.retiredThrough <;> simp [scopeDecision, retired, suspended]

theorem a_retired_call_is_gone (record : Record) (epoch : Nat) (retired : epoch ≤ record.retiredThrough) :
    scopeDecision record (some epoch) = .gone := by
  simp [scopeDecision, retired]

inductive Operation where
  | erase | revokeCustody | other
  deriving DecidableEq

def Operation.erasure : Operation → Prop
  | .erase | .revokeCustody => True
  | .other => False

def erasureOnly (first fallback : List Operation) : Prop :=
  first ≠ [] ∧ ∀ op ∈ first ++ fallback, op.erasure

inductive Effect where
  | erase | revokeCustody | tally | other
  deriving DecidableEq

inductive Entry where
  | transaction (effects : List Effect)
  | historyWindow | restored | control

def Entry.commitsBeyondErasure : Entry → Prop
  | .transaction effects => Effect.other ∈ effects
  | .historyWindow | .restored => True
  | .control => False

def appendAdmitted (record : Record) (entry : Entry) : Prop :=
  record.blocksCommits = true → ¬entry.commitsBeyondErasure

theorem the_append_backstop_rejects_non_erasure (record : Record) (entry : Entry)
    (suspended : record.blocksCommits = true) (ordinary : entry.commitsBeyondErasure) :
    ¬appendAdmitted record entry :=
  fun admitted => admitted suspended ordinary

theorem erasures_and_custody_revocations_survive_both_checks (record : Record) :
    erasureOnly [.erase, .revokeCustody] [] ∧
      appendAdmitted record (.transaction [.erase, .revokeCustody, .tally]) := by
  simp [erasureOnly, Operation.erasure, appendAdmitted, Entry.commitsBeyondErasure]

theorem maintenance_records_survive_the_append_check (record : Record) :
    appendAdmitted record .control := by
  simp [appendAdmitted, Entry.commitsBeyondErasure]

theorem verification_extends_only_a_clean_prefix (entries : Nat → Entry) (fence verified through : Nat)
    (prior : ∀ pos, fence < pos → pos ≤ verified → ¬(entries pos).commitsBeyondErasure)
    (checked : ∀ pos, verified < pos → pos ≤ through → ¬(entries pos).commitsBeyondErasure) :
    ∀ pos, fence < pos → pos ≤ through → ¬(entries pos).commitsBeyondErasure := by
  intro pos afterFence atMostThrough
  by_cases earlier : pos ≤ verified
  · exact prior pos afterFence earlier
  · exact checked pos (by omega) atMostThrough

theorem both_park_reads_extend_the_verified_prefix (entries : Nat → Entry)
    (fence verified first parked : Nat)
    (prior : ∀ pos, fence < pos → pos ≤ verified → ¬(entries pos).commitsBeyondErasure)
    (beforePark : ∀ pos, verified < pos → pos ≤ first → ¬(entries pos).commitsBeyondErasure)
    (afterPark : ∀ pos, first < pos → pos ≤ parked → ¬(entries pos).commitsBeyondErasure) :
    ∀ pos, fence < pos → pos ≤ parked → ¬(entries pos).commitsBeyondErasure :=
  verification_extends_only_a_clean_prefix entries fence first parked
    (verification_extends_only_a_clean_prefix entries fence verified first prior beforePark) afterPark

theorem a_read_before_the_flag_cannot_seal_after_the_park
    (headAt : Nat → Nat) (read admission flag park seal : Nat)
    (ordered : read ≤ admission) (oldAdmission : admission < flag) (flagged : flag ≤ park)
    (afterPark : park ≤ seal) (advances : ∀ observed, observed < park → headAt observed < headAt park)
    (monotone : ∀ a b, a ≤ b → headAt a ≤ headAt b) :
    headAt read ≠ headAt seal := by
  have advanced := advances read (by omega)
  have reached := monotone park seal afterPark
  exact Nat.ne_of_lt (Nat.lt_of_lt_of_le advanced reached)

end RTDB.Writer.Suspension
