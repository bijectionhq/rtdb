import RTDB.Erase.PendingRoot
import RTDB.Erase.FailedAudit

/-!
# Evidence owed by a family receipt

An unproven erase reports the original date of each relative that can still hold a row.
The progress record and the collection ledger each have a way to discharge a relative.
Reading the ledger can fail, in which case there is no report.
-/

namespace RTDB.Erase.Outstanding

def NeedsReview (count : Nat) : Prop := 0 < count

def NeedsUndated (lines : Nat) : Prop := lines = 0

def candidate {T E : Type} : Except (E × Bool) (T × Bool) → Except E (Option T)
  | .ok (state, true) => .ok (some state)
  | .ok (_, false) => .ok none
  | .error (_, true) => .ok none
  | .error (reason, false) => .error reason

theorem only_a_purged_read_can_reach_the_archive {T E : Type}
    (reading : Except (E × Bool) (T × Bool)) (state : T) :
    candidate reading = .ok (some state) ↔ reading = .ok (state, true) := by
  cases reading with
  | error failure =>
    obtain ⟨_, held⟩ := failure
    cases held <;> simp [candidate]
  | ok pair =>
    obtain ⟨_, purged⟩ := pair
    cases purged <;> simp [candidate]

/-- A wait still calls for evidence. Even with no dated line, a last word names a debt. -/
theorem a_wait_never_reports_an_empty_set {T E Line : Type}
    {reading : Except (E × Bool) (T × Bool)} (waiting : candidate reading = .ok none)
    (lines : List Line) (undated : Line) :
    (∀ state, reading ≠ .ok (state, true)) ∧
      (∃ line, line ∈ lines ∨ (NeedsUndated lines.length ∧ line = undated)) := by
  constructor
  · intro state h
    have accepted := (only_a_purged_read_can_reach_the_archive reading state).mpr h
    rw [waiting] at accepted
    cases accepted
  · cases lines with
    | nil => exact ⟨undated, .inr ⟨rfl, rfl⟩⟩
    | cons first rest => exact ⟨first, .inl (by simp)⟩

#print axioms only_a_purged_read_can_reach_the_archive
#print axioms a_wait_never_reports_an_empty_set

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

def RecoverySource (sameBucket covered : Bool) : Prop := sameBucket = true ∧ covered = true

def MayReadSubjects (root search : Bool) : Prop := root = false ∧ search = false

def MaskAudited (passed debt : Bool) : Prop := passed = true ∧ debt = false

def MayReadLogs (settles discharged omitted : Bool) : Prop :=
  settles = true ∧ discharged = true ∧ omitted = false

def AuditPending (debt root : Bool) : Prop := debt = true ∨ root = true

/-- Every claimed member appears in the settlement.
Every retired member has a disposal, even if a rewrite was claimed for it earlier. -/
theorem log_review_requires_disposals {Db : Type} (retired claimed covered disposed : Db → Prop)
    {settles discharged omitted : Bool} (review : MayReadLogs settles discharged omitted)
    (missing : ∀ db, (claimed db ∧ ¬ covered db) ∨ (retired db ∧ ¬ disposed db) → omitted = true) :
    settles = true ∧ discharged = true ∧
      ∀ db, (claimed db → covered db) ∧ (retired db → disposed db) := by
  refine ⟨review.1, review.2.1, ?_⟩
  intro db
  constructor
  · intro claim
    apply Classical.byContradiction
    intro absent
    exact PendingRoot.both (missing db (.inl ⟨claim, absent⟩)) review.2.2
  · intro retiredDb
    apply Classical.byContradiction
    intro absent
    exact PendingRoot.both (missing db (.inr ⟨retiredDb, absent⟩)) review.2.2

inductive Action where
  | withdraw
  | publish

def afterArming {E : Type} : Except E Bool → Except E Action
  | .error reason => .error reason
  | .ok true => .ok .withdraw
  | .ok false => .ok .publish

theorem publish_iff_clear {E : Type} (reading : Except E Bool) :
    afterArming reading = .ok .publish ↔ reading = .ok false := by
  cases reading with
  | error => simp [afterArming]
  | ok debt => cases debt <;> simp [afterArming]

/-- The first mask audit and the reread after arming can observe different passes.
Publication requires the final reading to account for every failed pass. -/
theorem publication_answers_new_failures {Pass E : Type} {r : FailedAudit.Records Pass}
    (world : FailedAudit.World r) {root search passed debt latestDebt latestRoot : Bool}
    (subjects : MayReadSubjects root search) (mask : MaskAudited passed debt)
    (failures : r.Reached → latestDebt = true) {reading : Except E Bool}
    (observed : ∀ b, reading = .ok b → (b = true ↔ AuditPending latestDebt latestRoot))
    (published : afterArming reading = .ok .publish) :
    root = false ∧ search = false ∧ passed = true ∧ debt = false ∧ latestRoot = false ∧
      ∀ q, r.failed q → ∃ p, r.passed p ∧ world.audited q ≤ world.audited p := by
  have clear : ¬ AuditPending latestDebt latestRoot := fun due =>
    Bool.noConfusion ((observed false ((publish_iff_clear reading).mp published)).mpr due)
  refine ⟨subjects.1, subjects.2, mask.1, mask.2, ?_, ?_⟩
  · have noRoot : latestRoot ≠ true := fun h => clear (.inr h)
    simpa using noRoot
  · intro q failed
    exact FailedAudit.a_passed_audit_follows_each_failure world
      (fun reached => clear (.inl (failures reached))) failed

#print axioms log_review_requires_disposals
#print axioms publish_iff_clear
#print axioms publication_answers_new_failures
#print axioms borrowing_preserves_the_paying_job
#print axioms reopened_payment_is_covered
#print axioms omission_requires_disposal
#print axioms a_live_copy_keeps_its_date

end RTDB.Erase.Outstanding
