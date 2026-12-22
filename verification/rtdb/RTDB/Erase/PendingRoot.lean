import Std

/-!
# A root over files that were written under older masks

A pass covers a database through its newest published root. A writer can still hold files that it wrote before the erase was
acknowledged. It names them in a root that is `pending` while the erase jobs run, and publishes the root after them. The
position of the root says nothing about the masks of its files, and neither does its history.

The state is that of one database and one erase. `loose` files have no root yet, `dirty` files hold a row the erase covers.

Rules, and what they stand for in the code:

* `pendingDue`: a pass is due for a database with a pending or owed root that no audit judged (`joins::pass_due`). Without
  it, a job that finds the older root covered ends well without a look at the new files.
* `owes`: a root whose job is only armed is recorded as owed before it is published (`ErasureStorage::owe_root`).
* `receiptAsks`: a receipt waits until every pending and owed root is judged (`Collector::images_through`,
  `EraseEvidence::owes_a_root`).

`a_receipt_is_final` needs all three. Each control drops one of them, for one way in which the files arrive.
`a_published_root_is_clean` is what a birth asks (`joins::tells_later`), since a later root names the files of the roots
before it.

Premises: an audit that passes read the files of every root that it judges, and a root is registered before its job runs.
An upload that no root names yet is held by its claim, which this model does not contain. A pass is one step here, and no
root leaves the register before it is published. `RTDB.Erase.DroppedRoot` splits the pass and the receipt, and lets a
takeover drop a pending root between their readings.
-/

namespace RTDB.Erase.PendingRoot

structure Rules where
  pendingDue : Bool
  owes : Bool
  receiptAsks : Bool

structure Rules.Sound (rules : Rules) : Prop where
  pendingDue : rules.pendingDue = true
  owes : rules.owes = true
  receiptAsks : rules.receiptAsks = true

structure State where
  dirty : Nat → Bool
  loose : Nat → Bool
  names : Nat → Nat → Bool
  pending : Nat → Bool
  covered : Nat → Bool
  judged : Nat → Bool
  owed : Nat → Bool
  /-- A pass ended with a clean audit. -/
  passed : Bool

def start : State :=
  ⟨fun _ => false, fun _ => false, fun _ _ => false, fun _ => false, fun _ => false, fun _ => false, fun _ => false, false⟩

/-- A file is stored. It holds the row unless its writer knew the erase. -/
def State.write (s : State) (f : Nat) (masked : Bool) : State :=
  { s with dirty := fun g => if g = f then !masked else s.dirty g, loose := fun g => g == f || s.loose g }

/-- Root `r` is registered as pending. It names every loose file and the files it carries over from earlier roots. -/
def State.register (s : State) (r : Nat) (carried : Nat → Bool) : State :=
  { s with
    names := fun q f => if q = r then (s.loose f || carried f) else s.names q f
    loose := fun _ => false
    pending := fun q => q == r || s.pending q }

/-- A pass rewrites the files of every protected root and audits them. -/
def State.pass (s : State) : State :=
  { s with
    dirty := fun f => s.dirty f && s.loose f
    judged := fun r => s.judged r || (s.pending r || s.owed r)
    passed := true }

def State.owe (s : State) (r : Nat) : State := { s with owed := fun q => q == r || s.owed q }

def State.publish (s : State) (r : Nat) : State :=
  { s with pending := fun q => s.pending q && !(q == r), covered := fun q => q == r || s.covered q }

/-- Every dirty file of `r` came over from an earlier published root: its own files were written under the erase. -/
def Masked (s : State) (r : Nat) : Prop :=
  ∀ f, s.names r f = true → s.dirty f = true → ∃ q, q < r ∧ s.covered q = true ∧ s.names q f = true

/-- Why a writer may publish `r`: a job judged it, it is recorded as owed, or its own files are masked. The last two are
what the broken rules let through: a job that skipped the pending root, and a job that was only armed. -/
def Paid (rules : Rules) (s : State) (r : Nat) : Prop :=
  s.judged r = true ∨ s.owed r = true ∨ Masked s r ∨ (rules.pendingDue = false ∧ s.passed = true) ∨ rules.owes = false

inductive Step (rules : Rules) : State → State → Prop where
  | write {s : State} (f : Nat) (masked : Bool) (fresh : ∀ r, s.names r f = false) : Step rules s (s.write f masked)
  | register {s : State} (r : Nat) (carried : Nat → Bool) (unnamed : ∀ f, s.names r f = false)
      (unjudged : s.judged r = false) (uncovered : s.covered r = false) : Step rules s (s.register r carried)
  | pass {s : State} : Step rules s s.pass
  | owe {s : State} (r : Nat) : Step rules s (s.owe r)
  | publish {s : State} (r : Nat) (waits : s.pending r = true) (paid : Paid rules s r) : Step rules s (s.publish r)

inductive Reach (rules : Rules) : State → Prop where
  | start : Reach rules start
  | step {s t : State} (before : Reach rules s) (next : Step rules s t) : Reach rules t

structure Told (s : State) : Prop where
  apart : ∀ r f, s.names r f = true → s.loose f = false
  clean : ∀ r f, s.judged r = true → s.names r f = true → s.dirty f = false
  settled : ∀ r, s.covered r = true → s.pending r = false
  told : s.passed = true → ∀ r f, s.names r f = true → s.dirty f = true →
    s.pending r = true ∨ ∃ o, o ≤ r ∧ s.owed o = true ∧ s.judged o = false ∧ s.names o f = true

theorem both {b : Bool} (yes : b = true) (no : b = false) : False := by
  rw [yes] at no
  exact Bool.noConfusion no

theorem ne_of_fresh {s : State} {f g r : Nat} (fresh : ∀ r, s.names r f = false) (named : s.names r g = true) : g ≠ f := by
  intro same
  rw [same] at named
  exact both named (fresh r)

theorem start_told : Told start where
  apart := fun _ _ named => (both named rfl).elim
  clean := fun _ _ _ named => (both named rfl).elim
  settled := fun _ covered => (both covered rfl).elim
  told := fun passed => (both passed rfl).elim

theorem write_keeps {s : State} (kept : Told s) (f : Nat) (masked : Bool) (fresh : ∀ r, s.names r f = false) :
    Told (s.write f masked) where
  apart := by
    intro r g named
    have old : s.names r g = true := named
    have other := ne_of_fresh fresh old
    show (g == f || s.loose g) = false
    simp [other, kept.apart r g old]
  clean := by
    intro r g judged named
    have old : s.names r g = true := named
    show (if g = f then !masked else s.dirty g) = false
    rw [ite_eq_right (ne_of_fresh fresh old)]
    exact kept.clean r g judged old
  settled := kept.settled
  told := by
    intro passed r g named dirty
    have old : s.names r g = true := named
    have was : (if g = f then !masked else s.dirty g) = true := dirty
    rw [ite_eq_right (ne_of_fresh fresh old)] at was
    exact kept.told passed r g old was

theorem register_keeps {s : State} (kept : Told s) (r : Nat) (carried : Nat → Bool) (unnamed : ∀ f, s.names r f = false)
    (unjudged : s.judged r = false) (uncovered : s.covered r = false) : Told (s.register r carried) where
  apart := fun _ _ _ => rfl
  clean := by
    intro q f judged named
    have was : s.judged q = true := judged
    have other : q ≠ r := by
      intro same
      rw [same] at was
      exact both was unjudged
    have old : (if q = r then (s.loose f || carried f) else s.names q f) = true := named
    rw [ite_eq_right other] at old
    exact kept.clean q f was old
  settled := by
    intro q covered
    have was : s.covered q = true := covered
    have other : q ≠ r := by
      intro same
      rw [same] at was
      exact both was uncovered
    show (q == r || s.pending q) = false
    simp [other, kept.settled q was]
  told := by
    intro passed q f named dirty
    by_cases same : q = r
    · refine Or.inl ?_
      show (q == r || s.pending q) = true
      simp [same]
    · have old : (if q = r then (s.loose f || carried f) else s.names q f) = true := named
      rw [ite_eq_right same] at old
      rcases kept.told passed q f old dirty with waits | ⟨o, below, owed, unread, holds⟩
      · refine Or.inl ?_
        show (q == r || s.pending q) = true
        simp [waits]
      · refine Or.inr ⟨o, below, owed, unread, ?_⟩
        have other : o ≠ r := by
          intro equal
          rw [equal] at holds
          exact both holds (unnamed f)
        show (if o = r then (s.loose f || carried f) else s.names o f) = true
        rw [ite_eq_right other]
        exact holds

theorem pass_keeps {s : State} (kept : Told s) : Told s.pass where
  apart := kept.apart
  clean := by
    intro r f _ named
    show (s.dirty f && s.loose f) = false
    rw [kept.apart r f named, Bool.and_false]
  settled := kept.settled
  told := by
    intro _ r f named dirty
    have still : (s.dirty f && s.loose f) = true := dirty
    rw [kept.apart r f named, Bool.and_false] at still
    exact Bool.noConfusion still

theorem owe_keeps {s : State} (kept : Told s) (r : Nat) : Told (s.owe r) where
  apart := kept.apart
  clean := kept.clean
  settled := kept.settled
  told := by
    intro passed q f named dirty
    rcases kept.told passed q f named dirty with waits | ⟨o, below, owed, unread, holds⟩
    · exact Or.inl waits
    · refine Or.inr ⟨o, below, ?_, unread, holds⟩
      show (o == r || s.owed o) = true
      rw [owed, Bool.or_true]

theorem publish_keeps {rules : Rules} (sound : rules.Sound) {s : State} (kept : Told s) (r : Nat) (paid : Paid rules s r) :
    Told (s.publish r) where
  apart := kept.apart
  clean := kept.clean
  settled := by
    intro q covered
    show (s.pending q && !(q == r)) = false
    by_cases same : q = r
    · simp [same]
    · have now : (q == r || s.covered q) = true := covered
      have was : s.covered q = true := by simpa [same] using now
      rw [kept.settled q was, Bool.false_and]
  told := by
    intro passed q f named dirty
    have holds : s.names q f = true := named
    have row : s.dirty f = true := dirty
    by_cases same : q = r
    · refine Or.inr ?_
      rw [← same] at paid
      rcases paid with judged | owed | masked | ⟨off, _⟩ | off
      · exact (both row (kept.clean q f judged holds)).elim
      · cases read : s.judged q with
        | true => exact (both row (kept.clean q f read holds)).elim
        | false => exact ⟨q, Nat.le_refl q, owed, read, holds⟩
      · obtain ⟨p, before, covered, older⟩ := masked f holds row
        rcases kept.told passed p f older row with waits | ⟨o, below, owed, unread, first⟩
        · exact (both waits (kept.settled p covered)).elim
        · exact ⟨o, Nat.le_trans below (Nat.le_of_lt before), owed, unread, first⟩
      · exact (both sound.pendingDue off).elim
      · exact (both sound.owes off).elim
    · rcases kept.told passed q f holds row with waits | found
      · refine Or.inl ?_
        show (s.pending q && !(q == r)) = true
        simp [waits, same]
      · exact Or.inr found

theorem reach_told {rules : Rules} (sound : rules.Sound) {s : State} (reached : Reach rules s) : Told s := by
  induction reached with
  | start => exact start_told
  | step _ next kept =>
    cases next with
    | write f masked fresh => exact write_keeps kept f masked fresh
    | register r carried unnamed unjudged uncovered => exact register_keeps kept r carried unnamed unjudged uncovered
    | pass => exact pass_keeps kept
    | owe r => exact owe_keeps kept r
    | publish r _ paid => exact publish_keeps sound kept r paid

/-- When a receipt may be published. -/
def Receipt (rules : Rules) (s : State) : Prop :=
  s.passed = true ∧ (rules.receiptAsks = true → ∀ r, s.pending r = true ∨ s.owed r = true → s.judged r = true)

/-- **No root names a row of the erase once its receipt may be published.** -/
theorem a_receipt_is_final {rules : Rules} (sound : rules.Sound) {s : State} (reached : Reach rules s)
    (receipt : Receipt rules s) {r f : Nat} (named : s.names r f = true) : s.dirty f = false := by
  have kept := reach_told sound reached
  obtain ⟨passed, asked⟩ := receipt
  have judged := asked sound.receiptAsks
  cases row : s.dirty f with
  | false => rfl
  | true =>
    rcases kept.told passed r f named row with waits | ⟨o, _, owed, unread, _⟩
    · exact (both row (kept.clean r f (judged r (Or.inl waits)) named)).elim
    · exact (both (judged o (Or.inr owed)) unread).elim

/-- **A published root is clean if every owed root up to it was judged.** A birth on it needs no walk of its own. -/
theorem a_published_root_is_clean {rules : Rules} (sound : rules.Sound) {s : State} (reached : Reach rules s)
    (passed : s.passed = true) {r f : Nat} (covered : s.covered r = true) (named : s.names r f = true)
    (known : ∀ o, o ≤ r → s.owed o = true → s.judged o = true) : s.dirty f = false := by
  have kept := reach_told sound reached
  cases row : s.dirty f with
  | false => rfl
  | true =>
    rcases kept.told passed r f named row with waits | ⟨o, below, owed, unread, _⟩
    · exact (both waits (kept.settled r covered)).elim
    · exact (both (known o below owed) unread).elim

def none : Nat → Bool := fun _ => false

/-- What each broken rule leaves: a receipt, and a published root that names a row of the erase. -/
def Leaves (rules : Rules) (s : State) : Prop :=
  Reach rules s ∧ Receipt rules s ∧ ∃ r f, s.covered r = true ∧ s.names r f = true ∧ s.dirty f = true

theorem gone (r : Nat) (waits : ((r == 2 || false) && !(r == 2)) = true) : False := by
  cases at_ : r == 2 <;> rw [at_] at waits <;> exact absurd waits (by decide)

/-- **A cut uploads under the older mark while the erase is acknowledged and covered over the older root.** The job that the
writer runs for its pending root finds nothing due. -/
theorem a_skipped_run_leaves_a_row :
    Leaves ⟨false, true, true⟩ (((start.pass.write 0 false).register 2 none).publish 2) := by
  refine ⟨?_, ⟨rfl, ?_⟩, 2, 0, by decide, by decide, by decide⟩
  · exact .step (.step (.step (.step .start .pass) (.write 0 false (fun _ => rfl)))
      (.register 2 none (fun _ => rfl) rfl rfl)) (.publish 2 rfl (Or.inr (Or.inr (Or.inr (Or.inl ⟨rfl, rfl⟩)))))
  · intro _ r waits
    rcases waits with waits | owed
    · exact (gone r waits).elim
    · exact (both owed rfl).elim

/-- **A writer dies between its files and their root.** The pass before runs over the older root alone. The successor runs
the jobs for the root that names the files, and they skip it in the same way. -/
theorem a_successors_skipped_run_leaves_a_row :
    Leaves ⟨false, true, true⟩ (((start.write 0 false).pass.register 2 none).publish 2) := by
  refine ⟨?_, ⟨rfl, ?_⟩, 2, 0, by decide, by decide, by decide⟩
  · exact .step (.step (.step (.step .start (.write 0 false (fun _ => rfl))) .pass)
      (.register 2 none (fun _ => rfl) rfl rfl)) (.publish 2 rfl (Or.inr (Or.inr (Or.inr (Or.inl ⟨rfl, rfl⟩)))))
  · intro _ r waits
    rcases waits with waits | owed
    · exact (gone r waits).elim
    · exact (both owed rfl).elim

/-- **A job is only armed, and nothing says which root it is for.** The erase ends before the job runs. -/
theorem an_armed_job_that_is_not_told_leaves_a_row :
    Leaves ⟨true, false, true⟩ (((start.pass.write 0 false).register 2 none).publish 2) := by
  refine ⟨?_, ⟨rfl, ?_⟩, 2, 0, by decide, by decide, by decide⟩
  · exact .step (.step (.step (.step .start .pass) (.write 0 false (fun _ => rfl)))
      (.register 2 none (fun _ => rfl) rfl rfl)) (.publish 2 rfl (Or.inr (Or.inr (Or.inr (Or.inr rfl)))))
  · intro _ r waits
    rcases waits with waits | owed
    · exact (gone r waits).elim
    · exact (both owed rfl).elim

/-- **A receipt that judges a root by its history alone** goes out while the root is owed. -/
theorem a_receipt_that_does_not_ask_leaves_a_row :
    Leaves ⟨true, true, false⟩ ((((start.pass.write 0 false).register 2 none).owe 2).publish 2) := by
  refine ⟨?_, ⟨rfl, ?_⟩, 2, 0, by decide, by decide, by decide⟩
  · exact .step (.step (.step (.step (.step .start .pass) (.write 0 false (fun _ => rfl)))
      (.register 2 none (fun _ => rfl) rfl rfl)) (.owe 2)) (.publish 2 rfl (Or.inr (Or.inl rfl)))
  · intro off
    exact Bool.noConfusion off

/-- **A root above an owed one is not clean by its position.** Root 3 adds no file and was published after the pass, and it
still names the file of root 2. -/
theorem a_later_root_over_an_owed_one_holds_its_row :
    let s := ((((start.pass.write 0 false).register 2 none).owe 2).publish 2).register 3 (fun f => f == 0)
    Masked s 3 ∧ s.passed = true ∧ s.names 3 0 = true ∧ s.dirty 0 = true := by
  refine ⟨?_, rfl, by decide, by decide⟩
  intro f named _
  have carried : (f == 0) = true := named
  have zero : f = 0 := by simpa using carried
  subst zero
  exact ⟨2, by decide, by decide, by decide⟩

end RTDB.Erase.PendingRoot
