import Std

namespace RTDB.Cell.PrincipalRevocations

inductive CutRole where
  | holder
  | terminal
  | record

inductive Disposition where
  | fence
  | retire
  | carry

/-- Fencing ends a holder's authority.
A terminal revocation, including its fold, has to survive the cut. -/
def cutPermits (role : CutRole) (action : Disposition) (proved : Bool) : Prop :=
  proved = true ∧ match role with
    | .holder => action = .fence
    | .terminal => action = .carry
    | .record => action ≠ .fence

theorem terminal_survives (action : Disposition) (proved : Bool)
    (accepted : cutPermits .terminal action proved) :
    action = .carry ∧ proved = true :=
  ⟨accepted.2, accepted.1⟩

/-- The legacy inventory may be empty.
Each successor must have an identified owner in strict order. -/
def validPlan {Owner : Type} (named unscanned ordered witnessed : Bool)
    (owners : List Owner) (sorted identified : Bool) : Prop :=
  named = true ∧ unscanned = false ∧ ordered = true ∧ witnessed = true ∧
  owners ≠ [] ∧ sorted = true ∧ identified = true

def closesPlan {Item Owner : Type} (planned completed : List Item) (owners installed : List Owner)
    (disposed supplied : Bool) : Prop :=
  completed = planned ∧ installed = owners ∧ disposed = true ∧ supplied = true

def bootstrap {Item Owner : Type} (legacy : List Item) (owners : List Owner)
    (grantRoot : Owner) (emptyScans : Bool) : Prop :=
  legacy = [] ∧ owners = [grantRoot] ∧ emptyScans = true

theorem activation_installs_an_owner {Item Owner : Type} {planned completed : List Item}
    {owners installed : List Owner} {named unscanned ordered witnessed sorted identified disposed supplied : Bool}
    (plan : validPlan named unscanned ordered witnessed owners sorted identified)
    (closure : closesPlan planned completed owners installed disposed supplied) :
    installed ≠ [] ∧ supplied = true := by
  rw [closure.2.1]
  exact ⟨plan.2.2.2.2.1, closure.2.2.2⟩

theorem bootstrap_excludes_a_legacy_item {Item Owner : Type} {legacy : List Item}
    {owners : List Owner} {grantRoot : Owner} {emptyScans : Bool}
    (fresh : bootstrap legacy owners grantRoot emptyScans) (item : Item) : item ∉ legacy := by
  simp [fresh.1]

#print axioms activation_installs_an_owner
#print axioms bootstrap_excludes_a_legacy_item

def publishedRoots (version : Nat) : Prop := 0 < version

def admittedSnapshot (incarnation : Nat) (valid : Bool) (version count : Nat) : Prop :=
  0 < incarnation ∧ valid = true ∧ (version = 0 → count = 0)

def installedEpoch (held : Option Nat) (requested : Nat) : Prop :=
  held = some requested

theorem a_nonempty_snapshot_was_published {incarnation version count : Nat} {valid : Bool}
    (snapshot : admittedSnapshot incarnation valid version count) (nonempty : 0 < count) :
    publishedRoots version := by
  have empty := snapshot.2.2
  unfold publishedRoots
  omega

theorem installation_replay_keeps_the_named_stream {incarnation requested version count : Nat} {valid : Bool}
    (snapshot : admittedSnapshot incarnation valid version count)
    (replay : installedEpoch (some incarnation) requested) :
    requested = incarnation ∧ 0 < requested := by
  have same : incarnation = requested := Option.some.inj replay
  subst requested
  exact ⟨rfl, snapshot.1⟩

#print axioms a_nonempty_snapshot_was_published
#print axioms installation_replay_keeps_the_named_stream

/-- A competing publication settles a write only when it carries the requested policy. -/
def policyCurrent {Digest : Type} (configured : Option Digest) (digest : Digest) : Prop :=
  configured = some digest

def retryRevocations (attempted observed : Nat) : Prop :=
  observed ≠ attempted

theorem a_snapshot_settles_only_one_policy {Digest : Type} {configured : Option Digest} {first second : Digest}
    (a : policyCurrent configured first) (b : policyCurrent configured second) : first = second :=
  Option.some.inj (Eq.trans (Eq.symm a) b)

theorem a_retry_advances_on_a_monotone_stream {attempted observed : Nat}
    (monotone : attempted ≤ observed) (retry : retryRevocations attempted observed) :
    attempted < observed := by
  unfold retryRevocations at retry
  omega

/-- A signer slot contains a key and its activation version. -/
def reopenedSigner {Key : Type} (staged opened : Key × Nat) (requested : Nat) : Prop :=
  staged = opened ∧ opened.2 = requested

def freshSigner {Key : Type} (prior : Option Key) (opened : Key) : Prop :=
  prior ≠ some opened

theorem a_rotation_stages_a_different_key_at_the_requested_version {Key : Type}
    {staged opened : Key × Nat} {prior : Key} {requested : Nat}
    (reopened : reopenedSigner staged opened requested) (fresh : freshSigner (some prior) opened.1) :
    staged.1 ≠ prior ∧ staged.2 = requested := by
  rw [reopened.1]
  exact ⟨fun same => fresh (congrArg some same.symm), reopened.2⟩

#print axioms a_snapshot_settles_only_one_policy
#print axioms a_retry_advances_on_a_monotone_stream
#print axioms a_rotation_stages_a_different_key_at_the_requested_version

def mayAct (member revoked : Bool) : Bool := member && !revoked

def completePage (unreadable : Nat) (missingNames : Bool) (prefixes : Nat) : Bool :=
  !missingNames && decide (unreadable = 0) && decide (prefixes = 0)

def identified (identity : Nat) (sameCell : Bool) : Bool :=
  sameCell && decide (identity ≠ 0)

def distinctPage (prior supplied total : Nat) : Prop :=
  prior ≤ total ∧ total - prior = supplied

/-- The outer option records settlement, the inner option an observed row. -/
def hasWinner {Entry : Type} (settlement : Option (Option Entry)) : Prop :=
  ∃ row, settlement = some (some row)

theorem a_repeated_key_invalidates_the_page {prior supplied total : Nat}
    (repeated : total < prior + supplied) : ¬ distinctPage prior supplied total := by
  unfold distinctPage
  omega

theorem adjacent_pages_account_for_every_name {prior first middle second total : Nat}
    (left : distinctPage prior first middle) (right : distinctPage middle second total) :
    distinctPage prior (first + second) total := by
  unfold distinctPage at *
  omega

theorem an_absent_or_unsettled_row_has_no_winner (Entry : Type) :
    ¬ hasWinner (Entry := Entry) none ∧ ¬ hasWinner (Entry := Entry) (some none) := by
  simp [hasWinner]

#print axioms a_repeated_key_invalidates_the_page
#print axioms adjacent_pages_account_for_every_name
#print axioms an_absent_or_unsettled_row_has_no_winner

structure Page where
  unreadable : Nat
  missingNames : Bool
  prefixes : Nat

structure Row where
  cell : Nat
  principal : Nat
  identity : Nat

abbrev Snapshot := Nat → Option Row

/-- Two complete scans of a create-only prefix agree before the rows are accepted. -/
structure Observation (cell : Nat) (first second : List Page)
    (before after : Nat → Prop) (rows : Snapshot) : Prop where
  complete : ∀ p ∈ first ++ second, completePage p.unreadable p.missingNames p.prefixes = true
  agree : ∀ key, before key ↔ after key
  readBack : ∀ key, before key ↔ (rows key).isSome = true
  bound : ∀ key row, rows key = some row →
    identified row.identity (decide (row.cell = cell)) = true ∧ row.principal = key

variable {cell principal : Nat} {first second : List Page} {before after : Nat → Prop} {rows : Snapshot}

theorem an_admitted_member_is_absent_from_both_scans
    (observation : Observation cell first second before after rows) (member : Bool)
    (granted : mayAct member (rows principal).isSome = true) :
    member = true ∧ ¬ before principal ∧ ¬ after principal := by
  rw [← observation.agree principal, observation.readBack principal]
  cases member <;> cases h : rows principal <;> simp [mayAct, h] at granted ⊢

theorem an_incomplete_page_cannot_certify_absence
    (observation : Observation cell first second before after rows) (p : Page) (seen : p ∈ first ++ second) :
    p.missingNames = false ∧ p.unreadable = 0 ∧ p.prefixes = 0 := by
  simpa [completePage, and_assoc] using observation.complete p seen

theorem a_recorded_revocation_stays_effective
    (observation : Observation cell first second before after rows) (row : Row)
    (seen : rows principal = some row) (later : Snapshot)
    (covers : ∀ key held, rows key = some held → later key = some held) (member : Bool) :
    row.cell = cell ∧ row.identity ≠ 0 ∧ row.principal = principal ∧
      mayAct member (later principal).isSome = false := by
  have binding := observation.bound principal row seen
  have localRow : row.cell = cell ∧ row.identity ≠ 0 := by simpa [identified] using binding.1
  exact ⟨localRow.1, localRow.2, binding.2, by simp [mayAct, covers principal row seen]⟩

end RTDB.Cell.PrincipalRevocations
