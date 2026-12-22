import Std

set_option linter.unusedVariables false

/-!
A database's audience and birth statement are fixed at its birth, and a retry therefore meets the receipt namespace its
first attempt used.

Bijection reopens a Cell's databases across restarts and retries under the same delegated key. If an operation could
change the audience of an existing database, or if a destroyed id could be born again, the retry could be admitted
where no receipt of the first attempt is kept and be applied twice.

Production correspondence:
- `World.record`: the create-only `NamedRecord` with the write-once `ForkDisposition::Attached` binding.
  `cell/src/lifecycle/acts/birth.rs` writes the record, and `desk/operations.rs::claim_attach` writes the binding.
- `World.ended`: `disposal_admitted`, a tombstone followed by the disposal completion, which nothing deletes.
- `publishes`: `BirthStatement::publishes` in `history/src/lineage/statement.rs`, whose Verus contract is `may_publish`.
- `Step.serve`: every operation that writes neither: a pool move, a wake, a checkpoint, a restore, a suspension, a
  recovery of the same id and the genesis replay.
- `Step.replacement`: a regional recovery. Its keys are renamed to the new Cell, and it is refused under its source's id.
- `submit`: `Admission::admit_database`, whose `check_attachment` runs before the write reaches the writer, and
  `receipt_namespace::of`.

The registers' create-only writes, the durability of the disposal completion and the verification of the delegation
chain are inputs. The statement is opaque: nothing here says that it determines the audience.
-/

namespace RTDB.Cell.FixedAudience

/-- A delegated key, or an account, qualified by its Cell or issuer. -/
structure Member where
  realm : Nat
  key : Nat
  deriving DecidableEq, Repr

/-- `AttachmentAccess`. A prepared fork is hidden until its first publication. -/
inductive Access where
  | hidden
  | unrestricted
  | restricted (audience : List Member)
  deriving DecidableEq, Repr

def Access.admits : Access → Option Member → Bool
  | .hidden, _ => false
  | .unrestricted, _ => true
  | .restricted audience, some member => audience.contains member
  | .restricted _, none => false

/-- What a birth records. `inherited` says that a fork's caller sent no statement. -/
structure Born where
  access : Access
  statement : Nat
  inherited : Bool
  source : Option Nat
  deriving DecidableEq, Repr

structure World where
  record : Nat → Option Born
  ended : Nat → Bool

/-- `require_unused_media` with the create-only record. -/
def World.vacant (w : World) (db : Nat) : Prop := w.record db = none ∧ w.ended db = false

def World.put (w : World) (db : Nat) (born : Born) : World :=
  { w with record := fun other => if other = db then some born else w.record other }

def World.dispose (w : World) (db : Nat) : World :=
  { record := fun other => if other = db then none else w.record other
    ended := fun other => if other = db then true else w.ended other }

/-- The rule Attach checks. Verus `may_publish`. -/
def publishes (sameStatement sameAudience sent : Bool) : Bool :=
  if sameAudience then sameStatement else sent

def rename (rebase : Member → Member) : Access → Access
  | .hidden => .hidden
  | .unrestricted => .unrestricted
  | .restricted audience => .restricted (audience.map rebase)

inductive Step : World → World → Prop
  | create (w : World) (db statement : Nat) (access : Access) (fresh : w.vacant db) :
      Step w (w.put db ⟨access, statement, false, none⟩)
  | prepare (w : World) (parent child : Nat) (source : Born) (sent : Option Nat)
      (known : w.record parent = some source) (fresh : w.vacant child) :
      Step w (w.put child ⟨.hidden, sent.getD source.statement, sent.isNone, some parent⟩)
  | attach (w : World) (parent child : Nat) (source prepared : Born) (audience : List Member)
      (known : w.record parent = some source) (selected : w.record child = some prepared)
      (unpublished : prepared.access = .hidden) (made : prepared.source = some parent)
      (rule : publishes (prepared.statement == source.statement) (source.access == .restricted audience)
        (!prepared.inherited) = true) :
      Step w (w.put child { prepared with access := .restricted audience })
  /-- A one-phase fork, a restore's kept fork and a declared loss's successor. -/
  | copy (w : World) (parent child : Nat) (source : Born)
      (known : w.record parent = some source) (fresh : w.vacant child) :
      Step w (w.put child ⟨source.access, source.statement, true, some parent⟩)
  /-- `certified` is the source's birth as its own Cell certified it. -/
  | replacement (w : World) (source child : Nat) (certified : Born) (rebase : Member → Member)
      (other : child ≠ source) (fresh : w.vacant child) :
      Step w (w.put child ⟨rename rebase certified.access, certified.statement, true, some source⟩)
  | serve (w : World) : Step w w
  | dispose (w : World) (db : Nat) : Step w (w.dispose db)

inductive Steps : World → World → Prop
  | refl (w : World) : Steps w w
  | tail {first middle last : World} (before : Steps first middle) (step : Step middle last) : Steps first last

/-- The id was destroyed: it has no record, and none can be written again. -/
def World.spent (w : World) (db : Nat) : Prop := w.record db = none ∧ w.ended db = true

theorem put_other (w : World) (db other : Nat) (born : Born) (distinct : other ≠ db) :
    (w.put db born).record other = w.record other := by
  simp [World.put, distinct]

/-- A write at a vacant id leaves every recorded birth in place. -/
theorem put_fresh (w : World) (db other : Nat) (born kept : Born) (fresh : w.vacant db)
    (held : w.record other = some kept) : (w.put db born).record other = some kept := by
  have distinct : other ≠ db := by
    intro same
    rw [same, fresh.1] at held
    cases held
  rw [put_other w db other born distinct, held]

/-- One operation keeps a published birth whole, or destroys its database. -/
theorem step_keeps {w next : World} (step : Step w next) {db : Nat} {born : Born}
    (held : w.record db = some born) (published : born.access ≠ .hidden) :
    next.record db = some born ∨ next.spent db := by
  cases step with
  | create child statement access fresh => exact Or.inl (put_fresh w child db _ born fresh held)
  | prepare parent child source sent known fresh => exact Or.inl (put_fresh w child db _ born fresh held)
  | copy parent child source known fresh => exact Or.inl (put_fresh w child db _ born fresh held)
  | replacement source child certified rebase other fresh => exact Or.inl (put_fresh w child db _ born fresh held)
  | serve => exact Or.inl held
  | attach parent child source prepared audience known selected unpublished made rule =>
    left
    have distinct : db ≠ child := by
      intro same
      rw [same, selected] at held
      cases held
      exact published unpublished
    rw [put_other w child db _ distinct, held]
  | dispose gone =>
    by_cases same : db = gone
    · right
      simp [World.spent, World.dispose, same]
    · left
      simp [World.dispose, same, held]

/-- A destroyed database's id is never used again. -/
theorem step_spent {w next : World} (step : Step w next) {db : Nat} (gone : w.spent db) : next.spent db := by
  have never : ∀ child, w.vacant child → db ≠ child := by
    intro child fresh same
    have lived := fresh.2
    rw [← same, gone.2] at lived
    cases lived
  have kept : ∀ child born, db ≠ child → (w.put child born).spent db := by
    intro child born distinct
    exact ⟨by rw [put_other w child db born distinct]; exact gone.1, gone.2⟩
  cases step with
  | create child statement access fresh => exact kept child _ (never child fresh)
  | prepare parent child source sent known fresh => exact kept child _ (never child fresh)
  | copy parent child source known fresh => exact kept child _ (never child fresh)
  | replacement source child certified rebase other fresh => exact kept child _ (never child fresh)
  | serve => exact gone
  | attach parent child source prepared audience known selected unpublished made rule =>
    apply kept child
    intro same
    rw [← same, gone.1] at selected
    cases selected
  | dispose other =>
    by_cases same : db = other
    · simp [World.spent, World.dispose, same]
    · exact ⟨by simp [World.dispose, same, gone.1], by simp [World.dispose, same, gone.2]⟩

theorem spent_forever {w later : World} (steps : Steps w later) {db : Nat} (gone : w.spent db) : later.spent db := by
  induction steps with
  | refl => exact gone
  | tail _ step ih => exact step_spent step (ih gone)

/-- **Fixed audience.** Whatever happens to a database after its first publication, a later record of its id is the
birth it was published with: the same audience and the same statement. Otherwise the id is spent. -/
theorem fixed {w later : World} (steps : Steps w later) {db : Nat} {born : Born}
    (held : w.record db = some born) (published : born.access ≠ .hidden) :
    later.record db = some born ∨ later.spent db := by
  induction steps with
  | refl => exact Or.inl held
  | tail _ step ih =>
    rcases ih held with kept | gone
    · exact step_keeps step kept published
    · exact Or.inr (step_spent step gone)

/-- No later record of the id shows another audience or another statement. -/
theorem never_changes {w later : World} (steps : Steps w later) {db : Nat} {born shown : Born}
    (held : w.record db = some born) (published : born.access ≠ .hidden) (seen : later.record db = some shown) :
    shown.access = born.access ∧ shown.statement = born.statement := by
  rcases fixed steps held published with kept | gone
  · rw [kept] at seen
    cases seen
    exact ⟨rfl, rfl⟩
  · rw [gone.1] at seen
    cases seen

/-- An unchanged audience keeps the source's statement. -/
theorem unchanged_audience {sameStatement sent : Bool} (rule : publishes sameStatement true sent = true) :
    sameStatement = true := by
  simpa [publishes] using rule

/-- Another audience takes a statement that its caller sent. -/
theorem changed_audience {sameStatement sent : Bool} (rule : publishes sameStatement false sent = true) :
    sent = true := by
  simpa [publishes] using rule

/-! ## Admission -/

/-- What a verified credential says about its bearer. `owner` and `member` both come from the verified chain: its first
delegated key and its Cell, or its proved account. -/
structure Principal where
  owner : Member
  member : Option Member
  deriving DecidableEq, Repr

/-- The bytes of a request, none of which the chain signed as its identity. -/
structure Request where
  claimed : Nat
  key : Nat
  deriving DecidableEq, Repr

/-- The namespace a write is ordered under, or `none` for a write refused before it is ordered. -/
def submit {Namespace : Type} (digest : Member → Namespace) (access : Access) (principal : Principal)
    (request : Request) : Option Namespace :=
  if access.admits principal.member then some (digest principal.owner) else none

/-- A write whose first delegated key is outside the audience is refused before it is ordered. -/
theorem outside_refused {Namespace : Type} (digest : Member → Namespace) (audience : List Member)
    (principal : Principal) (request : Request) (member : Member) (names : principal.member = some member)
    (outside : audience.contains member = false) :
    submit digest (.restricted audience) principal request = none := by
  unfold submit
  rw [names]
  show (if audience.contains member = true then _ else none) = none
  rw [outside]
  rfl

/-- The receipt namespace takes nothing from the request. -/
theorem namespace_ignores_request {Namespace : Type} (digest : Member → Namespace) (access : Access)
    (principal : Principal) (first second : Request) :
    submit digest access principal first = submit digest access principal second := rfl

/-- **A retry meets its first attempt.** The same principal is admitted at the same id under the same namespace after
any sequence of operations, as long as the database still exists. -/
theorem retry_namespace {Namespace : Type} (digest : Member → Namespace) {w later : World} (steps : Steps w later)
    {db : Nat} {born shown : Born} (held : w.record db = some born) (published : born.access ≠ .hidden)
    (seen : later.record db = some shown) (principal : Principal) (first retry : Request) :
    submit digest shown.access principal retry = submit digest born.access principal first := by
  rw [(never_changes steps held published seen).1]
  exact namespace_ignores_request digest born.access principal retry first

namespace Controls

/-- Without the rule at Attach, a fork that sent no statement would publish another audience under its parent's. -/
example : publishes true false false = false := by decide

/-- A fork that sent its own statement may not publish its parent's audience under it. -/
example : publishes false true true = false := by decide

/-- Two audiences may carry one statement: the statement does not determine the audience. -/
example : publishes true false true = true := by decide

private def alice : Member := ⟨1, 1⟩
private def bob : Member := ⟨1, 2⟩

/-- If an operation could add a key to an existing audience, a write refused before would be ordered after. -/
example : submit id (.restricted [alice]) ⟨bob, some bob⟩ ⟨0, 0⟩ = none
    ∧ submit id (.restricted [alice, bob]) ⟨bob, some bob⟩ ⟨0, 0⟩ = some bob := by decide

end Controls

end RTDB.Cell.FixedAudience
