import Std

set_option linter.unusedVariables false

/-!
A database's audience and birth statement are fixed at its birth, and a published database admits exactly the audience
whose digest its birth signed. A retry therefore meets the receipt namespace its first attempt used.

A client may reopen a Cell's databases across restarts and retry under the same delegated key. If an operation could
change the audience of an existing database, or if a destroyed id could be born again, the retry could be admitted
where no receipt of the first attempt is kept and be applied twice.

Production correspondence:
- `World.record`: the create-only `NamedRecord` with the write-once `ForkDisposition::Attached` binding.
  `cell/src/lifecycle/acts/birth.rs` writes the record, and `desk/operations.rs::claim_attach` writes the binding.
  `ControlRecords::put_fork_disposition` refuses to replace it (`fork_step::may_follow`, Verus area `fork_step`).
- `World.ended`: `disposal_admitted`, a tombstone followed by the disposal completion, which nothing deletes.
- `states`: `AdmittedTerms::fork` in `domain/src/birth_terms/statement.rs`, whose Verus contract is `may_state`. The desk
  judges it before it writes the fork's birth.
- `digest`: `Audience::digest` in `domain/src/birth_terms/audience.rs`, over the audience and its explicit ceilings. Its bytes
  are those of `RTDB.Cell.AudienceBytes`. A birth in its own Cell signs `NamedRecord::terms`, the digest of the access in
  the record that is written, under the salt of that record, and no caller gives it other terms. The model leaves the salt
  out: under one salt two signed digests are equal exactly if the digests are (`AudienceBytes.salted_binds`). A prepared fork's caller states the digest.
- `bound` in `Step.attach`: `AdmittedDigest::admits`, which `claim_attach` asks before it writes the binding.
- `Step.serve`: every operation that writes neither: a pool move, a wake, a checkpoint, a restore, a suspension, a
  recovery of the same id and the genesis replay.
- `Step.replacement`: a regional recovery. Its keys are renamed to the new Cell, and it is refused under its source's id.
- `Selector.moved`: `TenantSelector::rebased` in `domain/src/tenant.rs`, whose decision is `tenant/renaming.rs::rename`
  (Verus area `audience_renaming`).
- `submit`: `Admission::admit_database`, whose `check_attachment` runs before the write reaches the writer, and
  `ReceiptNamespace::of`.

The registers' create-only writes, the durability of the disposal completion and the verification of the delegation
chain are inputs. So is collision resistance, as the hypothesis `free` of `expected_audience`. The statement is opaque:
nothing here says that it determines the audience.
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
  | restricted (audience : List Member) (ceilings : List (Member × Nat))
  deriving DecidableEq, Repr

/-- Equality observations between the signed Copy publication and the one being attached. -/
def samePublication (child name receipt audience ceilings : Bool) : Prop :=
  child = true ∧ name = true ∧ receipt = true ∧ audience = true ∧ ceilings = true

theorem consent_keeps_restricted_access (child name receipt : Bool)
    (signed requested : List Member) (signedRights requestedRights : List (Member × Nat))
    (h : samePublication child name receipt (decide (signed = requested)) (decide (signedRights = requestedRights))) :
    Access.restricted signed signedRights = Access.restricted requested requestedRights := by
  obtain ⟨_, _, _, sameAudience, sameRights⟩ := h
  rw [of_decide_eq_true sameAudience, of_decide_eq_true sameRights]

/-- A capability identity must also match the assigned key.
Local and OIDC actors have no separate key comparison. -/
def copyOwner (principal : Bool) (key : Option Bool) : Prop :=
  principal = true ∧ (key = none ∨ key = some true)

def liveObservation (within lost : Bool) : Prop := within = true ∧ lost = false

def copyAllowed (live revoked : Bool) : Prop := live = true ∧ revoked = false

theorem copy_requires_current_evidence (within lost revoked : Bool) (live : Bool)
    (observed : live = true ↔ liveObservation within lost) (claim : copyAllowed live revoked) :
    within = true ∧ lost = false ∧ revoked = false := by
  obtain ⟨timely, current⟩ := observed.mp claim.1
  exact ⟨timely, current, claim.2⟩

def Access.admits : Access → Option Member → Bool
  | .hidden, _ => false
  | .unrestricted, _ => true
  | .restricted audience _, some member => audience.contains member
  | .restricted _ _, none => false

/-- An unpublished fork has no vote of its own.
A published refusal is a vote and cannot delegate to the parent. -/
def Access.forkVote (access : Access) (member : Option Member) : Option Bool :=
  match access with
  | .hidden => none
  | _ => some (access.admits member)

inductive Listener where
  | child
  | parent
  | nobody
  deriving DecidableEq, Repr

def forkListener (vote : Option Bool) (reserved : Bool) : Listener :=
  match vote with
  | some true => .child
  | some false => .nobody
  | none => if reserved then .parent else .nobody

theorem only_hidden_reservations_ask_parent (access : Access) (member : Option Member) (reserved : Bool) :
    forkListener (access.forkVote member) reserved = .parent ↔ access = .hidden ∧ reserved = true := by
  have delegates (vote : Option Bool) :
      forkListener vote reserved = .parent ↔ vote = none ∧ reserved = true := by
    rcases vote with _ | (_ | _) <;> cases reserved <;> simp [forkListener]
  rw [delegates]
  cases access <;> simp [Access.forkVote]

def reservationPool {P : Type} (source key : Bool) (pool : Option P) : Option P :=
  if source && key then pool else none

theorem reservation_names_exact_pool {P : Type} (source key : Bool) (pool : Option P) (answer : P) :
    reservationPool source key pool = some answer ↔ source = true ∧ key = true ∧ pool = some answer := by
  cases source <;> cases key <;> simp [reservationPool]

/-- What a birth records, and the audience digest it signs. -/
structure Born where
  access : Access
  statement : Nat
  signed : Nat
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

/-- The statement a fork may be born with. Verus `may_state`. -/
def states (sameAudience sent sameStatement : Bool) : Bool :=
  if sameAudience then !sent || sameStatement else sent

/-- A member with no renaming is dropped with its ceilings, and an audience left empty admits no one. -/
def rename (rebase : Member → Option Member) : Access → Access
  | .hidden => .hidden
  | .unrestricted => .unrestricted
  | .restricted audience ceilings =>
    if (audience.filterMap rebase).isEmpty then .hidden
    else .restricted (audience.filterMap rebase)
      (ceilings.filterMap fun ceiling => (rebase ceiling.1).map fun member => (member, ceiling.2))

/-- One operation, for the function `digest` that every birth signs with. -/
inductive Step (digest : Access → Nat) : World → World → Prop
  | create (w : World) (db statement : Nat) (access : Access) (fresh : w.vacant db) :
      Step digest w (w.put db ⟨access, statement, digest access⟩)
  | prepare (w : World) (parent child : Nat) (source : Born) (sent stated : Option Nat)
      (known : w.record parent = some source) (fresh : w.vacant child)
      (rule : states (stated.getD (digest source.access) == digest source.access) sent.isSome
        (sent == some source.statement) = true) :
      Step digest w (w.put child ⟨.hidden, sent.getD source.statement, stated.getD (digest source.access)⟩)
  | attach (w : World) (child : Nat) (prepared : Born) (audience : List Member) (ceilings : List (Member × Nat))
      (selected : w.record child = some prepared) (unpublished : prepared.access = .hidden)
      (bound : digest (.restricted audience ceilings) = prepared.signed) :
      Step digest w (w.put child { prepared with access := .restricted audience ceilings })
  /-- A one-phase fork, a restore's kept fork and a declared loss's successor. -/
  | copy (w : World) (parent child : Nat) (source : Born)
      (known : w.record parent = some source) (fresh : w.vacant child) :
      Step digest w (w.put child ⟨source.access, source.statement, digest source.access⟩)
  /-- `certified` is the source's birth as its own Cell certified it. -/
  | replacement (w : World) (source child : Nat) (certified : Born) (rebase : Member → Option Member)
      (other : child ≠ source) (fresh : w.vacant child) :
      Step digest w (w.put child
        ⟨rename rebase certified.access, certified.statement, digest (rename rebase certified.access)⟩)
  | serve (w : World) : Step digest w w
  | dispose (w : World) (db : Nat) : Step digest w (w.dispose db)

inductive Steps (digest : Access → Nat) : World → World → Prop
  | refl (w : World) : Steps digest w w
  | tail {first middle last : World} (before : Steps digest first middle) (step : Step digest middle last) :
      Steps digest first last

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
theorem step_keeps {digest : Access → Nat} {w next : World} (step : Step digest w next) {db : Nat} {born : Born}
    (held : w.record db = some born) (published : born.access ≠ .hidden) :
    next.record db = some born ∨ next.spent db := by
  cases step with
  | create child statement access fresh => exact Or.inl (put_fresh w child db _ born fresh held)
  | prepare parent child source sent stated known fresh rule => exact Or.inl (put_fresh w child db _ born fresh held)
  | copy parent child source known fresh => exact Or.inl (put_fresh w child db _ born fresh held)
  | replacement source child certified rebase other fresh => exact Or.inl (put_fresh w child db _ born fresh held)
  | serve => exact Or.inl held
  | attach child prepared audience ceilings selected unpublished bound =>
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
theorem step_spent {digest : Access → Nat} {w next : World} (step : Step digest w next) {db : Nat}
    (gone : w.spent db) : next.spent db := by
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
  | prepare parent child source sent stated known fresh rule => exact kept child _ (never child fresh)
  | copy parent child source known fresh => exact kept child _ (never child fresh)
  | replacement source child certified rebase other fresh => exact kept child _ (never child fresh)
  | serve => exact gone
  | attach child prepared audience ceilings selected unpublished bound =>
    apply kept child
    intro same
    rw [← same, gone.1] at selected
    cases selected
  | dispose other =>
    by_cases same : db = other
    · simp [World.spent, World.dispose, same]
    · exact ⟨by simp [World.dispose, same, gone.1], by simp [World.dispose, same, gone.2]⟩

theorem spent_forever {digest : Access → Nat} {w later : World} (steps : Steps digest w later) {db : Nat}
    (gone : w.spent db) : later.spent db := by
  induction steps with
  | refl => exact gone
  | tail _ step ih => exact step_spent step ih

/-- **Fixed audience.** Whatever happens to a database after its first publication, a later record of its id is the
birth it was published with: the same audience and the same statement. Otherwise the id is spent. -/
theorem fixed {digest : Access → Nat} {w later : World} (steps : Steps digest w later) {db : Nat} {born : Born}
    (held : w.record db = some born) (published : born.access ≠ .hidden) :
    later.record db = some born ∨ later.spent db := by
  induction steps with
  | refl => exact Or.inl held
  | tail _ step ih =>
    rcases ih with kept | gone
    · exact step_keeps step kept published
    · exact Or.inr (step_spent step gone)

/-- No later record of the id shows another audience or another statement. -/
theorem never_changes {digest : Access → Nat} {w later : World} (steps : Steps digest w later) {db : Nat} {born shown : Born}
    (held : w.record db = some born) (published : born.access ≠ .hidden) (seen : later.record db = some shown) :
    shown.access = born.access ∧ shown.statement = born.statement := by
  rcases fixed steps held published with kept | gone
  · rw [kept] at seen
    cases seen
    exact ⟨rfl, rfl⟩
  · rw [gone.1] at seen
    cases seen

/-! ## The signed digest -/

/-- Every published database admits the audience whose digest its birth signed. -/
def World.sound (digest : Access → Nat) (w : World) : Prop :=
  ∀ db born, w.record db = some born → born.access ≠ .hidden → born.signed = digest born.access

theorem put_sound {digest : Access → Nat} {w : World} (sound : w.sound digest) (db : Nat) (born : Born)
    (own : born.access ≠ .hidden → born.signed = digest born.access) : (w.put db born).sound digest := by
  intro other shown seen published
  by_cases same : other = db
  · simp [World.put, same] at seen
    subst seen
    exact own published
  · rw [put_other w db other born same] at seen
    exact sound other shown seen published

theorem step_sound {digest : Access → Nat} {w next : World} (step : Step digest w next) (sound : w.sound digest) :
    next.sound digest := by
  cases step with
  | create child statement access fresh => exact put_sound sound child _ fun _ => rfl
  | prepare parent child source sent stated known fresh rule =>
    exact put_sound sound child _ fun published => absurd rfl published
  | attach child prepared audience ceilings selected unpublished bound =>
    exact put_sound sound child _ fun _ => bound.symm
  | copy parent child source known fresh => exact put_sound sound child _ fun _ => rfl
  | replacement source child certified rebase other fresh => exact put_sound sound child _ fun _ => rfl
  | serve => exact sound
  | dispose gone =>
    intro db born seen published
    by_cases same : db = gone
    · simp [World.dispose, same] at seen
    · simp [World.dispose, same] at seen
      exact sound db born seen published

/-- A Cell before its first birth. -/
def World.empty : World := ⟨fun _ => none, fun _ => false⟩

theorem steps_sound {digest : Access → Nat} {w : World} (steps : Steps digest .empty w) : w.sound digest := by
  generalize origin : World.empty = first at steps
  induction steps with
  | refl =>
    subst origin
    intro db born held
    cases held
  | tail _ step ih => exact step_sound step ih

/-- **The birth signs the audience.** Whatever was done in a Cell, the audience stored for a published database has the
digest that the database's birth signed. -/
theorem signed_audience {digest : Access → Nat} {w : World} (steps : Steps digest .empty w) {db : Nat} {born : Born}
    (held : w.record db = some born) (published : born.access ≠ .hidden) : born.signed = digest born.access :=
  steps_sound steps db born held published

/-- An opener that finds the digest of the audience it expects in the birth knows the stored audience. It does not trust
the node, only the signature on the birth and that the two audiences do not collide. -/
theorem expected_audience {digest : Access → Nat} {w : World} (steps : Steps digest .empty w) {db : Nat} {born : Born}
    (held : w.record db = some born) (published : born.access ≠ .hidden) (expected : Access)
    (checked : digest expected = born.signed) (free : digest expected = digest born.access → expected = born.access) :
    expected = born.access :=
  free (checked.trans (signed_audience steps held published))

/-- A fork for its parent's audience is born with its parent's statement, and one for another audience with a statement
that its caller sent. -/
theorem prepared_statement {sent : Option Nat} {source : Nat} {sameAudience : Bool}
    (rule : states sameAudience sent.isSome (sent == some source) = true) :
    (sameAudience = true → sent.getD source = source) ∧ (sameAudience = false → sent.isSome = true) := by
  cases sameAudience <;> cases sent <;> simp_all [states]

/-! ## A regional replacement's renaming -/

/-- `TenantSelector`. A selector of a Cell admits only there. -/
inductive Selector where
  | key (cell digest : Nat)
  | account (cell name : Nat)
  | subject (issuer name : Nat)
  deriving DecidableEq, Repr

/-- Who asks, before a Cell names them. -/
inductive Person where
  | key (digest : Nat)
  | account (name : Nat)
  | subject (issuer name : Nat)
  deriving DecidableEq, Repr

/-- `TenantSelector::from_member`: the one selector that admits the person at a Cell. -/
def Person.named (cell : Nat) : Person → Selector
  | .key digest => .key cell digest
  | .account name => .account cell name
  | .subject issuer name => .subject issuer name

def Person.isAccount : Person → Bool
  | .account _ => true
  | _ => false

def Selector.moved (lost next : Nat) : Selector → Option Selector
  | .key cell digest =>
    if cell = lost then some (.key next digest) else if cell = next then none else some (.key cell digest)
  | .account cell name =>
    if cell = lost then some (.account cell name) else if cell = next then none else some (.account cell name)
  | .subject issuer name => some (.subject issuer name)

theorem moved_iff {lost next : Nat} (other : lost ≠ next) (selector : Selector) (person : Person) :
    selector.moved lost next = some (person.named next) ↔ selector = person.named lost ∧ person.isAccount = false := by
  cases selector <;> cases person <;> simp only [Selector.moved, Person.named, Person.isAccount] <;>
    (repeat' split) <;> simp_all

/-- **A replacement keeps the audience.** It admits a person exactly when the lost Cell did, except a local account of
the lost Cell, which it never admits. -/
theorem replacement_admits {lost next : Nat} (other : lost ≠ next) (audience : List Selector) (person : Person) :
    person.named next ∈ audience.filterMap (Selector.moved lost next) ↔
      person.named lost ∈ audience ∧ person.isAccount = false := by
  rw [List.mem_filterMap]
  constructor
  · intro ⟨selector, held, renamed⟩
    have ⟨same, moves⟩ := (moved_iff other selector person).1 renamed
    exact ⟨same ▸ held, moves⟩
  · intro ⟨held, moves⟩
    exact ⟨person.named lost, held, (moved_iff other _ person).2 ⟨rfl, moves⟩⟩

/-- A person has at the replacement exactly the explicit rights that the lost Cell's birth extended to them. -/
theorem replacement_rights {lost next : Nat} (other : lost ≠ next) (ceilings : List (Selector × Nat)) (person : Person)
    (rights : Nat) :
    (person.named next, rights) ∈ ceilings.filterMap
        (fun ceiling => (ceiling.1.moved lost next).map fun selector => (selector, ceiling.2)) ↔
      (person.named lost, rights) ∈ ceilings ∧ person.isAccount = false := by
  rw [List.mem_filterMap]
  constructor
  · intro ⟨⟨selector, given⟩, held, renamed⟩
    rw [Option.map_eq_some_iff] at renamed
    obtain ⟨moved, moves, pair⟩ := renamed
    injection pair with same right
    subst same right
    have ⟨source, stays⟩ := (moved_iff other selector person).1 moves
    subst source
    exact ⟨held, stays⟩
  · intro ⟨held, stays⟩
    refine ⟨(person.named lost, rights), held, ?_⟩
    show ((person.named lost).moved lost next).map _ = _
    rw [(moved_iff other _ person).2 ⟨rfl, stays⟩]
    rfl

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
    (ceilings : List (Member × Nat))
    (principal : Principal) (request : Request) (member : Member) (names : principal.member = some member)
    (outside : audience.contains member = false) :
    submit digest (.restricted audience ceilings) principal request = none := by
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
theorem retry_namespace {Namespace : Type} (digest : Member → Namespace) {audienceDigest : Access → Nat}
    {w later : World} (steps : Steps audienceDigest w later)
    {db : Nat} {born shown : Born} (held : w.record db = some born) (published : born.access ≠ .hidden)
    (seen : later.record db = some shown) (principal : Principal) (first retry : Request) :
    submit digest shown.access principal retry = submit digest born.access principal first := by
  rw [(never_changes steps held published seen).1]
  exact namespace_ignores_request digest born.access principal retry first

namespace Controls

/-- Without the rule at the preparation, a fork that sent no statement would be born for another audience under its
parent's. -/
example : states false false false = false := by decide

/-- A fork for its parent's audience may not be born under a statement of its own. -/
example : states true true false = false := by decide

/-- Two audiences may carry one statement: the statement does not determine the audience. -/
example : states false true true = true := by decide

/-- If a selector that named the replacement Cell were kept, the replacement would admit a key that the lost Cell
refused. -/
example : (Person.key 8).named 1 ∉ [Selector.key 1 7, .key 2 8]
    ∧ (Person.key 8).named 2 ∈ [Selector.key 1 7, .key 2 8]
    ∧ (Person.key 8).named 2 ∉ [Selector.key 1 7, .key 2 8].filterMap (Selector.moved 1 2) := by decide

private def alice : Member := ⟨1, 1⟩
private def bob : Member := ⟨1, 2⟩

/-- If an operation could add a key to an existing audience, a write refused before would be ordered after. -/
example : submit id (.restricted [alice] []) ⟨bob, some bob⟩ ⟨0, 0⟩ = none
    ∧ submit id (.restricted [alice, bob] []) ⟨bob, some bob⟩ ⟨0, 0⟩ = some bob := by decide

/-- A digest of the members alone, which forgets their ceilings. -/
private def withoutCeilings : Access → Nat
  | .hidden => 0
  | .unrestricted => 1
  | .restricted audience _ => 2 + audience.length

/-- Under it, an opener would accept a database whose stored ceilings are not those it expects. -/
example : withoutCeilings (.restricted [alice] [(alice, 1)]) = withoutCeilings (.restricted [alice] [])
    ∧ Access.restricted [alice] [(alice, 1)] ≠ .restricted [alice] [] := by decide

/-- If Attach did not compare digests, a published fork could admit an audience that its birth did not sign. -/
example : ¬ (World.empty.put 1 ⟨.restricted [bob] [], 0, 0⟩).sound (fun _ => 7) := by
  intro sound
  have signed := sound 1 ⟨.restricted [bob] [], 0, 0⟩ (by simp [World.put]) (by simp)
  simp at signed

end Controls

end RTDB.Cell.FixedAudience
