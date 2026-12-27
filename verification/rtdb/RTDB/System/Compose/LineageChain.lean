import RTDB.System.Compose.EraseMark

set_option autoImplicit false

/-!
See spec/erasure.allium.

Whose erase ledgers a database reads, as `rust/crates/unit-store/src/lineage/chain.rs` decides it. An erase reaches a
descendant only through the ledger of the database that issued it. A ledger that the descendant does not read hides
nothing and reports nothing, so a chain that is short looks like one that is whole.

* `chain_reads_all`: a chain that has the ancestors, and both ends of a link or neither, has every database that losses
  join to one of them.
* `links_are_all`: a walk that follows each successor's own register, and refuses an absent or contradicting one, finds
  every loss of the databases it visits.
* `told_reaches_descendant`: so an erase that such a database reported is read by the descendant.
* `own_register`: the database's own register is asked for exactly where another database of the domain bore it.
* `register_above`: so is the register of an ancestor and of a lost database, by its birth record. Without that record it is
  asked too.
* `quiet_successor`, `replacement_serves`: why the ancestors alone, or the succession alone, do not decide that.
* `cut_chain`, `lost_register`, `rewritten_register`, `founder_has_none`: one separating history for each guard.

The premises are named where they are used. `holds` speaks of the ancestors that a fold records, and that these are the
databases of its births (`DbHead::with_ancestors`) is a premise. `written` says that a register is written before the
listing and before the successor exists, and that neither goes while the successor lives (`record_parent`,
`finish_child_edit`). `Says` is what a fold and a birth record say of each way to be born (`fork_child`,
`succeeding_loss`, `imported_birth`, `record_birth`), and `Records` is what the birth record alone says. `record_birth` writes
it before any link of a birth, and a disposal forgets it only after it spent the id in the register. One case stays
outside `Records`: a successor in an imported family whose predecessor never published a root, reached over a loss only.
Its birth record is that of a replacement, and nothing at hand lists an ancestor of it.
-/

namespace RTDB.System.Compose.LineageChain

/-- Lean form of `missing`. -/
def isMissing (needed present : Bool) : Bool := needed && !present

/-- Lean form of `born_here`. -/
def bornHere (ancestors succeeds abroad : Bool) : Bool := ancestors || (succeeds && !abroad)

/-- Lean form of `born_above`. -/
def bornAbove (ancestors founded abroad : Bool) : Bool := bornHere ancestors (!founded) abroad

/-- Lean form of `joins`. -/
def joinsBy (spent recorded : Bool) : Bool := recorded && !spent

/-- Lean form of `broken`. -/
def isBroken (listed spent recorded : Bool) : Bool := listed && !spent && !recorded

/-- Lean form of `knows`: `chain` is the chain without the database itself. -/
def Knows (database : Nat) (chain : Nat → Prop) (id : Nat) : Prop := id = database ∨ chain id

/-- The databases that losses join to one that `from_` has, in either direction and over any number of losses. -/
inductive Joined (lost : Nat → Nat → Prop) (from_ : Nat → Prop) : Nat → Prop where
  | start {a : Nat} : from_ a → Joined lost from_ a
  | successor {a b : Nat} : Joined lost from_ a → lost a b → Joined lost from_ b
  | predecessor {a b : Nat} : Joined lost from_ b → lost a b → Joined lost from_ a

/-- **The chain is whole.** `holds` and `closed` are the two halves of the contract of `closure`. -/
theorem chain_reads_all {database : Nat} {chain ancestor : Nat → Prop} {lost : Nat → Nat → Prop}
    (holds : ∀ a, ancestor a → Knows database chain a)
    (closed : ∀ a b, lost a b → (Knows database chain a ↔ Knows database chain b))
    {id : Nat} (joined : Joined lost (fun a => a = database ∨ ancestor a) id) : Knows database chain id := by
  induction joined with
  | start first =>
    rcases first with same | above
    · exact Or.inl same
    · exact holds _ above
  | successor _ link ih => exact (closed _ _ link).mp ih
  | predecessor _ link ih => exact (closed _ _ link).mpr ih

/-! ## The links -/

/-- What the store holds. `registered` says that a register is there and records the birth of its database where it has one
(`own_register`, `register_above`), `birth a b` that the register of `b` records the
loss of `a`, `spent` that the id is spent, and `listed a b` that `a` lists `b`. -/
structure Store where
  registered : Nat → Bool
  birth : Nat → Nat → Bool
  spent : Nat → Bool
  listed : Nat → Nat → Bool

/-- The visit of one database refused nothing. -/
structure Store.Visited (s : Store) (needed : Nat → Bool) (id : Nat) : Prop where
  here : isMissing (needed id) (s.registered id) = false
  told : ∀ b, s.listed id b = true → isBroken true (s.spent b) (s.birth id b) = false

/-- The links that the visit of `id` finds: up by its own register, down by its listing. -/
def Store.Finds (s : Store) (id a b : Nat) : Prop :=
  (b = id ∧ joinsBy (s.spent b) (s.birth a b) = true) ∨
    (a = id ∧ s.listed a b = true ∧ joinsBy (s.spent b) (s.birth a b) = true)

/-- **No loss is passed over.** `real` are the losses whose successor lives. `written` is what the order of the writes
gives: the lost database lists each such successor, whose register records the birth unless the register was lost since.
A visit of either end that refused nothing found the link. `known` asks one thing of a visit of the successor: something
proves that its register was written. -/
theorem links_are_all {s : Store} {needed : Nat → Bool} {real : Nat → Nat → Prop} {a b id : Nat} (link : real a b)
    (living : ∀ a b, real a b → s.spent b = false)
    (written : ∀ a b, real a b → s.listed a b = true ∧ (s.birth a b = true ∨ s.registered b = false))
    (visit : s.Visited needed id) (known : id = b → needed b = true) (end_ : id = a ∨ id = b) : s.Finds id a b := by
  have alive := living a b link
  obtain ⟨listed, recorded⟩ := written a b link
  rcases end_ with first | second
  · subst first
    have whole := visit.told b listed
    have birth : s.birth id b = true := by
      cases is : s.birth id b with
      | true => rfl
      | false => simp [isBroken, alive, is] at whole
    exact Or.inr ⟨rfl, listed, by simp [joinsBy, alive, birth]⟩
  · subst second
    have here := visit.here
    rw [known rfl] at here
    rcases recorded with birth | gone
    · exact Or.inl ⟨rfl, by simp [joinsBy, alive, birth]⟩
    · simp [isMissing, gone] at here

/-! ## The database's own register -/

/-- How a database came into this storage domain. A replacement succeeds a loss that another Cell declared. -/
inductive Origin where
  | founder
  | fork
  | successor
  | replacement
  deriving DecidableEq

/-- Another database of this storage domain bore it, so its register was written before it existed. -/
def Origin.borne (o : Origin) : Prop := o = .fork ∨ o = .successor

/-- What the fold says (`ancestors`, `succeeds`) and the birth record (`abroad`). A successor of an empty database has no
ancestor. One that reads an imported catalog has a birth record like the replacement's, and lists the replacement. -/
def Says : Origin → Bool → Bool → Bool → Prop
  | .founder, ancestors, succeeds, _ => ancestors = false ∧ succeeds = false
  | .fork, ancestors, _, _ => ancestors = true
  | .successor, ancestors, succeeds, abroad => ancestors = true ∨ (succeeds = true ∧ abroad = false)
  | .replacement, ancestors, _, abroad => ancestors = false ∧ abroad = true

/-- **The register is asked for exactly where it was written.** Left to right no healthy founder or replacement is
refused. Right to left a lost register is, which is `known` of `links_are_all`. -/
theorem own_register {o : Origin} {ancestors succeeds abroad : Bool} (says : Says o ancestors succeeds abroad) :
    bornHere ancestors succeeds abroad = true ↔ o.borne := by
  cases o <;> cases ancestors <;> cases succeeds <;> cases abroad <;>
    simp_all [Says, bornHere, Origin.borne]

/-- What the birth record says of a database that another one led to: that it founded its family, or came with it from another
Cell. `ancestors` are those behind it in the chain. A database without the record is no founder by it. -/
def Records : Origin → Bool → Bool → Bool → Prop
  | .founder, ancestors, founded, abroad => ancestors = false ∧ founded = true ∧ abroad = false
  | .fork, _, founded, abroad => founded = false ∧ abroad = false
  | .successor, ancestors, founded, abroad => founded = false ∧ (abroad = true → ancestors = true)
  | .replacement, ancestors, founded, abroad => ancestors = false ∧ founded = false ∧ abroad = true

/-- **So is the register of a database above.** -/
theorem register_above {o : Origin} {ancestors founded abroad : Bool} (says : Records o ancestors founded abroad) :
    bornAbove ancestors founded abroad = true ↔ o.borne := by
  cases o <;> cases ancestors <;> cases founded <;> cases abroad <;>
    simp_all [Records, bornAbove, bornHere, Origin.borne]

/-- Two succeeds one and its register was lost. Then four was forked from two, which wrote the register again. It is there and
names no loss, so the chain of four would end at two. The birth record of two asks for the birth and refuses it, and so does
a birth record that is missing. -/
theorem rewritten_register :
    isMissing true true = false ∧ joinsBy false false = false ∧ isMissing (bornAbove false false false) false = true := by
  decide

/-- A successor of an empty database, once it has a root of its own. Its ancestors alone make it a founder. -/
theorem quiet_successor : Says .successor false true false ∧ bornHere false true false = true ∧
    bornHere false false false = false := by simp [Says, bornHere]

/-- A replacement also succeeds a loss, and has no register. Without the birth record it would stop serving. -/
theorem replacement_serves : Says .replacement false true true ∧ bornHere false true true = false ∧
    bornHere false true false = true := by simp [Says, bornHere]

/-! ## What the descendant reads -/

/-- **An erase that a database of the family reported is read by the descendant**: its issuer is in the chain, and its
entry is at or below the issuer's mark. -/
theorem told_reaches_descendant {database issuer e : Nat} {chain ancestor : Nat → Prop} {lost : Nat → Nat → Prop}
    {ledger : Nat → EraseMark.Ledger} {owed : Option Nat}
    (holds : ∀ a, ancestor a → Knows database chain a)
    (closed : ∀ a b, lost a b → (Knows database chain a ↔ Knows database chain b))
    (joined : Joined lost (fun a => a = database ∨ ancestor a) issuer)
    (covered : (ledger issuer).Covered) (erased : (ledger issuer).erased e)
    (newest : ∃ o, owed = some o ∧ e ≤ o) (told : EraseMark.mayTell (ledger issuer).mark owed e = true) :
    Knows database chain issuer ∧ (ledger issuer).Reads e :=
  ⟨chain_reads_all holds closed joined, EraseMark.told_is_read covered erased newest told⟩

/-! ## One history for each guard -/

/-- Database one was lost and two succeeds it. Three is a fork of one that was taken before the loss. -/
def loss (a b : Nat) : Prop := a = 1 ∧ b = 2

/-- The fork needs the erases of two, and a chain with its ancestor alone is not closed. -/
theorem cut_chain :
    Joined loss (fun a => a = 3 ∨ a = 1) 2 ∧ ¬ Knows 3 (fun a => a = 1) 2 ∧
      ¬ (Knows 3 (fun a => a = 1) 1 ↔ Knows 3 (fun a => a = 1) 2) := by
  have outside : ¬ Knows 3 (fun a => a = 1) 2 := by
    rintro (same | same)
    · exact absurd same (by decide)
    · exact absurd (show (2 : Nat) = 1 from same) (by decide)
  exact ⟨.successor (.start (Or.inr rfl)) ⟨rfl, rfl⟩, outside, fun same => outside (same.mp (Or.inr rfl))⟩

/-- The store after the loss, with the register of two there or destroyed. -/
def after (there : Bool) : Store :=
  ⟨fun id => id != 2 || there, fun a b => a == 1 && b == 2 && there, fun _ => false, fun a b => a == 1 && b == 2⟩

/-- With the register of two destroyed, the listing of one leads to a register that says nothing. Read as "no loss", it
cuts the chain of three. The visit refuses it. -/
theorem lost_register :
    joinsBy ((after false).spent 2) ((after false).birth 1 2) = false ∧
      isBroken true ((after false).spent 2) ((after false).birth 1 2) = true ∧
      isBroken true ((after true).spent 2) ((after true).birth 1 2) = false := by decide

/-- A register that something needs is refused when it is absent. A founder that nothing joins has none. -/
theorem founder_has_none : isMissing true false = true ∧ isMissing false false = false := by decide

#print axioms chain_reads_all
#print axioms links_are_all
#print axioms own_register
#print axioms register_above
#print axioms told_reaches_descendant

end RTDB.System.Compose.LineageChain
