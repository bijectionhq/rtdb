import RTDB.System.Compose.KeeperRun

/-! What a writer's signature says of its log stays true for the rest of the run.

A writer signs a batch of records right after it writes them to the segment it installed. `Signer.own` is that seam: at
the time of the signature every record of the batch is written in the signer's own installed segment, and the slot there
satisfies `named`, the relation between the signed header and the recorded decision. `Signer.stands` carries all of it to
every later time, because keepers never change a written record and never uninstall a segment.

It gives the premise `Faithful` of Bijection's `ReplyEvidence` over the `LogRun` of `Execution.realizes`. Take for
`named p v` the last two clauses of that premise: the reply's frame computes the leaf in the batch tree at `p`, and every
digest its header names is the commitment of the decision that `records v` reads.

`Batches` derives `Signer.own` from what production's contracts say of one signature. -/

set_option autoImplicit false

namespace RTDB.System.Compose.SignedLog

open _root_.Logkeeper.Ideal
open KeeperRun

variable {V W D X : Type} {H : ChainHash D (Database.Slot V)} {d0 : D}

/-- Record `p` is written in the installed segment `S`, and its slot satisfies `named`. -/
structure Recorded (s : Sys Nat W (Database.Slot V) X) (S p : Nat) (named : Database.Slot V → Prop) : Prop where
  declared : ∃ g, s.gen S = some g
  installed : ∃ t, s.installed S = some t
  written : p ≤ s.wlen S
  slot : named (s.log S p)

theorem Recorded.keep {s t : Sys Nat W (Database.Slot V) X} {S p : Nat} {named : Database.Slot V → Prop}
    (h : Recorded s S p named) (step : Step H d0 s t) : Recorded t S p named := by
  obtain ⟨g, gen⟩ := h.declared
  obtain ⟨time, installed⟩ := h.installed
  obtain ⟨same, written⟩ := step.keeps_written gen h.written
  refine ⟨⟨g, step.keeps_genesis gen⟩, ⟨time, step.keeps_installed installed⟩, written, ?_⟩
  rw [same]
  exact h.slot

theorem Recorded.later (r : Execution H d0 W X) {n S p : Nat} {named : Database.Slot V → Prop}
    (h : Recorded (r.keeper n) S p named) : ∀ more, Recorded (r.keeper (n + more)) S p named
  | 0 => h
  | more + 1 => by
    have before := Recorded.later r h more
    show Recorded (r.keeper (n + more + 1)) S p named
    rcases r.next (n + more) with ⟨step, _, _⟩ | ⟨same, _⟩
    · exact before.keep step
    · rw [same]
      exact before

/-- The signatures of a run. `signed B n` says that batch `B` was signed by time `n`, over the records after `first B`
through `last B` of segment `segment B`. -/
structure Signer (r : Execution H d0 W X) (B : Type) where
  signed : B → Nat → Prop
  segment : B → Nat
  first : B → Nat
  last : B → Nat
  named : B → Nat → Database.Slot V → Prop
  /-- A batch is signed after its records were written to the signer's own segment. -/
  own : ∀ b n, signed b n → ∃ at_, at_ ≤ n ∧ ∀ p, first b + 1 ≤ p → p ≤ last b →
    Recorded (r.keeper at_) (segment b) p (named b p)

/-- **A signature is about the signer's own log.** At any time after it, every signed position is written in the
installed segment and its record is the one the header names. -/
theorem Signer.stands {r : Execution H d0 W X} {B : Type} (signer : Signer r B) (b : B) (n : Nat)
    (signed : signer.signed b n) (p : Nat) (above : signer.first b + 1 ≤ p) (within : p ≤ signer.last b) :
    p ≤ (r.keeper n).wlen (signer.segment b) ∧
      (∃ t, (r.keeper n).installed (signer.segment b) = some t) ∧
      signer.named b p ((r.keeper n).log (signer.segment b) p) := by
  obtain ⟨at_, before, recorded⟩ := signer.own b n signed
  have now := (recorded p above within).later r (n - at_)
  rw [Nat.add_sub_cancel' before] at now
  exact ⟨now.written, now.installed, now.slot⟩

/-! ## The writer's contracts give `Signer.own`

`Batches` states what production's contracts say of one signature, with one field for each owner:

* `written` is Logkeeper's. The client seals a batch with the key of the segment it installed, after the keepers of
  that segment hold the records. `Logkeeper.SignedCommit.Keyring.Run.one_segment` says that the key is of one segment.
* `made` is about one record. `opens` is the batch tree over the frame, which is Logkeeper's too. `Made.decision` is
  what Verus `names_what_its_body_reads` ensures: the body reads back to a decision, and the header names the statement
  of that decision. `Made.control` is every other record, whose header names no decision (`of_decision` of nothing).

Bijection's `OwnLog` is `Batches.recorded` at its own execution. There `opens b p header` is the first two clauses of
its `Named`, and `means` needs only that a statement is the commitment of the decision that `records` reads. -/

/-- How the header of one record was made. `read` opens a slot to its decision (`EntryBatch::read`), and `statement` is
the commitment that decision states (`ResolvedTransact::decision_commitment`). -/
inductive Made {Hd T O : Type} (decisionOf : Hd → Option O) (read : Database.Slot V → Option T)
    (statement : T → Option O) (header : Hd) (slot : Database.Slot V) : Prop where
  | decision (back : T) (reads : read slot = some back) (names : decisionOf header = statement back)
  | control (silent : decisionOf header = none)

theorem Made.names {Hd T O : Type} {decisionOf : Hd → Option O} {read : Database.Slot V → Option T}
    {statement : T → Option O} {header : Hd} {slot : Database.Slot V}
    (made : Made decisionOf read statement header slot) (o : O) (named : decisionOf header = some o) :
    ∃ back, read slot = some back ∧ statement back = some o := by
  cases made with
  | decision back reads names => exact ⟨back, reads, names.symm.trans named⟩
  | control silent =>
    rw [silent] at named
    cases named

/-- The batches a run's writers signed. -/
structure Batches (r : Execution H d0 W X) {B Hd T O : Type} (signed : B → Nat → Prop) (segment first last : B → Nat)
    (opens : B → Nat → Hd → Prop) (decisionOf : Hd → Option O) (read : Database.Slot V → Option T)
    (statement : T → Option O) : Prop where
  own : ∀ b n, signed b n → ∃ at_, at_ ≤ n ∧
    (∃ g, (r.keeper at_).gen (segment b) = some g) ∧ (∃ t, (r.keeper at_).installed (segment b) = some t) ∧
    last b ≤ (r.keeper at_).wlen (segment b) ∧
    ∀ p, first b + 1 ≤ p → p ≤ last b → ∃ header, opens b p header ∧
      Made decisionOf read statement header ((r.keeper at_).log (segment b) p)

/-- `Signer.own` for any relation `named` that follows from the opened header and what it names. -/
theorem Batches.recorded {r : Execution H d0 W X} {B Hd T O : Type} {signed : B → Nat → Prop}
    {segment first last : B → Nat} {opens : B → Nat → Hd → Prop} {decisionOf : Hd → Option O}
    {read : Database.Slot V → Option T} {statement : T → Option O}
    (batches : Batches r signed segment first last opens decisionOf read statement)
    {named : B → Nat → Database.Slot V → Prop}
    (means : ∀ b p slot header, opens b p header →
      (∀ o, decisionOf header = some o → ∃ back, read slot = some back ∧ statement back = some o) → named b p slot)
    (b : B) (n : Nat) (made : signed b n) : ∃ at_, at_ ≤ n ∧ ∀ p, first b + 1 ≤ p → p ≤ last b →
      Recorded (r.keeper at_) (segment b) p (named b p) := by
  obtain ⟨at_, before, declared, installed, written, records⟩ := batches.own b n made
  refine ⟨at_, before, fun p above within => ?_⟩
  obtain ⟨header, opened, one⟩ := records p above within
  exact ⟨declared, installed, Nat.le_trans within written, means b p _ header opened one.names⟩

def Batches.signer {r : Execution H d0 W X} {B Hd T O : Type} {signed : B → Nat → Prop}
    {segment first last : B → Nat} {opens : B → Nat → Hd → Prop} {decisionOf : Hd → Option O}
    {read : Database.Slot V → Option T} {statement : T → Option O}
    (batches : Batches r signed segment first last opens decisionOf read statement) : Signer r B where
  signed := signed
  segment := segment
  first := first
  last := last
  named b p slot := ∃ header, opens b p header ∧
    ∀ o, decisionOf header = some o → ∃ back, read slot = some back ∧ statement back = some o
  own := batches.recorded fun _ _ _ header opened names => ⟨header, opened, names⟩

/-- Control: a header that names a commitment its record does not state is made by neither case. -/
theorem foreign_header_is_not_made {T : Type} (read : Database.Slot V → Option T) (back : T) (slot : Database.Slot V)
    (_reads : read slot = some back) : ¬ Made (some : Nat → Option Nat) read (fun _ => some 0) 1 slot := by
  intro made
  obtain ⟨_, _, stated⟩ := made.names 1 rfl
  cases stated

end RTDB.System.Compose.SignedLog
