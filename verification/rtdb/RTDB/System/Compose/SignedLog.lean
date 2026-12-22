import RTDB.System.Compose.KeeperRun

/-! What a writer's signature says of its log stays true for the rest of the run.

A writer signs a batch of records right after it writes them to the segment it installed. `Signer.own` is that seam: at
the time of the signature every record of the batch is written in the signer's own installed segment, and the slot there
satisfies `named`, the relation between the signed header and the recorded decision. `Signer.stands` carries all of it to
every later time, because keepers never change a written record and never uninstall a segment.

It gives the premise `Faithful` of Bijection's `ReplyEvidence` over the `LogRun` of `Execution.realizes`. Take for
`named p v` the last two clauses of that premise: the reply's frame computes the leaf in the batch tree at `p`, and every
digest its header names is the commitment of the decision that `records v` reads.

`Signer.own` rests on two facts of production. The header names exactly the commitment of the decision its body records:
`rtdb_history::frame_header::commitment::{of_decision, names_decision}` have contracts for it, in the
`header_commitment` area. The writer passes the commitment and the body of one staged transaction to the encoder, which
is source reading. That a segment's key signs only records written to that segment is Logkeeper's client. -/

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

end RTDB.System.Compose.SignedLog
