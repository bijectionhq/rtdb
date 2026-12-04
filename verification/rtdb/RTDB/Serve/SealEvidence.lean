import Std

namespace RTDB.Serve.SealEvidence

inductive Kind where
  | covering | exact
  deriving DecidableEq

structure Evidence where
  kind : Kind
  hasGenesis : Bool
  last : Option Nat
  genesisEnd : Nat

def bindsCut (evidence : Evidence) (cut : Nat) : Prop :=
  match evidence.kind, evidence.last with
  | .exact, some last => last = cut
  | .exact, none => False
  | .covering, some last => cut ≤ last
  | .covering, none => cut ≤ evidence.genesisEnd

def answersKind (asked : Kind) (evidence : Option Evidence) : Prop :=
  match asked, evidence with
  | .exact, some seal => seal.kind = .exact ∧ seal.hasGenesis = true
  | .exact, none => False
  | .covering, some seal => seal.kind = .covering
  | .covering, none => True

theorem an_exact_reply_inlines_genesis_and_binds_the_cut
    {evidence : Evidence} {cut : Nat}
    (kind : answersKind .exact (some evidence)) (bound : bindsCut evidence cut) :
    evidence.hasGenesis = true ∧ evidence.last = some cut := by
  obtain ⟨exactKind, genesis⟩ := kind
  cases last : evidence.last with
  | none => simp [bindsCut, exactKind, last] at bound
  | some position =>
      have matches : position = cut := by simpa [bindsCut, exactKind, last] using bound
      exact ⟨genesis, last.trans (congrArg some matches)⟩

theorem exact_rejects_an_absent_or_covering_seal (covering : Evidence)
    (kind : covering.kind = .covering) :
    ¬ answersKind .exact none ∧ ¬ answersKind .exact (some covering) := by
  simp [answersKind, kind]

theorem a_covering_batch_seal_is_at_or_above_its_cut {evidence : Evidence} {cut last : Nat}
    (kind : evidence.kind = .covering) (batch : evidence.last = some last)
    (covered : bindsCut evidence cut) : cut ≤ last := by
  simpa [bindsCut, kind, batch] using covered

theorem an_empty_covering_segment_uses_its_genesis_end {evidence : Evidence} {cut : Nat}
    (kind : evidence.kind = .covering) (empty : evidence.last = none)
    (covered : bindsCut evidence cut) : cut ≤ evidence.genesisEnd := by
  simpa [bindsCut, kind, empty] using covered

structure BatchEnd (Digest : Type) where
  segment : Nat
  last : Nat
  chain : Digest
  deriving DecidableEq

def continues [DecidableEq Digest] (base : Nat) (claimed genesis : BatchEnd Digest)
    (verifiedFinal : Option (BatchEnd Digest)) : Option (BatchEnd Digest) :=
  let actual := verifiedFinal.getD genesis
  if base = claimed.last + 1 ∧ actual = claimed then some actual else none

theorem a_roll_continues_the_verified_final_seal_or_the_genesis [DecidableEq Digest]
    {base : Nat} {claimed genesis actual : BatchEnd Digest} {verifiedFinal : Option (BatchEnd Digest)}
    (linked : continues base claimed genesis verifiedFinal = some actual) :
    base = actual.last + 1 ∧ (verifiedFinal = some actual ∨ verifiedFinal = none ∧ actual = genesis) := by
  unfold continues at linked
  by_cases compatible : base = claimed.last + 1 ∧ verifiedFinal.getD genesis = claimed
  · have selected : verifiedFinal.getD genesis = actual := by simpa [compatible] using linked
    have same := selected.symm.trans compatible.2
    refine ⟨by simpa [same] using compatible.1, ?_⟩
    cases verifiedFinal with
    | none => exact Or.inr ⟨rfl, selected.symm⟩
    | some batch => exact Or.inl (congrArg some selected)
  · simp [compatible] at linked

end RTDB.Serve.SealEvidence
