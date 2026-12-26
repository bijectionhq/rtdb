import RTDB.Core.History

namespace RTDB.Recovery.Image

/-- What `sigma_cat` hashes (`fold-core/src/digest.rs`): its domain, then the digest of the catalog page. -/
def catalogBytes (catalog : Core.Digest) : List UInt8 :=
  "rtdb.fold.catalog.v3".toUTF8.toList ++ catalog.toList

def supported (current observed : Nat) : Bool :=
  decide (observed = current ∨ observed + 1 = current)

inductive Refusal
  | codecUnsupported
  | malformed
  | incompleteClosure
  | destroyedKeys
  deriving DecidableEq, Repr

structure Codec (S Encoded Digest : Type) where
  current : Nat
  checkpoint : Nat → S → Encoded
  version : Encoded → Nat
  root : Encoded → Digest
  restore : Encoded → Except Refusal S
  checkpointVersion : ∀ chosen state, supported current chosen = true →
    version (checkpoint chosen state) = chosen
  roundtrip : ∀ version state, supported current version = true →
    restore (checkpoint version state) = .ok state
  unsupported : ∀ image, supported current (version image) = false →
    restore image = .error .codecUnsupported

theorem codec_roundtrip (codec : Codec S Encoded Digest) (version : Nat) (state : S)
    (allowed : supported codec.current version = true) :
    codec.restore (codec.checkpoint version state) = .ok state :=
  codec.roundtrip version state allowed

theorem codec_window (codec : Codec S Encoded Digest) (image : Encoded)
    (outside : supported codec.current (codec.version image) = false) :
    codec.restore image = .error .codecUnsupported :=
  codec.unsupported image outside

/-- `hashed` is the set of images the run hashed. Equal roots are claimed to name one image only among those (X-1). -/
theorem certified_restore {hashed : Encoded → Prop} (codec : Codec S Encoded Digest) (version : Nat) (fullState : S)
    (image : Encoded) (allowed : supported codec.current version = true)
    (rootMatches : codec.root image = codec.root (codec.checkpoint version fullState))
    (bindsImage : ∀ left right, hashed left → hashed right → codec.root left = codec.root right → left = right)
    (read : hashed image) (built : hashed (codec.checkpoint version fullState)) :
    codec.restore image = .ok fullState := by
  rw [bindsImage _ _ read built rootMatches]
  exact codec.roundtrip version fullState allowed

theorem erased_absent {hashed : Encoded → Prop} (codec : Codec S Encoded Digest) (version : Nat) (image : Encoded)
    (fullState : S) (containsErased : S → Prop) (clean : ¬ containsErased fullState)
    (allowed : supported codec.current version = true)
    (rootMatches : codec.root image = codec.root (codec.checkpoint version fullState))
    (bindsImage : ∀ left right, hashed left → hashed right → codec.root left = codec.root right → left = right)
    (read : hashed image) (built : hashed (codec.checkpoint version fullState)) :
    ∀ recovered, codec.restore image = .ok recovered → ¬ containsErased recovered := by
  intro recovered restored
  have known := certified_restore codec version fullState image allowed rootMatches bindsImage read built
  rw [known] at restored
  cases restored
  exact clean

def sameRoot (selected observed : List UInt8) : Prop :=
  selected = observed

def remainingCheckpointRecords (prepared announced : Bool) : Nat :=
  if announced then 0 else if prepared then 1 else 2

/-- The cut is compared separately, since its digests also cover the other sections.
For a changed section, the flag says whether to expand the individual holds. -/
def sectionDifference (cut same holds : Bool) : Option Bool :=
  if cut = false ∧ same = false then some holds else none

def windowChanged (own replayed : Nat) : Prop :=
  own < replayed ∨ replayed < own

/-- Every change to a retained window requires a detailed comparison in either replay direction. -/
theorem changed_window_reported (own replayed : Nat) (same : Bool)
    (faithful : same = true → own = replayed) (changed : windowChanged own replayed) :
    sectionDifference false same true = some true ∧ windowChanged replayed own := by
  have different : own ≠ replayed := by
    unfold windowChanged at changed
    omega
  have mismatch : same = false := by
    cases same with
    | false => rfl
    | true => exact (different (faithful rfl)).elim
  rw [mismatch]
  exact ⟨rfl, Or.elim changed Or.inr Or.inl⟩

end RTDB.Recovery.Image
