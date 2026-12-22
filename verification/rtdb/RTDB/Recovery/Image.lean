import RTDB.Core.History

namespace RTDB.Recovery.Image

structure CatalogMetadata where
  catalog : Core.Digest
  historyFloor : Core.Pos
  intake : List (Core.Src × Core.Coord)

private def wordBytes (number : Nat) : List UInt8 :=
  (List.range 8).map (fun index => UInt8.ofNat (number / 256 ^ (7 - index)))

private def mapBytes (entries : List E) (encode : E → List UInt8) : List UInt8 :=
  wordBytes entries.length ++ entries.flatMap encode

def catalogBytes (metadata : CatalogMetadata) : List UInt8 :=
  "rtdb.fold.catalog.v2".toUTF8.toList ++ metadata.catalog.toList ++ wordBytes metadata.historyFloor ++
    mapBytes metadata.intake (fun (_, coord) =>
      [0] ++ wordBytes (coord.t % (2 ^ 64)).toNat ++ wordBytes coord.ord)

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

end RTDB.Recovery.Image
