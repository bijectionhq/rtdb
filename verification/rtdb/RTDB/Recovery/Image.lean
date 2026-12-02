import RTDB.Core.History

namespace RTDB.Recovery.Image

structure CatalogMetadata where
  catalog : Core.Digest
  historyFloor : Core.Pos
  receipts : List (Core.RetryKey × Core.Digest)
  intake : List (Core.Src × Core.Coord)
  armed : List (Core.KeyName × Core.Digest)

private def wordBytes (number : Nat) : List UInt8 :=
  (List.range 8).map (fun index => UInt8.ofNat (number / 256 ^ (7 - index)))

private def textBytes (value : String) : List UInt8 :=
  let bytes := value.toUTF8.toList
  wordBytes bytes.length ++ bytes

private def sourceBytes : Core.Src → List UInt8
  | .source => [0]
  | .external id => 1 :: textBytes id

private def sourceKey : Core.Src → Option String
  | .source => none
  | .external id => some id

private def mapBytes (entries : List E) (encode : E → List UInt8) : List UInt8 :=
  wordBytes entries.length ++ entries.flatMap encode

def catalogBytes (metadata : CatalogMetadata) : List UInt8 :=
  let receipts := metadata.receipts.mergeSort fun (left, _) (right, _) =>
    ((compare left.principal right.principal).then (compare left.key right.key)).isLE
  let intake := metadata.intake.mergeSort fun (left, _) (right, _) =>
    (compare (sourceKey left) (sourceKey right)).isLE
  let armed := metadata.armed.mergeSort fun (left, _) (right, _) =>
    ((compare left.domain.id.toList right.domain.id.toList).then
      (compare left.generation right.generation)).isLE
  "rtdb.fold.catalog.v1".toUTF8.toList ++ metadata.catalog.toList ++ wordBytes metadata.historyFloor ++
    mapBytes receipts (fun (key, digest) => textBytes key.principal ++ textBytes key.key ++ digest.toList) ++
    mapBytes intake (fun (src, coord) =>
      sourceBytes src ++ wordBytes (coord.t % (2 ^ 64)).toNat ++ wordBytes coord.ord) ++
    mapBytes armed (fun (key, digest) => key.domain.id.toList ++ wordBytes key.generation ++ digest.toList)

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

theorem certified_restore (codec : Codec S Encoded Digest) (version : Nat) (fullState : S)
    (image : Encoded) (allowed : supported codec.current version = true)
    (rootMatches : codec.root image = codec.root (codec.checkpoint version fullState))
    (bindsImage : ∀ left right, codec.root left = codec.root right → left = right) :
    codec.restore image = .ok fullState := by
  rw [bindsImage _ _ rootMatches]
  exact codec.roundtrip version fullState allowed

theorem erased_absent (codec : Codec S Encoded Digest) (version : Nat) (image : Encoded)
    (fullState : S) (containsErased : S → Prop) (clean : ¬ containsErased fullState)
    (allowed : supported codec.current version = true)
    (rootMatches : codec.root image = codec.root (codec.checkpoint version fullState))
    (bindsImage : ∀ left right, codec.root left = codec.root right → left = right) :
    ∀ recovered, codec.restore image = .ok recovered → ¬ containsErased recovered := by
  intro recovered restored
  have known := certified_restore codec version fullState image allowed rootMatches bindsImage
  rw [known] at restored
  cases restored
  exact clean

def sameRoot (selected observed : List UInt8) : Prop :=
  selected = observed

def remainingCheckpointRecords (prepared announced : Bool) : Nat :=
  if announced then 0 else if prepared then 1 else 2

end RTDB.Recovery.Image
