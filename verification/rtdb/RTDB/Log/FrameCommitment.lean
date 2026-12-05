import RTDB.Erase.PageValues

namespace RTDB.Log.FrameCommitment

abbrev Bytes := List UInt8

structure Payload where
  salt : Bytes
  plaintext : Bytes

structure Metadata where
  recordedMicros : Int
  kind : Nat
  birth : Option Bytes

structure Opening where
  meta : Metadata
  digest : Bytes
  leaf : Bytes

structure Hashes where
  hidingDigest : Bytes → Bytes → Bytes
  recordLeaf : Bytes → Bytes → Bytes
  commitment : Opening → Bytes

def openFields (hashes : Hashes) (meta : Metadata) (payload : Payload) : Opening :=
  ⟨meta, hashes.hidingDigest payload.salt payload.plaintext, hashes.recordLeaf payload.salt payload.plaintext⟩

structure SealedFrame (Ciphertext : Type) where
  opening : Opening
  commit : Bytes
  ciphertext : Ciphertext

def sealFrame (hashes : Hashes) (encrypt : Payload → Ciphertext) (meta : Metadata)
    (salt plaintext : Bytes) : SealedFrame Ciphertext :=
  let payload : Payload := ⟨salt, plaintext⟩
  let opening := openFields hashes meta payload
  ⟨opening, hashes.commitment opening, encrypt payload⟩

inductive ReadAnswer where
  | absent | writerFault | plaintext (bytes : Bytes)

def checkRead (hashes : Hashes) (signedAt : Nat → Nat → Bytes → Bool)
    (agrees : Metadata → Bytes → Bool) (segment position : Nat)
    (frame : SealedFrame Ciphertext) (decrypted : Option Payload) : ReadAnswer :=
  if hashes.commitment frame.opening = frame.commit ∧ signedAt segment position frame.commit = true then
    match decrypted with
    | none => .absent
    | some payload =>
        let recomputed := openFields hashes frame.opening.meta payload
        if recomputed.digest = frame.opening.digest ∧ hashes.commitment recomputed = frame.commit ∧
            agrees frame.opening.meta payload.plaintext = true then
          .plaintext payload.plaintext
        else .writerFault
  else .writerFault

theorem an_honest_frame_reopens_under_its_original_signed_commitment
    (hashes : Hashes) (encrypt : Payload → Ciphertext) (meta : Metadata) (salt plain : Bytes)
    (signedAt : Nat → Nat → Bytes → Bool) (agrees : Metadata → Bytes → Bool) (segment position : Nat)
    (signed : signedAt segment position (sealFrame hashes encrypt meta salt plain).commit = true)
    (matches : agrees meta plain = true) :
    checkRead hashes signedAt agrees segment position (sealFrame hashes encrypt meta salt plain)
      (some ⟨salt, plain⟩) = .plaintext plain := by
  simp only [sealFrame] at signed
  simp only [openFields] at signed
  simp [checkRead, sealFrame, openFields, signed, matches]

theorem a_read_returns_content_only_after_both_commitment_checks
    (hashes : Hashes) (signedAt : Nat → Nat → Bytes → Bool) (agrees : Metadata → Bytes → Bool)
    (segment position : Nat) (frame : SealedFrame Ciphertext) (decrypted : Option Payload) (plain : Bytes)
    (read : checkRead hashes signedAt agrees segment position frame decrypted = .plaintext plain) :
    hashes.commitment frame.opening = frame.commit ∧ signedAt segment position frame.commit = true ∧
      ∃ payload, decrypted = some payload ∧ payload.plaintext = plain ∧
        (openFields hashes frame.opening.meta payload).digest = frame.opening.digest ∧
        hashes.commitment (openFields hashes frame.opening.meta payload) = frame.commit ∧
        agrees frame.opening.meta plain = true := by
  by_cases bound : hashes.commitment frame.opening = frame.commit ∧ signedAt segment position frame.commit = true
  · cases decrypted with
    | none => simp [checkRead, bound] at read
    | some payload =>
        let opening := openFields hashes frame.opening.meta payload
        by_cases privateCheck : opening.digest = frame.opening.digest ∧ hashes.commitment opening = frame.commit ∧
            agrees frame.opening.meta payload.plaintext = true
        · have checked : (openFields hashes frame.opening.meta payload).digest = frame.opening.digest ∧
              hashes.commitment (openFields hashes frame.opening.meta payload) = frame.commit ∧
              agrees frame.opening.meta payload.plaintext = true := privateCheck
          have same : payload.plaintext = plain := by simpa [checkRead, bound, checked] using read
          exact ⟨bound.1, bound.2, payload, rfl, same, checked.1, checked.2.1, same ▸ checked.2.2⟩
        · have invalid : ¬ ((openFields hashes frame.opening.meta payload).digest = frame.opening.digest ∧
              hashes.commitment (openFields hashes frame.opening.meta payload) = frame.commit ∧
              agrees frame.opening.meta payload.plaintext = true) := privateCheck
          simp [checkRead, bound, invalid] at read
  · simp [checkRead, bound] at read

theorem a_commitment_without_a_signature_at_that_position_is_a_writer_fault
    (hashes : Hashes) (signedAt : Nat → Nat → Bytes → Bool) (agrees : Metadata → Bytes → Bool)
    (segment position : Nat) (frame : SealedFrame Ciphertext) (decrypted : Option Payload)
    (rejected : signedAt segment position frame.commit = false) :
    checkRead hashes signedAt agrees segment position frame decrypted = .writerFault := by
  simp [checkRead, rejected]

inductive KeyView (Key : Type) where
  | available (key : Key)
  | punctured

def openUnder (decrypt : Key → Ciphertext → Option Payload) (view : KeyView Key)
    (ciphertext : Ciphertext) : Option Payload :=
  match view with
  | .available key => decrypt key ciphertext
  | .punctured => none

theorem punctured_key_view_cannot_recover_the_payload_or_salt
    (decrypt : Key → Ciphertext → Option Payload) (ciphertext : Ciphertext) :
    (openUnder decrypt .punctured ciphertext).map Payload.plaintext = none ∧
    (openUnder decrypt .punctured ciphertext).map Payload.salt = none := ⟨rfl, rfl⟩

theorem punctured_ciphertext_cannot_return_plaintext
    (hashes : Hashes) (signedAt : Nat → Nat → Bytes → Bool) (agrees : Metadata → Bytes → Bool)
    (segment position : Nat) (frame : SealedFrame Ciphertext) (decrypt : Key → Ciphertext → Option Payload)
    (plain : Bytes) :
    checkRead hashes signedAt agrees segment position frame (openUnder decrypt .punctured frame.ciphertext) ≠
      .plaintext plain := by
  by_cases bound : hashes.commitment frame.opening = frame.commit ∧ signedAt segment position frame.commit = true <;>
    simp [checkRead, openUnder, bound]

def redactMaterializedPage (hides : Key → RTDB.Core.Coord → Bool)
    (source : SealedFrame Ciphertext × List (RTDB.Core.Temporal.Event Key Value)) :
    List (RTDB.Core.Temporal.Event Key Value) := source.2.map (RTDB.Erase.PageValues.redact hides)

theorem redacting_a_materialized_page_does_not_consume_a_frame
    (hides : Key → RTDB.Core.Coord → Bool) (page : List (RTDB.Core.Temporal.Event Key Value))
    (left right : SealedFrame Ciphertext) :
    redactMaterializedPage hides (left, page) = redactMaterializedPage hides (right, page) := rfl

def encodeMaterializedPatch (encode : Schema → List (RTDB.Core.Temporal.Event Key Value) → Bytes × Bytes)
    (schema : Schema) (metadataLength bodyLength : Nat) (hides : Key → RTDB.Core.Coord → Bool)
    (source : SealedFrame Ciphertext × List (RTDB.Core.Temporal.Event Key Value)) : Bytes :=
  RTDB.Erase.PageValues.reencode encode schema metadataLength bodyLength hides source.2

theorem reencoding_an_arrow_patch_does_not_consume_a_frame
    (encode : Schema → List (RTDB.Core.Temporal.Event Key Value) → Bytes × Bytes)
    (schema : Schema) (metadataLength bodyLength : Nat) (hides : Key → RTDB.Core.Coord → Bool)
    (page : List (RTDB.Core.Temporal.Event Key Value)) (left right : SealedFrame Ciphertext) :
    encodeMaterializedPatch encode schema metadataLength bodyLength hides (left, page) =
      encodeMaterializedPatch encode schema metadataLength bodyLength hides (right, page) := rfl

structure KeeperCommits where
  trimmed : List Bytes
  held : List Bytes

def KeeperCommits.trim (kept : KeeperCommits) (count : Nat) : KeeperCommits :=
  ⟨kept.trimmed ++ kept.held.take count, kept.held.drop count⟩

def plainCommit (live : Option KeeperCommits) (offset : Nat) : Option Bytes :=
  live.bind fun kept => (kept.trimmed ++ kept.held)[offset]?

theorem keeper_trim_preserves_each_original_commitment (kept : KeeperCommits) (count offset : Nat) :
    plainCommit (some (kept.trim count)) offset = plainCommit (some kept) offset := by
  simp [plainCommit, KeeperCommits.trim, List.append_assoc, List.take_append_drop]

theorem a_dropped_slot_has_no_frame_commitment (offset : Nat) : plainCommit none offset = none := rfl

end RTDB.Log.FrameCommitment
