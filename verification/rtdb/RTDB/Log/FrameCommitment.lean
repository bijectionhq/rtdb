import RTDB.Erase.PageValues

namespace RTDB.Log.FrameCommitment

abbrev Bytes := List UInt8
abbrev Bytes32 := { bytes : Bytes // bytes.length = 32 }

structure Payload where
  salt : Bytes32
  plaintext : Bytes

structure BirthCut where
  child : Nat
  parent : Nat
  position : Nat
  timeMicros : Option Int
  deriving DecidableEq

structure ForkBirth where
  cut : BirthCut
  filterDigest : Option Bytes32
  deriving DecidableEq

structure Metadata where
  recordedMicros : Int
  kind : Nat
  birth : Option ForkBirth

structure Opening where
  meta : Metadata
  digest : Bytes
  leaf : Bytes

/-- The sub-salt domains of `restore_open_salt` (`rtdb/restore-open-salt/v1\0`) and `fork_filter_salt`
(`rtdb/fork-filter-salt/v1\0`). -/
inductive SaltDomain where
  | restoreOpenSalt
  | forkFilterSalt
  deriving DecidableEq

/-- The keyless opening digest domains: `restore_digest` (`rtdb/restore-open/v1\0`), the refused
`rtdb/fork-filter/v1\0`, and `fork_filter_digest` (`rtdb/fork-filter/v2\0`). -/
inductive OpeningDomain where
  | restoreOpen
  | forkFilterV1
  | forkFilterV2
  deriving DecidableEq

structure Hashes where
  hidingDigest : Bytes32 → Bytes → Bytes
  recordLeaf : Bytes32 → Bytes → Bytes
  commitment : Opening → Bytes
  /-- `H(tag || record_salt)`. -/
  subSalt : SaltDomain → Bytes32 → Bytes32
  /-- `H(tag || sub_salt || body)`. -/
  domainDigest : OpeningDomain → Bytes32 → Bytes → Bytes32

def Hashes.restoreOpenSalt (hashes : Hashes) (recordSalt : Bytes32) : Bytes32 :=
  hashes.subSalt .restoreOpenSalt recordSalt

def Hashes.forkFilterSalt (hashes : Hashes) (recordSalt : Bytes32) : Bytes32 :=
  hashes.subSalt .forkFilterSalt recordSalt

def Hashes.restoreDigest (hashes : Hashes) (saltR : Bytes32) (canonical : Bytes) : Bytes32 :=
  hashes.domainDigest .restoreOpen saltR canonical

def Hashes.forkFilterDigest (hashes : Hashes) (saltF : Bytes32) (filter : Bytes) : Bytes32 :=
  hashes.domainDigest .forkFilterV2 saltF filter

def openFields (hashes : Hashes) (meta : Metadata) (payload : Payload) : Opening :=
  ⟨meta, hashes.hidingDigest payload.salt payload.plaintext, hashes.recordLeaf payload.salt payload.plaintext⟩

structure SealedFrame (Ciphertext : Type) where
  opening : Opening
  commit : Bytes
  ciphertext : Ciphertext

def sealFrame (hashes : Hashes) (encrypt : Payload → Ciphertext) (meta : Metadata)
    (salt : Bytes32) (plaintext : Bytes) : SealedFrame Ciphertext :=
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
    (hashes : Hashes) (encrypt : Payload → Ciphertext) (meta : Metadata) (salt : Bytes32) (plain : Bytes)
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

structure FilterOpening where
  salt : Bytes32
  canonicalFilter : Bytes

def birthWithFilter (hashes : Hashes) (cut : BirthCut) (payload : Payload) (filter : Option Bytes) : ForkBirth :=
  ⟨cut, filter.map (hashes.forkFilterDigest (hashes.forkFilterSalt payload.salt))⟩

theorem the_public_birth_digest_uses_the_filter_sub_salt_and_the_leaf_the_record_salt
    (hashes : Hashes) (cut : BirthCut) (payload : Payload) (filter : Bytes) (time : Int) (kind : Nat) :
    let birth := birthWithFilter hashes cut payload (some filter)
    let opening := openFields hashes ⟨time, kind, some birth⟩ payload
    birth.filterDigest = some (hashes.forkFilterDigest (hashes.forkFilterSalt payload.salt) filter) ∧
      opening.leaf = hashes.recordLeaf payload.salt payload.plaintext := ⟨rfl, rfl⟩

def verifyFilterOpening (hashes : Hashes) (signedBirth : Bool) (birth : ForkBirth)
    (opening : FilterOpening) : Option Bytes :=
  if signedBirth = true ∧ birth.filterDigest = some (hashes.forkFilterDigest opening.salt opening.canonicalFilter) then
    some opening.canonicalFilter else none

theorem a_verified_filter_opens_the_signed_salted_digest (hashes : Hashes) (signedBirth : Bool)
    (birth : ForkBirth) (opening : FilterOpening) (filter : Bytes)
    (verified : verifyFilterOpening hashes signedBirth birth opening = some filter) :
    signedBirth = true ∧ birth.filterDigest = some (hashes.forkFilterDigest opening.salt filter) := by
  by_cases bound : signedBirth = true ∧
      birth.filterDigest = some (hashes.forkFilterDigest opening.salt opening.canonicalFilter)
  · have same : opening.canonicalFilter = filter := by simpa [verifyFilterOpening, bound] using verified
    exact ⟨bound.1, same ▸ bound.2⟩
  · simp [verifyFilterOpening, bound] at verified

inductive FilterGrant where
  | feed (coversImmutableChildKey : Bool)
  | childRead (current : Bool)
  | other

def FilterGrant.allows : FilterGrant → Bool
  | .feed covers => covers
  | .childRead current => current
  | .other => false

def discloseFilter (before delivery : FilterGrant) (samePool : Bool) (checked : Option FilterOpening) : Option FilterOpening :=
  if before.allows && delivery.allows && samePool then checked else none

theorem sending_a_filter_requires_both_authorizations_and_the_same_pool
    (before delivery : FilterGrant) (samePool : Bool) (checked : Option FilterOpening) (opening : FilterOpening)
    (sent : discloseFilter before delivery samePool checked = some opening) :
    before.allows = true ∧ delivery.allows = true ∧ samePool = true ∧ checked = some opening := by
  by_cases allowed : (before.allows && delivery.allows && samePool) = true
  · have grants : before.allows = true ∧ delivery.allows = true ∧ samePool = true := by
      simpa [and_assoc] using allowed
    exact ⟨grants.1, grants.2.1, grants.2.2, by simpa [discloseFilter, allowed] using sent⟩
  · simp [discloseFilter, allowed] at sent

def discloseCheckedFilter (hashes : Hashes) (signedBirth : Bool) (birth : ForkBirth)
    (before delivery : FilterGrant) (samePool : Bool) (opened : Option FilterOpening) : Option FilterOpening :=
  discloseFilter before delivery samePool
    (opened.filter fun opening => (verifyFilterOpening hashes signedBirth birth opening).isSome)

theorem the_disclosed_filter_is_from_the_checked_birth_payload
    (hashes : Hashes) (signedBirth : Bool) (birth : ForkBirth) (before delivery : FilterGrant)
    (samePool : Bool) (opened : Option FilterOpening) (opening : FilterOpening)
    (sent : discloseCheckedFilter hashes signedBirth birth before delivery samePool opened = some opening) :
    before.allows = true ∧ delivery.allows = true ∧ samePool = true ∧ opened = some opening ∧
      signedBirth = true ∧ birth.filterDigest = some (hashes.forkFilterDigest opening.salt opening.canonicalFilter) := by
  unfold discloseCheckedFilter at sent
  obtain ⟨first, last, pool, checked⟩ := sending_a_filter_requires_both_authorizations_and_the_same_pool
    before delivery samePool _ opening sent
  cases opened with
  | none => simp [Option.filter] at checked
  | some original =>
    by_cases valid : signedBirth = true ∧
        birth.filterDigest = some (hashes.forkFilterDigest original.salt original.canonicalFilter)
    · have same : original = opening := by simpa [Option.filter, verifyFilterOpening, valid] using checked
      subst opening
      exact ⟨first, last, pool, rfl, valid.1, valid.2⟩
    · simp [Option.filter, verifyFilterOpening, valid] at checked

/-- A staged fork filter as `open_staged_raw` reads it: the staged payload's own record salt and its filter. -/
structure StagedFilter where
  leaf : Nat
  salt : Bytes32
  filter : Bytes

/-- `open_staged`: the keyless opening of a staged filter carries `fork_filter_salt` of its record salt. -/
def StagedFilter.opening (hashes : Hashes) (staged : StagedFilter) : FilterOpening :=
  ⟨hashes.forkFilterSalt staged.salt, staged.filter⟩

structure CommittedBirth where
  leaf : Nat
  payload : Payload

/-- `seal_fork_birth`: the birth record reuses the staged payload's record salt, so both share one leaf. -/
def commitBirth (staged : StagedFilter) (plain : Bytes) : CommittedBirth :=
  ⟨staged.leaf, ⟨staged.salt, plain⟩⟩

def openLeaf (revoked leaf : Nat) (readable : Option Value) : Option Value :=
  if leaf = revoked then none else readable

theorem puncturing_the_birth_leaf_closes_both_ciphertexts (staged : StagedFilter) (plain : Bytes)
    (hashes : Hashes) (signedBirth : Bool) (birth : ForkBirth) (before delivery : FilterGrant) (samePool : Bool) :
    let born := commitBirth staged plain
    openLeaf born.leaf staged.leaf (some (staged.opening hashes)) = none ∧
      openLeaf born.leaf born.leaf (some born.payload) = none ∧
      discloseCheckedFilter hashes signedBirth birth before delivery samePool
        (openLeaf born.leaf born.leaf (some (staged.opening hashes))) = none := by
  simp [commitBirth, openLeaf, discloseCheckedFilter, discloseFilter, Option.filter]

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

/-! SUBSALT-HIDING: every keyless opening carries a domain-separated sub-salt derived from the record salt, never
the record salt itself (`frame_header.rs` `restore_open_salt`, `restore_digest`; `lineage.rs` `fork_filter_salt`,
`fork_filter_digest`; `record_payload.rs` `RecordPayload::{restored_opening, fork_filter_opening}`,
`RecordKeys::open_staged`). -/

/-- The SHA-256 assumptions the hiding argument rests on, as premises: the tagged sub-salt and opening hashes are
collision-free across their domains and inputs, and no sub-salt equals the record salt it is derived from. -/
structure Separated (hashes : Hashes) : Prop where
  subSalt_injective : ∀ (domain other : SaltDomain) (salt salt' : Bytes32),
    hashes.subSalt domain salt = hashes.subSalt other salt' → domain = other ∧ salt = salt'
  domainDigest_injective : ∀ (domain other : OpeningDomain) (salt salt' : Bytes32) (body body' : Bytes),
    hashes.domainDigest domain salt body = hashes.domainDigest other salt' body' →
      domain = other ∧ salt = salt' ∧ body = body'
  subSalt_moves : ∀ (domain : SaltDomain) (salt : Bytes32), hashes.subSalt domain salt ≠ salt

/-- A keyless restore opening: the sub-salt and the canonical control fields. -/
structure RestoredOpening where
  salt : Bytes32
  canonical : Bytes

/-- `RecordPayload::restored_opening`. -/
def restoredOpening (hashes : Hashes) (payload : Payload) (canonical : Bytes) : RestoredOpening :=
  ⟨hashes.restoreOpenSalt payload.salt, canonical⟩

/-- `RecordPayload::fork_filter_opening`. -/
def forkFilterOpening (hashes : Hashes) (payload : Payload) (filter : Bytes) : FilterOpening :=
  ⟨hashes.forkFilterSalt payload.salt, filter⟩

theorem every_keyless_opening_carries_its_domain_sub_salt
    (hashes : Hashes) (payload : Payload) (canonical filter : Bytes) (staged : StagedFilter) :
    (restoredOpening hashes payload canonical).salt = hashes.subSalt .restoreOpenSalt payload.salt ∧
      (forkFilterOpening hashes payload filter).salt = hashes.subSalt .forkFilterSalt payload.salt ∧
      (staged.opening hashes).salt = hashes.subSalt .forkFilterSalt staged.salt := ⟨rfl, rfl, rfl⟩

theorem the_staged_opening_is_the_committed_birth_payload_opening
    (hashes : Hashes) (staged : StagedFilter) (plain : Bytes) :
    staged.opening hashes = forkFilterOpening hashes (commitBirth staged plain).payload staged.filter := rfl

theorem the_birth_digest_verifies_the_opening_of_its_payload
    (hashes : Hashes) (cut : BirthCut) (payload : Payload) (filter : Bytes) :
    verifyFilterOpening hashes true (birthWithFilter hashes cut payload (some filter))
      (forkFilterOpening hashes payload filter) = some filter := by
  unfold verifyFilterOpening
  exact if_pos ⟨rfl, rfl⟩

theorem no_keyless_opening_carries_the_record_salt
    {hashes : Hashes} (separated : Separated hashes) (payload : Payload) (canonical filter : Bytes)
    (staged : StagedFilter) (plain : Bytes) :
    (restoredOpening hashes payload canonical).salt ≠ payload.salt ∧
      (forkFilterOpening hashes payload filter).salt ≠ payload.salt ∧
      (staged.opening hashes).salt ≠ (commitBirth staged plain).payload.salt :=
  ⟨separated.subSalt_moves .restoreOpenSalt payload.salt,
    separated.subSalt_moves .forkFilterSalt payload.salt,
    separated.subSalt_moves .forkFilterSalt staged.salt⟩

theorem restore_and_fork_filter_sub_salts_are_separated
    {hashes : Hashes} (separated : Separated hashes) (salt salt' : Bytes32) :
    hashes.restoreOpenSalt salt ≠ hashes.forkFilterSalt salt' := by
  intro same
  have domains := (separated.subSalt_injective .restoreOpenSalt .forkFilterSalt salt salt' same).1
  cases domains

theorem restore_and_fork_filter_digests_are_separated
    {hashes : Hashes} (separated : Separated hashes) (saltR saltF : Bytes32) (canonical filter : Bytes) :
    hashes.restoreDigest saltR canonical ≠ hashes.forkFilterDigest saltF filter := by
  intro same
  have domains :=
    (separated.domainDigest_injective .restoreOpen .forkFilterV2 saltR saltF canonical filter same).1
  cases domains

/-- A birth whose digest is a `rtdb/fork-filter/v1\0` digest verifies no opening. -/
theorem a_v1_filter_digest_verifies_no_opening
    {hashes : Hashes} (separated : Separated hashes) (signedBirth : Bool) (birth : ForkBirth)
    (opening : FilterOpening) (salt : Bytes32) (filter : Bytes)
    (v1 : birth.filterDigest = some (hashes.domainDigest .forkFilterV1 salt filter)) :
    verifyFilterOpening hashes signedBirth birth opening = none := by
  by_cases bound : signedBirth = true ∧
      birth.filterDigest = some (hashes.forkFilterDigest opening.salt opening.canonicalFilter)
  · exfalso
    have digests := bound.2
    rw [v1] at digests
    have same := Option.some.inj digests
    have domains := (separated.domainDigest_injective .forkFilterV1 .forkFilterV2 salt opening.salt filter
      opening.canonicalFilter same).1
    cases domains
  · unfold verifyFilterOpening
    exact if_neg bound

/-- An opening built from the record salt itself verifies no birth digest made from its payload. -/
theorem an_opening_with_the_record_salt_does_not_verify
    {hashes : Hashes} (separated : Separated hashes) (cut : BirthCut) (payload : Payload) (filter : Bytes) :
    verifyFilterOpening hashes true (birthWithFilter hashes cut payload (some filter))
      ⟨payload.salt, filter⟩ = none := by
  by_cases bound : true = true ∧ (birthWithFilter hashes cut payload (some filter)).filterDigest =
      some (hashes.forkFilterDigest payload.salt filter)
  · exfalso
    have digests : some (hashes.forkFilterDigest (hashes.forkFilterSalt payload.salt) filter) =
        some (hashes.forkFilterDigest payload.salt filter) := bound.2
    have same := Option.some.inj digests
    have salts := (separated.domainDigest_injective .forkFilterV2 .forkFilterV2
      (hashes.forkFilterSalt payload.salt) payload.salt filter filter same).2.1
    exact separated.subSalt_moves .forkFilterSalt payload.salt salts
  · unfold verifyFilterOpening
    exact if_neg bound

/-- Hiding by reduction: whatever recovers the record salt from an opening's public fields (its sub-salt and body)
inverts the sub-salt hash, so the opening yields the record salt only through a SHA-256 preimage. -/
theorem recovering_the_record_salt_from_an_opening_inverts_its_sub_salt
    (hashes : Hashes) (domain : SaltDomain) (body : Bytes) (recover : Bytes32 → Bytes → Bytes32)
    (recovers : ∀ salt, recover (hashes.subSalt domain salt) body = salt) :
    ∃ invert : Bytes32 → Bytes32, ∀ salt, invert (hashes.subSalt domain salt) = salt :=
  ⟨fun derived => recover derived body, recovers⟩

/-! Mutation controls: an opening built from the record salt, or swapped salt domains, breaks a law above. -/

def forkFilterOpeningFromRecordSalt (payload : Payload) (filter : Bytes) : FilterOpening :=
  ⟨payload.salt, filter⟩

theorem an_opening_from_the_record_salt_reveals_it (payload : Payload) (filter : Bytes) :
    (forkFilterOpeningFromRecordSalt payload filter).salt = payload.salt := rfl

def restoredOpeningUnderTheFilterDomain (hashes : Hashes) (payload : Payload) (canonical : Bytes) :
    RestoredOpening :=
  ⟨hashes.subSalt .forkFilterSalt payload.salt, canonical⟩

theorem swapped_domains_make_the_restore_and_filter_sub_salts_coincide
    (hashes : Hashes) (payload : Payload) (canonical filter : Bytes) :
    (restoredOpeningUnderTheFilterDomain hashes payload canonical).salt =
      (forkFilterOpening hashes payload filter).salt := rfl

end RTDB.Log.FrameCommitment
