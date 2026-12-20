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
  stream : Nat
  offset : Int
  ordinal : Nat
  recordedMicros : Int
  kind : Nat
  birth : Option ForkBirth

structure Opening where
  «meta» : Metadata
  digest : Bytes
  leaf : Bytes

/-- The sub-salt domains of `restore_open_salt` (`rtdb/restore-open-salt/v1\0`) and `fork_filter_salt`
(`rtdb/fork-filter-salt/v1\0`). -/
inductive SaltDomain where
  | restoreOpenSalt
  | forkFilterSalt
  deriving DecidableEq

/-- The keyless opening digest domains: `restore_digest` (`rtdb/restore-open/v1\0`), the refused
`rtdb/fork-filter/v1\0`, and `fork_filter_digest` (`rtdb/fork-filter/v3\0`). -/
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

def openFields (hashes : Hashes) («meta» : Metadata) (payload : Payload) : Opening :=
  ⟨«meta», hashes.hidingDigest payload.salt payload.plaintext, hashes.recordLeaf payload.salt payload.plaintext⟩

structure SealedFrame (Ciphertext : Type) where
  opening : Opening
  commit : Bytes
  ciphertext : Ciphertext

def sealFrame (hashes : Hashes) (encrypt : Payload → Ciphertext) («meta» : Metadata)
    (salt : Bytes32) (plaintext : Bytes) : SealedFrame Ciphertext :=
  let payload : Payload := ⟨salt, plaintext⟩
  let opening := openFields hashes «meta» payload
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
        let recomputed := openFields hashes frame.opening.«meta» payload
        if recomputed.digest = frame.opening.digest ∧ hashes.commitment recomputed = frame.commit ∧
            agrees frame.opening.«meta» payload.plaintext = true then
          .plaintext payload.plaintext
        else .writerFault
  else .writerFault

theorem an_honest_frame_reopens_under_its_original_signed_commitment
    (hashes : Hashes) (encrypt : Payload → Ciphertext) («meta» : Metadata) (salt : Bytes32) (plain : Bytes)
    (signedAt : Nat → Nat → Bytes → Bool) (agrees : Metadata → Bytes → Bool) (segment position : Nat)
    (signed : signedAt segment position (sealFrame hashes encrypt «meta» salt plain).commit = true)
    («matches» : agrees «meta» plain = true) :
    checkRead hashes signedAt agrees segment position (sealFrame hashes encrypt «meta» salt plain)
      (some ⟨salt, plain⟩) = .plaintext plain := by
  simp only [sealFrame] at signed
  simp only [openFields] at signed
  simp [checkRead, sealFrame, openFields, signed, «matches»]

theorem a_read_returns_content_only_after_both_commitment_checks
    (hashes : Hashes) (signedAt : Nat → Nat → Bytes → Bool) (agrees : Metadata → Bytes → Bool)
    (segment position : Nat) (frame : SealedFrame Ciphertext) (decrypted : Option Payload) (plain : Bytes)
    (read : checkRead hashes signedAt agrees segment position frame decrypted = .plaintext plain) :
    hashes.commitment frame.opening = frame.commit ∧ signedAt segment position frame.commit = true ∧
      ∃ payload, decrypted = some payload ∧ payload.plaintext = plain ∧
        (openFields hashes frame.opening.«meta» payload).digest = frame.opening.digest ∧
        hashes.commitment (openFields hashes frame.opening.«meta» payload) = frame.commit ∧
        agrees frame.opening.«meta» plain = true := by
  by_cases bound : hashes.commitment frame.opening = frame.commit ∧ signedAt segment position frame.commit = true
  · cases decrypted with
    | none => simp [checkRead, bound] at read
    | some payload =>
        let opening := openFields hashes frame.opening.«meta» payload
        by_cases privateCheck : opening.digest = frame.opening.digest ∧ hashes.commitment opening = frame.commit ∧
            agrees frame.opening.«meta» payload.plaintext = true
        · have checked : (openFields hashes frame.opening.«meta» payload).digest = frame.opening.digest ∧
              hashes.commitment (openFields hashes frame.opening.«meta» payload) = frame.commit ∧
              agrees frame.opening.«meta» payload.plaintext = true := privateCheck
          have same : payload.plaintext = plain := by simpa [checkRead, bound, checked] using read
          exact ⟨bound.1, bound.2, payload, rfl, same, checked.1, checked.2.1, same ▸ checked.2.2⟩
        · have invalid : ¬ ((openFields hashes frame.opening.«meta» payload).digest = frame.opening.digest ∧
              hashes.commitment (openFields hashes frame.opening.«meta» payload) = frame.commit ∧
              agrees frame.opening.«meta» payload.plaintext = true) := privateCheck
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
    (hashes : Hashes) (cut : BirthCut) (payload : Payload) (filter : Bytes)
    (stream : Nat) (offset : Int) (ordinal : Nat) (time : Int) (kind : Nat) :
    let birth := birthWithFilter hashes cut payload (some filter)
    let opening := openFields hashes ⟨stream, offset, ordinal, time, kind, some birth⟩ payload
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

/-- The full DbRef projection includes the placement name even though the head key omits it.
The served id function abstracts node_served_log without assuming hash injectivity. -/
abbrev ScopedDatabase := Nat × Nat × Nat × Nat

def servedAddress (servedId : Nat → Nat → Nat) (cell domain pool node : Nat) : ScopedDatabase :=
  (cell, domain, pool, servedId cell node)

/-- One newly fenced position on a frame-aware register, after the keeper fence.
The outer option refuses missing evidence. Only the exact served slot needs no frame.
The slot offset is relative to the independently supplied segment base. -/
def fencedOpening (served target : ScopedDatabase) (hashes : Hashes)
    (signedAt : Nat → Nat → Bytes → Bool) (segment base position : Nat)
    (live : Option KeeperCommits) (decoded : Option (SealedFrame Ciphertext)) : Option (Option Opening) :=
  if target = served then some none
  else decoded.bind fun frame =>
    if base ≤ position ∧ hashes.commitment frame.opening = frame.commit ∧
        plainCommit live (position - base) = some frame.commit ∧ signedAt segment position frame.commit = true
    then some (some frame.opening) else none

theorem only_bound_served_skips_opening (served target : ScopedDatabase) (hashes : Hashes)
    (signedAt : Nat → Nat → Bytes → Bool) (segment base position : Nat)
    (live : Option KeeperCommits) (decoded : Option (SealedFrame Ciphertext)) :
    fencedOpening served target hashes signedAt segment base position live decoded = some none ↔
      target = served := by
  by_cases same : target = served
  · simp [fencedOpening, same]
  · cases decoded with
    | none => simp [fencedOpening, same]
    | some frame =>
      simp only [fencedOpening, ite_eq_right same, Option.bind_some]
      split <;> simp [same]

theorem fenced_frame_requires_slot (served target : ScopedDatabase) (hashes : Hashes)
    (signedAt : Nat → Nat → Bytes → Bool) (segment base position : Nat)
    (live : Option KeeperCommits) (decoded : Option (SealedFrame Ciphertext)) (opening : Opening)
    (selected : fencedOpening served target hashes signedAt segment base position live decoded = some (some opening)) :
    target ≠ served ∧ base ≤ position ∧
      plainCommit live (position - base) = some (hashes.commitment opening) ∧
      signedAt segment position (hashes.commitment opening) = true := by
  by_cases same : target = served
  · simp [fencedOpening, same] at selected
  cases decoded with
  | none => simp [fencedOpening, same] at selected
  | some frame =>
    simp only [fencedOpening, ite_eq_right same, Option.bind_some] at selected
    split at selected
    · rename_i checks
      obtain ⟨le, digest, kept, signed⟩ := checks
      have eq : frame.opening = opening := Option.some.inj (Option.some.inj selected)
      rw [← eq, digest]
      exact ⟨same, le, kept, signed⟩
    · contradiction

theorem checked_read_opens_fenced_slot (served target : ScopedDatabase) (different : target ≠ served)
    (hashes : Hashes) (signedAt : Nat → Nat → Bytes → Bool) (agrees : Metadata → Bytes → Bool)
    (segment base position : Nat) (frame : SealedFrame Ciphertext) (decrypted : Option Payload) (plain : Bytes)
    (live : Option KeeperCommits) (le : base ≤ position)
    (kept : plainCommit live (position - base) = some frame.commit)
    (read : checkRead hashes signedAt agrees segment position frame decrypted = .plaintext plain) :
    fencedOpening served target hashes signedAt segment base position live (some frame) = some (some frame.opening) := by
  obtain ⟨digest, signed, _⟩ := a_read_returns_content_only_after_both_commitment_checks
    hashes signedAt agrees segment position frame decrypted plain read
  simp [fencedOpening, different, le, digest, kept, signed]

/-- Same physical head key, different placement. Missing bytes cannot yield a frame there. -/
theorem moved_slot_cannot_skip (servedId : Nat → Nat → Nat) (cell domain pool other node : Nat)
    (moved : other ≠ pool) (hashes : Hashes) (signedAt : Nat → Nat → Bytes → Bool) :
    fencedOpening (servedAddress servedId cell domain pool node) (servedAddress servedId cell domain other node)
      hashes signedAt 1 1 1 none (none : Option (SealedFrame Unit)) = none := by
  simp [fencedOpening, servedAddress, moved]

/-- The window comes from the fence and the read budget, independently of returned positions.
A short page only supplies a reason to fetch the endpoint separately. -/
def cutWindow (start count : Nat) (page reread : List Nat) : Option (List Nat) :=
  let expected := List.range' start (count + 1)
  if page = expected then some page
  else if page ≠ [] ∧ page.length < expected.length ∧ page = expected.take page.length ∧
      reread = [start + count] then some reread
  else none

theorem cut_window_exact (start count : Nat) (page reread used : List Nat)
    (accepted : cutWindow start count page reread = some used) :
    used = List.range' start (count + 1) ∨
      (page.length < count + 1 ∧ used = [start + count]) := by
  simp only [cutWindow] at accepted
  split at accepted
  · rename_i full
    exact Or.inl ((Option.some.inj accepted).symm.trans full)
  · split at accepted
    · rename_i short
      exact Or.inr ⟨by simpa using short.2.1, (Option.some.inj accepted).symm.trans short.2.2.2⟩
    · contradiction

theorem repeated_interior_cannot_trigger_reread :
    cutWindow 5 2 [5, 5, 7] [7] = none ∧ cutWindow 5 2 [6, 5, 7] [7] = none ∧
    cutWindow 5 2 [] [7] = none ∧ cutWindow 5 2 [5] [7] = some [7] := by decide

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
  exact ite_eq_left ⟨rfl, rfl⟩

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
    exact ite_eq_right bound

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
    exact ite_eq_right bound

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

/-! RESTORE-OPEN: a `Record::Restored` control record opens keylessly through `FrameHeader.restore_digest`
(`frame_header.rs` `RestoredControlFields`, `RestoredRecordOpening`; `log_entry.rs` `restored_control_fields`,
`agrees_with_header`; `record_protection.rs` `LogRecordProtection::{open_payload, puncture}`;
`reclaim.rs`/`placed.rs` `ReplicaFrame::is_restore`, `Clip::excludes_from_puncture`). -/

/-- `RestoredControlFields`: `{marker, cap, cap_time, previous_marker, restore_time}`; u64 and i64 words as `Int`. -/
structure RestoredFields where
  marker : Int
  cap : Int
  capTime : Option Int
  previous : Option Int
  restoreTime : Option Int
  deriving DecidableEq

/-- `RestoredControlFields::valid`. -/
def RestoredFields.valid (fields : RestoredFields) : Bool :=
  decide (0 < fields.marker) && decide (fields.cap < fields.marker) &&
    (decide (0 < fields.cap) || (fields.capTime.isNone && fields.restoreTime.isNone)) &&
    (match fields.previous with
      | none => true
      | some previous => decide (0 < previous) && decide (previous < fields.marker)) &&
    decide (fields.restoreTime = fields.capTime)

/-- The canonical encoding at the granularity `take` reads it: a one-byte tag (the version, or an option's
presence flag) or a fixed-width big-endian word. -/
inductive Token where
  | tag (value : Nat)
  | word (value : Int)
  deriving DecidableEq

def encodeOption : Option Int → List Token
  | none => [.tag 0]
  | some value => [.tag 1, .word value]

/-- `encode_canonical` of valid fields (version 1). -/
def encodeCanonical (fields : RestoredFields) : List Token :=
  [.tag 1, .word fields.marker, .word fields.cap] ++ encodeOption fields.capTime ++
    encodeOption fields.previous ++ encodeOption fields.restoreTime

/-- `decode_canonical`: the version tag, two words, three presence-tagged options, nothing after them (`cursor`
must be empty), and `valid`. Each arm is one sequence of `take` calls the Rust decoder accepts. -/
def decodeCanonical : List Token → Option RestoredFields
  | [.tag 1, .word m, .word c, .tag 0, .tag 0, .tag 0] =>
    if RestoredFields.valid ⟨m, c, none, none, none⟩ then some ⟨m, c, none, none, none⟩ else none
  | [.tag 1, .word m, .word c, .tag 1, .word t, .tag 0, .tag 0] =>
    if RestoredFields.valid ⟨m, c, (some t), none, none⟩ then some ⟨m, c, (some t), none, none⟩ else none
  | [.tag 1, .word m, .word c, .tag 0, .tag 1, .word q, .tag 0] =>
    if RestoredFields.valid ⟨m, c, none, (some q), none⟩ then some ⟨m, c, none, (some q), none⟩ else none
  | [.tag 1, .word m, .word c, .tag 0, .tag 0, .tag 1, .word r] =>
    if RestoredFields.valid ⟨m, c, none, none, (some r)⟩ then some ⟨m, c, none, none, (some r)⟩ else none
  | [.tag 1, .word m, .word c, .tag 1, .word t, .tag 1, .word q, .tag 0] =>
    if RestoredFields.valid ⟨m, c, (some t), (some q), none⟩ then some ⟨m, c, (some t), (some q), none⟩ else none
  | [.tag 1, .word m, .word c, .tag 1, .word t, .tag 0, .tag 1, .word r] =>
    if RestoredFields.valid ⟨m, c, (some t), none, (some r)⟩ then some ⟨m, c, (some t), none, (some r)⟩ else none
  | [.tag 1, .word m, .word c, .tag 0, .tag 1, .word q, .tag 1, .word r] =>
    if RestoredFields.valid ⟨m, c, none, (some q), (some r)⟩ then some ⟨m, c, none, (some q), (some r)⟩ else none
  | [.tag 1, .word m, .word c, .tag 1, .word t, .tag 1, .word q, .tag 1, .word r] =>
    if RestoredFields.valid ⟨m, c, (some t), (some q), (some r)⟩ then some ⟨m, c, (some t), (some q), (some r)⟩ else none
  | _ => none

theorem decoding_the_canonical_encoding_of_valid_fields_returns_them
    (fields : RestoredFields) (valid : fields.valid = true) :
    decodeCanonical (encodeCanonical fields) = some fields := by
  cases fields with
  | mk marker cap capTime previous restoreTime =>
    cases capTime <;> cases previous <;> cases restoreTime <;>
      simp [encodeCanonical, encodeOption, decodeCanonical, valid]

/-- `canonical(4)` is closed: whatever decodes is exactly the canonical encoding of valid fields, with no extra
or trailing token. -/
theorem a_decoded_restore_plaintext_is_exactly_its_canonical_encoding
    {tokens : List Token} {fields : RestoredFields} (decoded : decodeCanonical tokens = some fields) :
    encodeCanonical fields = tokens ∧ fields.valid = true := by
  unfold decodeCanonical at decoded
  split at decoded
  all_goals first
    | (cases decoded)
    | (split at decoded
       · cases decoded
         subst_vars
         exact ⟨rfl, by assumption⟩
       · cases decoded)

theorem the_canonical_encoding_is_injective {fields other : RestoredFields}
    (valid : fields.valid = true) (otherValid : other.valid = true)
    (same : encodeCanonical fields = encodeCanonical other) : fields = other := by
  have left := decoding_the_canonical_encoding_of_valid_fields_returns_them fields valid
  have right := decoding_the_canonical_encoding_of_valid_fields_returns_them other otherValid
  rw [same, right] at left
  exact (Option.some.inj left).symm

theorem trailing_tokens_never_decode (fields : RestoredFields) (extra : Token) (rest : List Token) :
    decodeCanonical (encodeCanonical fields ++ extra :: rest) = none := by
  cases decoding : decodeCanonical (encodeCanonical fields ++ extra :: rest) with
  | none => rfl
  | some decodedFields =>
    have canonical := (a_decoded_restore_plaintext_is_exactly_its_canonical_encoding decoding).1
    cases decodedFields with
    | mk marker cap capTime previous restoreTime =>
      cases fields with
      | mk marker' cap' capTime' previous' restoreTime' =>
        cases capTime <;> cases previous <;> cases restoreTime <;>
          cases capTime' <;> cases previous' <;> cases restoreTime' <;>
          simp [encodeCanonical, encodeOption] at canonical

/-- The serialized bytes of a canonical token list; `Layout` is the fixed-width premise on that layout. -/
structure Layout where
  serialize : List Token → Bytes
  injective : ∀ left right, serialize left = serialize right → left = right

/-- `restore_digest(salt_r, fields) = H("rtdb/restore-open/v1\0" || salt_r || canonical(fields))`. -/
def restoreFieldsDigest (hashes : Hashes) (layout : Layout) (saltR : Bytes32) (fields : RestoredFields) : Bytes32 :=
  hashes.restoreDigest saltR (layout.serialize (encodeCanonical fields))

/-- A verified opening determines its control fields uniquely: two valid openings with the header's digest open
the same `{marker, cap, previous_marker, restore_time}`. -/
theorem a_verified_restore_opening_determines_its_fields
    {hashes : Hashes} (separated : Separated hashes) (layout : Layout) {saltR saltR' : Bytes32}
    {fields other : RestoredFields} (valid : fields.valid = true) (otherValid : other.valid = true)
    (same : restoreFieldsDigest hashes layout saltR fields = restoreFieldsDigest hashes layout saltR' other) :
    saltR = saltR' ∧ fields = other := by
  have parts := separated.domainDigest_injective .restoreOpen .restoreOpen saltR saltR'
    (layout.serialize (encodeCanonical fields)) (layout.serialize (encodeCanonical other)) same
  exact ⟨parts.2.1, the_canonical_encoding_is_injective valid otherValid (layout.injective _ _ parts.2.2)⟩

/-- `restore_cap_time_micros`: the scoped restore's recorded cut time, else the awake cap time unless it is
`i64::MIN`. `Heads` (`MultiDatabase::restore_cap_time`) and `restored_control_fields` call this one function. -/
def restoreCapTime (minimum capMicros : Int) (scopeCutTime : Option (Option Int)) : Option Int :=
  match scopeCutTime with
  | some cutTime => cutTime
  | none => if capMicros = minimum then none else some capMicros

/-- `restored_control_fields`: a cap at position 0 has no time; otherwise both times are `restoreCapTime`. -/
def restoredControlFields (minimum : Int) (marker capPosition capMicros : Int)
    (scopeCutTime : Option (Option Int)) (previous : Option Int) : RestoredFields :=
  let time := if capPosition = 0 then none else restoreCapTime minimum capMicros scopeCutTime
  ⟨marker, capPosition, time, previous, time⟩

theorem the_opened_restore_time_is_the_heads_cap_time (minimum marker capPosition capMicros : Int)
    (scopeCutTime : Option (Option Int)) (previous : Option Int) (positioned : capPosition ≠ 0) :
    (restoredControlFields minimum marker capPosition capMicros scopeCutTime previous).restoreTime =
        restoreCapTime minimum capMicros scopeCutTime ∧
      (restoredControlFields minimum marker capPosition capMicros scopeCutTime previous).capTime =
        restoreCapTime minimum capMicros scopeCutTime := by
  simp [restoredControlFields, positioned]

inductive RecordKind where
  | restored
  | other
  deriving DecidableEq

/-- `agrees_with_header` on a continuing header: a `Restored` record agrees only when the header's digest is the
one recomputed from the decrypted entry; any other record agrees only without a restore digest. -/
def restoreAgrees (kind : RecordKind) (headerDigest : Option Bytes32) (recomputed : Bytes32) : Bool :=
  match kind with
  | .restored => decide (headerDigest = some recomputed)
  | .other => headerDigest.isNone

/-- `open_payload` releases a record only when it agrees, and otherwise faults the writer
(`rtdb.log/plain-commitment`). -/
inductive OpenAnswer where
  | released (kind : RecordKind)
  | writerFault

def openPayload (kind : RecordKind) (headerDigest : Option Bytes32) (recomputed : Bytes32) : OpenAnswer :=
  if restoreAgrees kind headerDigest recomputed then .released kind else .writerFault

theorem a_released_restore_record_carries_the_recomputed_digest {kind : RecordKind}
    {headerDigest : Option Bytes32} {recomputed : Bytes32}
    (released : openPayload kind headerDigest recomputed = .released .restored) :
    kind = .restored ∧ headerDigest = some recomputed := by
  unfold openPayload at released
  by_cases agrees : restoreAgrees kind headerDigest recomputed = true
  · rw [ite_eq_left agrees] at released
    cases released
    have recomputedDigest : decide (headerDigest = some recomputed) = true := agrees
    exact ⟨rfl, of_decide_eq_true recomputedDigest⟩
  · rw [ite_eq_right agrees] at released
    cases released

theorem a_mismatched_restore_digest_is_a_writer_fault {headerDigest : Option Bytes32} {recomputed : Bytes32}
    (mismatch : headerDigest ≠ some recomputed) :
    openPayload .restored headerDigest recomputed = .writerFault := by
  have refused : restoreAgrees .restored headerDigest recomputed = false := by
    simp [restoreAgrees, mismatch]
  simp [openPayload, refused]

theorem another_record_with_a_restore_digest_is_a_writer_fault (digest recomputed : Bytes32) :
    openPayload .other (some digest) recomputed = .writerFault := rfl

/-- `LogRecordProtection::puncture`: with a restore digest it opens the frame and skips only a decoded
`Restored` record (or one already punctured); a frame whose open fails otherwise is still punctured. -/
def keyPunctured (hasRestoreDigest : Bool) (opened : Option (Option RecordKind)) : Bool :=
  if hasRestoreDigest then
    match opened with
    | some none => false
    | some (some .restored) => false
    | some (some .other) => true
    | none => true
  else true

/-- `puncture_segment_records`: a frame the clip marks as a restore (`ReplicaFrame::is_restore`, taken from the
decoded record) is never handed to `puncture_frame`. -/
def segmentPunctures (excluded : RecordKind → Bool) (kind : RecordKind) : Bool :=
  !excluded kind

def isRestore : RecordKind → Bool
  | .restored => true
  | .other => false

theorem a_restored_record_is_never_punctured (hasRestoreDigest : Bool) :
    segmentPunctures isRestore .restored = false ∧
      (hasRestoreDigest = true → keyPunctured hasRestoreDigest (some (some .restored)) = false) := by
  refine ⟨rfl, ?_⟩
  intro digest
  simp [keyPunctured, digest]

theorem a_non_restored_frame_carrying_a_restore_digest_is_still_punctured (hasRestoreDigest : Bool) :
    keyPunctured hasRestoreDigest (some (some .other)) = true ∧ keyPunctured hasRestoreDigest none = true := by
  cases hasRestoreDigest <;> exact ⟨rfl, rfl⟩

/-! Mutation controls: each mutant breaks a law above. -/

/-- A decoder that ignores trailing tokens after the three options. -/
def decodeIgnoringTrailing (tokens : List Token) : Option RestoredFields :=
  match tokens with
  | .tag 1 :: .word m :: .word c :: .tag 0 :: .tag 0 :: .tag 0 :: _ =>
    if RestoredFields.valid ⟨m, c, none, none, none⟩ then some ⟨m, c, none, none, none⟩ else none
  | _ => decodeCanonical tokens

theorem ignoring_trailing_bytes_accepts_a_non_canonical_plaintext :
    decodeIgnoringTrailing [.tag 1, .word 1, .word 0, .tag 0, .tag 0, .tag 0, .tag 7] = some ⟨1, 0, none, none, none⟩ ∧
      encodeCanonical ⟨1, 0, none, none, none⟩ ≠ [.tag 1, .word 1, .word 0, .tag 0, .tag 0, .tag 0, .tag 7] := by
  decide

/-- Skipping the recomputation releases a record whose header digest names other fields. -/
def restoreAgreesWithoutRecomputing (kind : RecordKind) (headerDigest : Option Bytes32) : Bool :=
  match kind with
  | .restored => headerDigest.isSome
  | .other => headerDigest.isNone

theorem skipping_the_recomputation_admits_a_mismatched_digest (digest recomputed : Bytes32)
    (differs : digest ≠ recomputed) :
    restoreAgreesWithoutRecomputing .restored (some digest) = true ∧
      restoreAgrees .restored (some digest) recomputed = false := by
  refine ⟨rfl, ?_⟩
  simp [restoreAgrees, differs]

/-- Keying the exemption on the header's restore digest alone skips a non-`Restored` frame carrying one. -/
def keyPuncturedByDigest (hasRestoreDigest : Bool) (_opened : Option (Option RecordKind)) : Bool :=
  !hasRestoreDigest

theorem keying_the_exemption_on_the_digest_spares_a_non_restored_frame :
    keyPuncturedByDigest true (some (some .other)) = false ∧ keyPunctured true (some (some .other)) = true :=
  ⟨rfl, rfl⟩

theorem puncturing_every_segment_frame_punctures_a_restored_record :
    segmentPunctures (fun _ => false) .restored = true ∧ segmentPunctures isRestore .restored = false :=
  ⟨rfl, rfl⟩

end RTDB.Log.FrameCommitment
