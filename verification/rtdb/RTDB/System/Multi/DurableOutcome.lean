import RTDB.Core.Resolve

set_option autoImplicit false

namespace RTDB.System.Multi.DurableOutcome

open RTDB.Core.Resolve

variable {A : Type}

/- Passive projections of tx/proto/outcome.proto after leaf decoding.
   A denotes the recorded adapter payload without its redundant head.
   The scope of this path is direct Submit (including its frameless firing
   refusal). It excludes validation, unrecorded answers and owner shares.
   Request is the symbolic opening of the canonical comparison input.
   The receipt key denotes the scoped ledger identity under the same
   correspondence as Retained.Slot, never a recovery of principal bytes
   by inversion. Anchor and namespace are separate from that identity. -/
abbrev Bytes := List UInt8
abbrev LedgerKey := Option Core.Digest × Bytes × Option Core.Time

def ledgerKey (k : Retained.Slot) : LedgerKey := (k.principal, k.ticket, k.horizon)

/-- After the envelope boundary is located, the position check is a
    separate operation. AlignedRecordFacts installs neither operation. -/
structure Facts where
  openingLength : Bytes → Option Nat
  validate : Bytes → Nat → Option Unit

def aligned : Facts := ⟨fun _ => none, fun _ _ => none⟩

def Facts.Splits (facts : Facts) (ext : Option Bytes) : Prop :=
  ext.all (fun bs => facts.openingLength bs == some bs.length) = true

def Facts.Valid (facts : Facts) (ext : Option Bytes) (pos : Nat) : Prop :=
  ext.all (fun bs => (facts.validate bs pos).isSome) = true

instance (facts : Facts) (ext : Option Bytes) : Decidable (facts.Splits ext) := by
  unfold Facts.Splits
  infer_instance

instance (facts : Facts) (ext : Option Bytes) (pos : Nat) : Decidable (facts.Valid ext pos) := by
  unfold Facts.Valid
  infer_instance

/-- Only the observations available from an opened comparable row.
    The caller supplies the selected slot, including its anchor. -/
structure Body (A : Type) where
  slot : Retained.Slot
  pos : Nat
  time : Core.Time
  fingerprint : Core.Digest
  decision : Retained.Decision A
  extension : Option Bytes
  publicationIntent : Option Core.Digest

def Body.ofTx (tx : Retained.Tx A) (fp : Core.Digest) (ext : Option Bytes)
    (intent : Option Core.Digest) : Body A :=
  ⟨tx.request.slot, tx.pos, tx.time, fp, tx.decision, ext, intent⟩

def Body.compare (b : Body A) (wanted : Core.Digest) : Bool := decide (b.fingerprint = wanted)

def Body.retry (b : Body A) (wanted : Core.Digest) : Retained.Observation A :=
  if b.compare wanted then .original b.pos b.decision else .conflict

/-- Adapter projection of a decoded native outcome. Otherwise belongs
    to native guarded writes. Its failed indices are ordered. -/
inductive Native where
  | thenArm
  | otherwiseArm (failed : List Nat)
  | refused
  | retired
  | plainRefusal (code : Nat) (details : Bytes)

inductive Evidence (A : Type) where
  | applied (answer : A)
  | refused (cause : A)

def native : Retained.Decision A → Native
  | .applied _ => .thenArm
  | .refused _ => .refused
  | .sourcesRetired => .retired

def evidence : Retained.Decision A → Option (Evidence A)
  | .applied a => some (.applied a)
  | .refused a => some (.refused a)
  | .sourcesRetired => none

/-- At this projection a recorded refusal has already passed the definite
    error and recorded_refusal code checks. A bare Then cannot supply a
    missing applied answer. Only the specific retired error is frameless. -/
def project : Native → Option (Evidence A) → Option (Retained.Decision A)
  | .thenArm, some (.applied a) => some (.applied a)
  | .refused, some (.refused a) => some (.refused a)
  | .retired, none => some .sourcesRetired
  | _, _ => none

theorem project_recorded (d : Retained.Decision A) :
    project (native d) (evidence d) = some d := by cases d <;> rfl

/-- Required scalar fields are optional on the message. Database identity
    is fixed by the selected lineage. Replay flag is required even though
    same_recorded_decision ignores its value. -/
structure Receipt (A : Type) where
  key : Option LedgerKey
  pos : Option Nat
  time : Option Core.Time
  outcome : Option Native
  replayed : Option Bool
  adapter : Option (Evidence A)

def receipt (tx : Retained.Tx A) (embedded : Option (Evidence A)) : Receipt A :=
  ⟨some (ledgerKey tx.request.slot), some tx.pos, some tx.time,
    some (native tx.decision), some false, embedded⟩

structure Frame (A : Type) where
  observed : Core.Time
  pos : Nat
  time : Core.Time
  answer : Evidence A

/-- TxBatch projection. The unit list is the typed opening of the
    ordered attachment names. Effects and census time are outside the
    retry projection. No StoredReceipt or selected result is supplied. -/
structure RecordFields (A : Type) where
  request : Option Retained.Request
  admittedAt : Option Core.Time
  fingerprint : Option Core.Digest
  receiptNamespace : Option Core.Digest
  receipt : Option (Receipt A)
  frame : Option (Frame A)
  units : List Core.Digest
  extension : Option Bytes

def encodeRecord (tx : Retained.Tx A) (fp : Core.Digest) (ext : Option Bytes) : RecordFields A :=
  ⟨some tx.request, some tx.admittedAt, some fp, tx.request.slot.namespace,
    some (receipt tx none),
    (evidence tx.decision).map (fun a => ⟨tx.admittedAt, tx.pos, tx.time, a⟩),
    tx.units, ext⟩

/-- A refused frame contributes a cause, without an applied head.
    Its recorded position comes from the enclosing receipt. -/
def Frame.headMatches (f : Frame A) (pos : Nat) : Bool :=
  match f.answer with
  | .applied _ => decide (f.pos = pos)
  | .refused _ => true

def frameDecision (n : Native) (sample : Core.Time) (pos : Nat) (time : Core.Time) :
    Option (Frame A) → Option (Retained.Decision A)
  | none => if sample ≤ time then project n none else none
  | some f =>
    if f.observed = sample ∧ f.headMatches pos = true ∧ f.time = time then project n (some f.answer)
    else none

/-- Includes scope matching for adoption. Raw TransactionRecord.decode
    alone does not establish namespace or fingerprint correspondence. -/
def decodeRecord (facts : Facts) (w : RecordFields A) :
    Option (Retained.Tx A × Core.Digest × Option Bytes) :=
  match w.request, w.admittedAt, w.fingerprint, w.receipt with
  | some q, some sample, some fp, some ⟨some k, some p, some t, some n, some _, none⟩ =>
    if facts.Splits w.extension ∧ k = ledgerKey q.slot ∧ w.receiptNamespace = q.slot.namespace then
      (frameDecision n sample p t w.frame).map fun d =>
        (⟨q, p, t, d, w.units, sample⟩, fp, w.extension)
    else none
  | _, _, _, _ => none

theorem record_roundtrip (tx : Retained.Tx A) (fp : Core.Digest) (ext : Option Bytes)
    (facts : Facts) (split : facts.Splits ext) (ordered : tx.admittedAt ≤ tx.time) :
    decodeRecord facts (encodeRecord tx fp ext) = some (tx, fp, ext) := by
  cases tx with
  | mk q p t d units sample =>
    change sample ≤ t at ordered
    cases d <;> simp [decodeRecord, encodeRecord, receipt, frameDecision, evidence, native,
      project, Frame.headMatches, split, ordered]

theorem aligned_record (tx : Retained.Tx A) (fp : Core.Digest) (ordered : tx.admittedAt ≤ tx.time) :
    decodeRecord aligned (encodeRecord tx fp none) = some (tx, fp, none) :=
  record_roundtrip tx fp none aligned rfl ordered

/-- StoredReceipt has no canonical request, sample, frame, units or anchor.
    Here intent is the output of retained_publication_intent when applicable. -/
structure Stored (A : Type) where
  receipt : Option (Receipt A)
  fingerprint : Option Core.Digest
  receiptNamespace : Option Core.Digest
  publicationIntent : Option Core.Digest
  extension : Option Bytes

def encodeStored (tx : Retained.Tx A) (fp : Core.Digest) (ext : Option Bytes)
    (intent : Option Core.Digest) : Stored A :=
  ⟨some (receipt tx (evidence tx.decision)), some fp, tx.request.slot.namespace, intent, ext⟩

/-- StoredReceipt.decode followed by direct-answer find_receipt_at.
    The row event supplies position and time independently. Origin,
    visibility, undo, retention and current authority are separate gates. -/
def readStored (facts : Facts) (slot : Retained.Slot) (pos : Nat) (time : Core.Time)
    (w : Stored A) : Option (Body A) :=
  match w.fingerprint, w.receipt with
  | some fp, some ⟨some k, some p, some t, some n, some _, a⟩ =>
    if facts.Splits w.extension ∧ facts.Valid w.extension p ∧ k = ledgerKey slot ∧
        w.receiptNamespace = slot.namespace ∧ p = pos ∧ t = time then
      (project n a).map fun d => ⟨slot, p, t, fp, d, w.extension, w.publicationIntent⟩
    else none
  | _, _ => none

theorem stored_roundtrip (tx : Retained.Tx A) (fp : Core.Digest) (ext : Option Bytes)
    (intent : Option Core.Digest) (facts : Facts) (split : facts.Splits ext)
    (valid : facts.Valid ext tx.pos) :
    readStored facts tx.request.slot tx.pos tx.time (encodeStored tx fp ext intent) =
      some (Body.ofTx tx fp ext intent) := by
  simp [readStored, encodeStored, receipt, split, valid, project_recorded, Body.ofTx]

/-- The selected record is the only transaction input to row staging.
    No publication intent is needed for ordinary Submit. -/
def stage (facts : Facts) (w : RecordFields A) : Option (Stored A) :=
  (decodeRecord facts w).map fun (tx, fp, ext) => encodeStored tx fp ext none

def recover (facts : Facts) (slot : Retained.Slot) (pos : Nat) (time : Core.Time)
    (w : RecordFields A) : Option (Body A) :=
  (stage facts w).bind (readStored facts slot pos time)

theorem recover_record (tx : Retained.Tx A) (fp : Core.Digest) (ext : Option Bytes)
    (facts : Facts) (split : facts.Splits ext) (valid : facts.Valid ext tx.pos)
    (ordered : tx.admittedAt ≤ tx.time) :
    recover facts tx.request.slot tx.pos tx.time (encodeRecord tx fp ext) =
      some (Body.ofTx tx fp ext none) := by
  unfold recover stage
  rw [record_roundtrip tx fp ext facts split ordered]
  exact stored_roundtrip tx fp ext none facts split valid

/-- Only the pair compared at this slot needs agreement. In particular
    matching the original needs no separation premise at all. -/
theorem retry_agrees (tx : Retained.Tx A) (fp wanted : Core.Digest) (q : Retained.Request)
    (ordered : tx.admittedAt ≤ tx.time) (pair : fp = wanted ↔ q = tx.request) :
    (recover aligned tx.request.slot tx.pos tx.time (encodeRecord tx fp none)).map
      (fun b => b.retry wanted) = some (Retained.compareBody (.retry q) tx) := by
  rw [recover_record tx fp none aligned rfl rfl ordered]
  simp [Body.retry, Body.compare, Body.ofTx, Retained.compareBody, pair]

theorem exact_retry (tx : Retained.Tx A) (fp : Core.Digest) (ordered : tx.admittedAt ≤ tx.time) :
    (recover aligned tx.request.slot tx.pos tx.time (encodeRecord tx fp none)).map
      (fun b => b.retry fp) = some (.original tx.pos tx.decision) := by
  rw [retry_agrees tx fp fp tx.request ordered (iff_of_true rfl rfl)]
  simp [Retained.compareBody]

/-- A different well-sized field passes the same structural checks.
    This is why verified ownership and producer binding cannot be
    replaced by successful parsing. -/
theorem substituted_fingerprint (tx : Retained.Tx A) (fp other : Core.Digest)
    (ordered : tx.admittedAt ≤ tx.time) (different : other ≠ fp) :
    (recover aligned tx.request.slot tx.pos tx.time
      { encodeRecord tx fp none with fingerprint := some other }).map
        (fun b => b.retry fp) = some .conflict := by
  change (recover aligned tx.request.slot tx.pos tx.time (encodeRecord tx other none)).map
    (fun b => b.retry fp) = some .conflict
  rw [recover_record tx other none aligned rfl rfl ordered]
  simp [Body.retry, Body.compare, Body.ofTx, different]

theorem missing_fingerprint (facts : Facts) (slot : Retained.Slot) (p : Nat) (t : Core.Time)
    (w : Stored A) : readStored facts slot p t { w with fingerprint := none } = none := by
  cases w with
  | mk r fp ns intent ext => cases r <;> rfl

theorem missing_request (facts : Facts) (w : RecordFields A) :
    decodeRecord facts { w with request := none } = none := by
  simp [decodeRecord]

theorem missing_frame (tx : Retained.Tx A) (fp : Core.Digest)
    (framed : tx.decision ≠ .sourcesRetired) :
    decodeRecord aligned { encodeRecord tx fp none with frame := none } = none := by
  cases hd : tx.decision with
  | sourcesRetired => exact False.elim (framed hd)
  | applied a | refused a =>
    by_cases h : tx.admittedAt ≤ tx.time <;>
      simp [decodeRecord, encodeRecord, receipt, hd, native, frameDecision, project, h]

theorem contradictory (a : A) :
    project .thenArm (some (.refused a)) = none ∧
    project .refused (some (.applied a)) = none ∧
    project (.otherwiseArm []) (some (.applied a)) = none := ⟨rfl, rfl, rfl⟩

theorem wrong_event (tx : Retained.Tx A) (fp : Core.Digest) (p : Nat) (t : Core.Time)
    (wrong : tx.pos ≠ p ∨ tx.time ≠ t) :
    readStored aligned tx.request.slot p t (encodeStored tx fp none none) = none := by
  rcases wrong with h | h <;> simp [readStored, encodeStored, receipt, h]

theorem wrong_identity (tx : Retained.Tx A) (fp : Core.Digest) (k : Retained.Slot)
    (wrong : ledgerKey tx.request.slot ≠ ledgerKey k ∨ tx.request.slot.namespace ≠ k.namespace) :
    readStored aligned k tx.pos tx.time (encodeStored tx fp none none) = none := by
  rcases wrong with h | h <;> simp [readStored, encodeStored, receipt, h]

theorem unsupported (tx : Retained.Tx A) (fp : Core.Digest) (bs : Bytes) :
    decodeRecord aligned (encodeRecord tx fp (some bs)) = none ∧
    readStored aligned tx.request.slot tx.pos tx.time (encodeStored tx fp (some bs) none) = none := by
  simp [decodeRecord, encodeRecord, readStored, encodeStored, receipt, Facts.Splits, aligned]

theorem split_without_validation (tx : Retained.Tx A) (fp : Core.Digest) (facts : Facts)
    (bs : Bytes) (split : facts.Splits (some bs)) (wrong : ¬facts.Valid (some bs) tx.pos)
    (ordered : tx.admittedAt ≤ tx.time) :
    decodeRecord facts (encodeRecord tx fp (some bs)) = some (tx, fp, some bs) ∧
    recover facts tx.request.slot tx.pos tx.time (encodeRecord tx fp (some bs)) = none := by
  have opened := record_roundtrip tx fp (some bs) facts split ordered
  refine ⟨opened, ?_⟩
  simp [recover, stage, opened, readStored, encodeStored, receipt, wrong]

/-- The comparison part of adapter_resolve/replay.rs check_typed_identity
    on aligned Submit after successful scope and canonical opening. The
    comparison function is defined on this supported domain. In particular
    this gate is not run on a plain session-intent transaction. -/
def checkIdentity (orderedFingerprint : Retained.Request → Core.Digest)
    (w : RecordFields A) : Option (Retained.Tx A) :=
  match decodeRecord aligned w with
  | some (tx, fp, none) =>
    if tx.request.slot.namespace = none ∧ orderedFingerprint tx.request = fp then some tx
    else none
  | _ => none

theorem checked_binding (orderedFingerprint : Retained.Request → Core.Digest)
    (w : RecordFields A) (tx : Retained.Tx A) (accepted : checkIdentity orderedFingerprint w = some tx) :
    tx.request.slot.namespace = none ∧
    decodeRecord aligned w = some (tx, orderedFingerprint tx.request, none) := by
  revert accepted
  unfold checkIdentity
  cases h : decodeRecord aligned w with
  | none => simp
  | some result =>
    obtain ⟨record, fp, ext⟩ := result
    cases ext with
    | some bs => simp
    | none =>
      change (if record.request.slot.namespace = none ∧ orderedFingerprint record.request = fp
        then some record else none) = some tx → _
      split
      · rename_i good
        intro same
        have eq := Option.some.inj same
        subst tx
        exact ⟨good.1, by rw [good.2]⟩
      · intro impossible
        cases impossible

theorem checked_recovery (orderedFingerprint : Retained.Request → Core.Digest)
    (w : RecordFields A) (tx : Retained.Tx A) (accepted : checkIdentity orderedFingerprint w = some tx) :
    recover aligned tx.request.slot tx.pos tx.time w =
      some (Body.ofTx tx (orderedFingerprint tx.request) none none) := by
  unfold recover stage
  rw [(checked_binding orderedFingerprint w tx accepted).2]
  exact stored_roundtrip tx _ none none aligned rfl rfl

theorem identity_on_record (orderedFingerprint : Retained.Request → Core.Digest)
    (tx : Retained.Tx A) (fp : Core.Digest) (ordered : tx.admittedAt ≤ tx.time) :
    checkIdentity orderedFingerprint (encodeRecord tx fp none) =
      if tx.request.slot.namespace = none ∧ orderedFingerprint tx.request = fp then some tx else none := by
  unfold checkIdentity
  rw [aligned_record tx fp ordered]

theorem mismatch_stops_adoption (orderedFingerprint : Retained.Request → Core.Digest)
    (tx : Retained.Tx A) (fp : Core.Digest) (ordered : tx.admittedAt ≤ tx.time)
    (wrong : orderedFingerprint tx.request ≠ fp) :
    checkIdentity orderedFingerprint (encodeRecord tx fp none) = none := by
  rw [identity_on_record orderedFingerprint tx fp ordered]
  simp [wrong]

/-- Plain guarded writes have no submit frame. The refusal pair is the
    normalized code and detail payload after the recorded-refusal leaf
    codec, excluding the special firing refusal. -/
inductive Plain where
  | thenArm
  | otherwiseArm (failed : List Nat)
  | refused (code : Nat) (details : Bytes)

def Plain.decision : Plain → Retained.Decision Plain
  | .thenArm => .applied .thenArm
  | .otherwiseArm failed => .applied (.otherwiseArm failed)
  | .refused c details => .refused (.refused c details)

def Plain.outcome : Plain → Native
  | .thenArm => .thenArm
  | .otherwiseArm failed => .otherwiseArm failed
  | .refused c details => .plainRefusal c details

def plainAnswer : Native → Option Plain
  | .thenArm => some .thenArm
  | .otherwiseArm failed => some (.otherwiseArm failed)
  | .plainRefusal c details => some (.refused c details)
  | .refused | .retired => none

theorem plain_answer (a : Plain) : plainAnswer a.outcome = some a := by cases a <;> rfl

def plainReceipt (tx : Retained.Tx Plain) (answer : Plain) : Receipt Plain :=
  { receipt tx none with outcome := some answer.outcome }

def encodePlainRecord (tx : Retained.Tx Plain) (answer : Plain) (fp : Core.Digest)
    (ext : Option Bytes) : RecordFields Plain :=
  ⟨some tx.request, some tx.admittedAt, some fp, tx.request.slot.namespace,
    some (plainReceipt tx answer), none, tx.units, ext⟩

def decodePlainRecord (facts : Facts) (w : RecordFields Plain) :
    Option (Retained.Tx Plain × Core.Digest × Option Bytes) :=
  match w.request, w.admittedAt, w.fingerprint, w.receipt, w.frame with
  | some q, some sample, some fp, some ⟨some k, some p, some t, some n, some _, none⟩, none =>
    if facts.Splits w.extension ∧ k = ledgerKey q.slot ∧ w.receiptNamespace = q.slot.namespace ∧
        sample ≤ t then
      (plainAnswer n).map fun a => (⟨q, p, t, a.decision, w.units, sample⟩, fp, w.extension)
    else none
  | _, _, _, _, _ => none

def encodePlainStored (tx : Retained.Tx Plain) (answer : Plain) (fp : Core.Digest)
    (ext : Option Bytes) : Stored Plain :=
  ⟨some (plainReceipt tx answer), some fp, tx.request.slot.namespace, none, ext⟩

/-- No direct adapter event check on this path. The basis in the body
    is the source of the recorded position even when staged elsewhere. -/
def readPlainStored (facts : Facts) (slot : Retained.Slot) (w : Stored Plain) :
    Option (Body Plain) :=
  match w.fingerprint, w.receipt with
  | some fp, some ⟨some k, some p, some t, some n, some _, none⟩ =>
    if facts.Splits w.extension ∧ facts.Valid w.extension p ∧ k = ledgerKey slot ∧
        w.receiptNamespace = slot.namespace then
      (plainAnswer n).map fun a => ⟨slot, p, t, fp, a.decision, w.extension, w.publicationIntent⟩
    else none
  | _, _ => none

theorem plain_record (tx : Retained.Tx Plain) (answer : Plain) (fp : Core.Digest)
    (matchesAnswer : tx.decision = answer.decision) (ordered : tx.admittedAt ≤ tx.time) :
    decodePlainRecord aligned (encodePlainRecord tx answer fp none) = some (tx, fp, none) := by
  simp [decodePlainRecord, encodePlainRecord, plainReceipt, receipt, Facts.Splits, ordered,
    plain_answer, ← matchesAnswer]

theorem plain_stored (tx : Retained.Tx Plain) (answer : Plain) (fp : Core.Digest)
    (matchesAnswer : tx.decision = answer.decision) :
    readPlainStored aligned tx.request.slot (encodePlainStored tx answer fp none) =
      some (Body.ofTx tx fp none none) := by
  simp [readPlainStored, encodePlainStored, plainReceipt, receipt, Facts.Splits, Facts.Valid,
    plain_answer, ← matchesAnswer, Body.ofTx]

/-- Every plain answer, including a failed guard vector or a definite
    refusal, can be staged using only the decoded decision. -/
def plainStage (w : RecordFields Plain) : Option (Stored Plain) := do
  let (tx, fp, ext) ← decodePlainRecord aligned w
  match tx.decision with
  | .applied a | .refused a => some (encodePlainStored tx a fp ext)
  | .sourcesRetired => none

theorem plain_staged (tx : Retained.Tx Plain) (answer : Plain) (fp : Core.Digest)
    (matchesAnswer : tx.decision = answer.decision) (ordered : tx.admittedAt ≤ tx.time) :
    plainStage (encodePlainRecord tx answer fp none) = some (encodePlainStored tx answer fp none) := by
  unfold plainStage
  rw [plain_record tx answer fp matchesAnswer ordered]
  cases answer <;> simp [matchesAnswer, Plain.decision]

theorem plain_recovered (tx : Retained.Tx Plain) (answer : Plain) (fp : Core.Digest)
    (matchesAnswer : tx.decision = answer.decision) (ordered : tx.admittedAt ≤ tx.time) :
    (plainStage (encodePlainRecord tx answer fp none)).bind (readPlainStored aligned tx.request.slot) =
      some (Body.ofTx tx fp none none) := by
  rw [plain_staged tx answer fp matchesAnswer ordered]
  exact plain_stored tx answer fp matchesAnswer

/-- Same native receipt at two legal admission samples. Receipt-only
    recovery cannot in general reconstruct the sample used for ordering. -/
theorem sample_erased (tx : Retained.Tx Plain) (answer : Plain) (fp : Core.Digest)
    (matchesAnswer : tx.decision = answer.decision) (early late : Core.Time)
    (first : early ≤ tx.time) (second : late ≤ tx.time) (different : early ≠ late) :
    let a := encodePlainRecord { tx with admittedAt := early } answer fp none
    let b := encodePlainRecord { tx with admittedAt := late } answer fp none
    a ≠ b ∧ plainStage a = plainStage b ∧
      (plainStage a).bind (readPlainStored aligned tx.request.slot) =
        some (Body.ofTx tx fp none none) := by
  dsimp only
  refine ⟨fun h => different (Option.some.inj (congrArg RecordFields.admittedAt h)), ?_, ?_⟩
  · rw [plain_staged { tx with admittedAt := early } answer fp matchesAnswer first,
      plain_staged { tx with admittedAt := late } answer fp matchesAnswer second]
    <;> rfl
  · exact plain_recovered { tx with admittedAt := early } answer fp matchesAnswer first

end RTDB.System.Multi.DurableOutcome
