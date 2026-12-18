import RTDB.Core.Resolve
import RTDB.Log.Logkeeper
import RTDB.Log.FrameCommitment
import RTDB.System.Assumptions
import RTDB.Writer.Session

set_option autoImplicit false

namespace RTDB.System.Multi

open _root_.Logkeeper.Ideal

def logkeeperChainStep (crypto : CryptoPrimitives) {Record : Type}
    (encode : crypto.Digest × Record → crypto.TaggedInput) (previous : crypto.Digest) (record : Record) :
    crypto.Digest := crypto.hash (encode (previous, record))

/-- The shared hash premise determines both fields of an injectively encoded Logkeeper chain step. -/
theorem logkeeper_chain_injective {params : Params} {env : Environment}
    {crashRestart storage objectStore deterministic : Prop}
    (shared : Assumptions params env crashRestart storage objectStore deterministic) {Record : Type}
    {encode : env.crypto.Digest × Record → env.crypto.TaggedInput}
    (encoding : Function.Injective encode) :
    ChainInjective (logkeeperChainStep env.crypto encode) := by
  intro previous next record other same
  exact Prod.mk.inj (encoding (shared.aCrypto.hashInjective same))

/-- Instantiate the log port with shared keeper identities and hashing, given reachability and ordered reads for the same state. -/
def logkeeperPort {params : Params} {env : Environment} [DecidableEq env.Keeper]
    {crashRestart storage objectStore deterministic : Prop}
    (shared : Assumptions params env crashRestart storage objectStore deterministic) {Writer Record Key : Type}
    {encode : env.crypto.Digest × Record → env.crypto.TaggedInput}
    (encoding : Function.Injective encode) {initial : env.crypto.Digest} {state : Sys env.Keeper Writer Record Key}
    (execution : Reachable (logkeeperChainStep env.crypto encode) initial state)
    {last : Nat} (observations : Log.Logkeeper.Reads state last) : Log.Port Record :=
  Log.Logkeeper.port (logkeeper_chain_injective shared encoding) execution observations

/-- Numbering a verified page from its first physical slot recovers the exact authenticated history on that interval. -/
theorem logkeeper_replay_page_matches_history {params : Params} {env : Environment} [DecidableEq env.Keeper]
    {crashRestart storage objectStore deterministic : Prop}
    (shared : Assumptions params env crashRestart storage objectStore deterministic) {Writer Record Key : Type}
    {encode : env.crypto.Digest × Record → env.crypto.TaggedInput}
    (encoding : Function.Injective encode) {initial : env.crypto.Digest} {state : Sys env.Keeper Writer Record Key}
    (execution : Reachable (logkeeperChainStep env.crypto encode) initial state)
    (response : Log.Logkeeper.VerifiedPage (logkeeperChainStep env.crypto encode) initial state)
    (position : Nat) (record : Record) :
    (record, position) ∈ response.records.zipIdx (response.after + 1) ↔
      response.after < position ∧ position ≤ response.after + response.records.length ∧
        history state position = record := by
  have exactAt (index : Nat) (inside : index < response.records.length) :=
    (Log.Logkeeper.page_record_committed (logkeeper_chain_injective shared encoding) execution response index inside).1
  constructor
  · intro member
    obtain ⟨index, inZip, entry⟩ := List.getElem_of_mem member
    have inPage : index < response.records.length := by simpa using inZip
    rw [List.getElem_zipIdx] at entry
    obtain ⟨sameRecord, samePosition⟩ := Prod.mk.inj entry
    have actualPosition : position = response.after + index + 1 := by omega
    refine ⟨by omega, by omega, ?_⟩
    rw [actualPosition]
    exact (exactAt index inPage).trans sameRecord
  · rintro ⟨afterStart, throughEnd, sameHistory⟩
    let index := position - response.after - 1
    have inPage : index < response.records.length := by
      dsimp [index]
      omega
    have actualPosition : response.after + index + 1 = position := by
      dsimp [index]
      omega
    have bytes := exactAt index inPage
    rw [actualPosition] at bytes
    refine List.mem_iff_getElem.mpr ⟨index, by simpa using inPage, ?_⟩
    rw [List.getElem_zipIdx]
    exact Prod.ext (bytes.symm.trans sameHistory) (by omega)

theorem capped_fork_page_numbers_child_records_at_the_keeper_positions :
    let cap := 10
    let records := ([7, 9] : List Nat).zipIdx (cap + 1)
    (7, 11) ∈ records ∧ (9, 12) ∈ records ∧ (7, 21) ∉ records := by
  decide

/-- Losing a seat invalidates its old callbacks even if the same node later
wins it back. The new opener can itself have rolled before this observation. -/
theorem reopening_fences_acknowledged_writer {W D R X : Type}
    {H : D → R → D} {d0 : D} (injective : ChainInjective H)
    {before later : Sys Nat W R X} (reached : Reachable H d0 before)
    (run : Steps H d0 before later) (current : _root_.Logkeeper.Ideal.Export.WriterFaithfulTenure later)
    {op : _root_.Logkeeper.Composition.AppendOp D}
    {syncTime : _root_.Logkeeper.Composition.AppendOp D → Nat → Option Nat}
    {stepTime : Nat → Int} {fact : Fact Nat}
    (ack : _root_.Logkeeper.Composition.OperationAckBinding H d0 before
      (Log.Logkeeper.tenureAtPrefix injective reached run current) op syncTime stepTime fact)
    {segment first : Nat} (fresh : before.installed first = none)
    (opened : current.opener (current.epochOf segment) = some first) :
    ack.tenure < current.epochOf segment ∧
    (∀ cover applied, Writer.Session.mayServe (some (current.epochOf segment))
      ack.tenure cover applied = false) ∧
    (∀ basis applied, Writer.Session.mayAppend (some (current.epochOf segment))
      ack.tenure basis applied = false) ∧
    (∀ (session : Writer.Session.State) cover through sameIdentity,
      session.phase = .writable (current.epochOf segment) cover →
      Writer.Session.step session (.readBack ack.tenure through sameIdentity) = (session, [])) := by
  have epoch := (current.opener_installed _ _ opened).2
  have starts : current.opener (current.epochOf first) = some first := by
    rw [epoch]
    exact opened
  have older := (Log.Logkeeper.acknowledged_epoch_before_reopening injective reached run
    current ack fresh starts).2
  rw [epoch] at older
  have different := Nat.ne_of_gt older
  refine ⟨older, ?_, ?_, ?_⟩
  · intro cover applied
    simp [Writer.Session.mayServe, different]
  · intro basis applied
    simp [Writer.Session.mayAppend, different]
  · intro session cover through sameIdentity writable
    simp [Writer.Session.step, writable, different]

/-- The same applied position and matching content can acknowledge over
an in-place roll, but an identical callback after reopening is stale. -/
theorem readback_distinguishes_roll_from_return :
    let rolled : Writer.Session.State := ⟨.writable 7 11, 7, 11⟩
    let reopened : Writer.Session.State := ⟨.writable 9 11, 9, 11⟩
    let reply := Writer.Session.Event.readBack 7 11 true
    Writer.Session.step rolled reply = (rolled, [.ack 11]) ∧
      Writer.Session.step reopened reply = (reopened, []) ∧
      Writer.Session.mayAppend (some 7) 7 11 11 = true ∧
      Writer.Session.mayAppend (some 9) 7 11 11 = false := by
  decide

open RTDB.Core.Resolve.Receipt (State Ticket record answer first_execution_records_receipt retry_one_effect
  retry_conflict_preserves_receipt)

/-- Receipt transition for one decoded journal entry. Request body and
stored frame digest are different identities. An exact reply returns the
latter. Only a live, intact, first occurrence has this transition. -/
theorem replay_exact_retry (prior : State Core.Digest) (ticket : Ticket)
    (body digest : Core.Digest) (position : Nat) (accepted retry : Core.Time)
    (writes : List (Core.TableRef × Core.Iid))
    (fresh : prior ticket.key = none) (ordered : accepted ≤ retry)
    (live : retry < ticket.expiresAt) :
    let replayed := record prior ticket accepted body position digest writes
    answer replayed ticket retry body = .original position digest ∧
    (∀ p next affected, record replayed ticket retry body p next affected = replayed) ∧
    (∀ other, other ≠ body → answer replayed ticket retry other = .conflict) := by
  let replayed := record prior ticket accepted body position digest writes
  have saved := first_execution_records_receipt prior ticket accepted body position digest writes
    fresh (Int.lt_of_le_of_lt ordered live)
  have once := retry_one_effect replayed ticket retry body saved live
  exact ⟨once.1, once.2, fun other ne =>
    (retry_conflict_preserves_receipt replayed ticket retry other saved live ne).1⟩

section Journal
open _root_.Logkeeper.Composition
open Core.Resolve
variable {W M C B D X V A : Type}
  {H : D → B → D} {d0 : D} {key : W → Nat}
  {states : Nat → Sys Nat W B X}
  {plainHash : _root_.Logkeeper.Plain.HashInput C D → D}
  {sealPayload : Nat → M → B} {authentic : W → Nat → BatchSeal D → Prop}
  {expected : AppendExpectationModel D} {inputs : List (_root_.Logkeeper.Plain.Input M C)}
  {batch : BatchSeal D} {sr : SealRec Nat} {g : Genesis Nat W}

/-- Aligned home stream. The decoder opens and validates one application
    batch. A receipt at another position cannot be relabelled. -/
def appliedTx (decode : Nat → B → Option (Core.Framed V × Retained.Tx A))
    (p : Nat) (bytes : B) : Option (Core.Framed V × Retained.Tx A) :=
  (decode p bytes).bind fun pair =>
    if pair.1.pos = p ∧ pair.2.pos = p then some pair else none

/-- The caller's recollection, if retained, is checked by the signed
    packet. Both sides can fail to open. No original quorum is used. -/
theorem repaired_slot (line : Log.Logkeeper.Timeline H d0 key states)
    (inj : ChainInjective H) {i j : Nat} (le : i ≤ j)
    (collisionFree : ∀ a b, plainHash a = plainHash b → a = b)
    (packet : InstalledPacket H d0 plainHash sealPayload authentic (states i) expected inputs batch sr g)
    {pos : Nat} (lo : expected.atPos ≤ pos) (hi : pos ≤ expected.lastPos)
    (decode : Nat → B → Option (Core.Framed V × Retained.Tx A)) :
    ∃ h : pos - expected.atPos < inputs.length,
      appliedTx decode pos (history (states j) pos) =
        appliedTx decode pos (sealPayload pos (inputs[pos - expected.atPos]'h).message) := by
  obtain ⟨_, h, bytes, _⟩ := (line.interval le).authenticated_position inj
    (line.prefixAt i).rooted.syncTrace.reachable collisionFree packet lo hi
  exact ⟨h, congrArg (appliedTx decode pos) bytes⟩

/-- Observed and repaired traffic enter the identical decoder. -/
theorem observed_slot (line : Log.Logkeeper.Timeline H d0 key states)
    (inj : ChainInjective H) {i j : Nat} (le : i ≤ j)
    (collisionFree : ∀ a b, plainHash a = plainHash b → a = b)
    {links : List (BatchSeal D)} {acks : List (SignedAcceptance D)}
    {stepTime : Nat → Int} {fact : Fact Nat}
    (ev : VerifiedAppendEvidence H d0 plainHash sealPayload authentic (states i)
      (line.prefixAt i).tenure (line.prefixAt i).sync stepTime expected inputs batch links acks fact)
    (kept : (states j).lost expected.segment = none)
    {pos : Nat} (lo : expected.atPos ≤ pos) (hi : pos ≤ expected.lastPos)
    (decode : Nat → B → Option (Core.Framed V × Retained.Tx A)) :
    ∃ h : pos - expected.atPos < inputs.length,
      appliedTx decode pos (history (states j) pos) =
        appliedTx decode pos (sealPayload pos (inputs[pos - expected.atPos]'h).message) := by
  obtain ⟨_, _, h, bytes⟩ := line.observedPosition inj le collisionFree ev kept lo hi
  exact ⟨h, congrArg (appliedTx decode pos) bytes⟩

/-- Replaying one original decoded transaction through the actual owner
    step. Supplying a slot without opening it cannot return a receipt. -/
theorem applied_retry (decode : Nat → B → Option (Core.Framed V × Retained.Tx A))
    (p : Nat) (bytes : B) (frame : Core.Framed V) (tx : Retained.Tx A)
    (opened : appliedTx decode p bytes = some (frame, tx))
    (prior : Retained.State A) (duration : Nat)
    (fresh : Retained.admissible prior tx.request.slot)
    (live : Retained.lapsed prior.floor tx.request.slot tx.time duration = false) :
    frame.pos = p ∧ Retained.observe (Retained.step prior (.tx tx)) (.retry tx.request)
      duration true true = .original p tx.decision := by
  unfold appliedTx at opened
  cases h : decode p bytes with
  | none => simp [h] at opened
  | some pair =>
    rw [h] at opened
    change (if pair.1.pos = p ∧ pair.2.pos = p then some pair else none) = some (frame, tx) at opened
    split at opened
    · rename_i valid
      have eq := Option.some.inj opened
      subst pair
      exact ⟨valid.1, by rw [Retained.«exact» prior tx duration fresh live, show tx.pos = p from valid.2]⟩
    · contradiction

/-- Check each original at its own ordered predecessor, before step could
    silently ignore a duplicate. This is separate from route authorization. -/
def orderedEvents (s : Retained.State A) : List (Retained.Event A) → Prop
  | [] => True
  | e :: es =>
    (match e with
      | .tx tx => Retained.admissible s tx.request.slot
      | _ => True) ∧ orderedEvents (Retained.step s e) es

theorem ordered_append (s : Retained.State A) (xs ys : List (Retained.Event A)) :
    orderedEvents s (xs ++ ys) ↔ orderedEvents s xs ∧ orderedEvents (xs.foldl Retained.step s) ys := by
  induction xs generalizing s with
  | nil => simp [orderedEvents]
  | cons e xs ih => simp only [List.cons_append, orderedEvents, List.foldl_cons, ih, and_assoc]

theorem ordered_distinct (s : Retained.State A) (x y : Retained.Tx A)
    (middle tail : List (Retained.Event A))
    (legal : orderedEvents s (.tx x :: (middle ++ .tx y :: tail))) :
    y.request.slot ≠ x.request.slot := by
  intro same
  rw [orderedEvents] at legal
  have fresh : Retained.admissible s x.request.slot := legal.1
  have later := ((ordered_append _ _ _).mp legal.2).2
  rw [orderedEvents] at later
  have free : Retained.admissible (middle.foldl Retained.step (Retained.step s (.tx x)))
      y.request.slot := later.1
  rw [same] at free
  exact Retained.not_fresh_again s x middle fresh free

/-- Admission belongs to the original owner. Neither decoding the page
    nor folding its receipt slots is a proof of ordered admission. -/
theorem serialized_ordered {orders : Retained.Orders A} {s : Retained.State A}
    {es : List (Retained.Event A)} (run : Retained.Serialized orders s es) :
    orderedEvents s es := by
  induction es generalizing s with
  | nil => trivial
  | cons e es ih =>
    rw [orderedEvents]
    constructor
    · cases e with
      | tx tx =>
        obtain ⟨_, _, _, fresh⟩ := Retained.original_turn run
        exact fresh.1
      | erase _ | restore .. | floor _ => trivial
    · rw [Retained.Serialized] at run
      exact @ih _ run.2

/-- Two transaction events cannot even share a version under different
    slots. Both would have to be the output of the same original turn. -/
theorem serialized_distinct_versions {orders : Retained.Orders A} {s : Retained.State A}
    {x y : Retained.Tx A} {middle tail : List (Retained.Event A)}
    (run : Retained.Serialized orders s (.tx x :: (middle ++ .tx y :: tail))) :
    y.pos ≠ x.pos := by
  intro same
  have different := ordered_distinct _ _ _ _ _ (serialized_ordered run)
  obtain ⟨first, atFirst, madeFirst, _⟩ := Retained.original_turn run
  rw [Retained.Serialized] at run
  obtain ⟨later, atLater, madeLater, _⟩ :=
    Retained.original_turn (((Retained.serialized_append _ _ _ _).mp run.2).2)
  rw [same, atFirst] at atLater
  have equal := Option.some.inj atLater
  subst later
  have left := (Retained.judge_append _ _ _ madeFirst).2.2.1
  have right := (Retained.judge_append _ _ _ madeLater).2.2.1
  exact different (congrArg Retained.Request.slot (right.symm.trans left))

private theorem occupied_no_decisions {s : Retained.State A} {es : List (Retained.Event A)}
    (run : orderedEvents s es) (k : Retained.Slot) (used : (s.rows k).isSome = true) :
    Retained.decisionsAt k es = [] := by
  induction es generalizing s with
  | nil => rfl
  | cons e es ih =>
    rw [orderedEvents] at run
    have later := @ih _ run.2 (Retained.occupied_step _ _ _ used)
    cases e with
    | tx tx =>
      have free : Retained.admissible s tx.request.slot := run.1
      have ne : tx.request.slot ≠ k := by
        intro same
        rw [same] at free
        have vacant := free.2
        cases row : s.rows k <;> simp [row] at used vacant
      unfold Retained.decisionsAt at later ⊢
      simp [List.filterMap_cons, ne, later]
    | erase _ | restore .. | floor _ => exact later

theorem ordered_decisions {s : Retained.State A} {es : List (Retained.Event A)}
    (run : orderedEvents s es) (k : Retained.Slot) :
    (Retained.decisionsAt k es).length ≤ 1 := by
  induction es generalizing s with
  | nil => exact Nat.zero_le _
  | cons e es ih =>
    rw [orderedEvents] at run
    have later := @ih _ run.2
    cases e with
    | tx tx =>
      by_cases same : tx.request.slot = k
      · have fresh : Retained.admissible s tx.request.slot := run.1
        subst k
        have noneLater := occupied_no_decisions run.2 tx.request.slot (by simp [Retained.step, fresh])
        unfold Retained.decisionsAt at noneLater ⊢
        simp [List.filterMap_cons, noneLater]
      · unfold Retained.decisionsAt at later ⊢
        simpa [List.filterMap_cons, same] using later
    | erase _ | restore .. | floor _ => exact later

theorem ordered_application {s : Retained.State A} {es : List (Retained.Event A)}
    (run : orderedEvents s es) (k : Retained.Slot) :
    (Retained.applications k es).length ≤ 1 :=
  Nat.le_trans (List.length_filter_le _ _) (ordered_decisions run k)

/-- Project the actual application trace, including every occurrence,
    at a member of this very history. The result is the complete ordered
    mutation list for that arm, or empty for a recorded refusal. -/
theorem ordered_mutations {E : Type} {s : Retained.State A} {es : List (Retained.Event A)}
    (run : orderedEvents s es) (writes : A → List E)
    {tx : Retained.Tx A} (member : Retained.Event.tx tx ∈ es) :
    (Retained.replayMutations writes es).filter
      (fun pair => decide (pair.1.request.slot = tx.request.slot)) =
        Retained.mutations writes tx := by
  rw [Retained.mutations_at]
  have bound := ordered_decisions run tx.request.slot
  have found : tx ∈ Retained.decisionsAt tx.request.slot es := by
    unfold Retained.decisionsAt
    exact List.mem_filterMap.mpr ⟨_, member, by simp⟩
  cases ds : Retained.decisionsAt tx.request.slot es with
  | nil => simp [ds] at found
  | cons first rest =>
    cases rest with
    | nil =>
      simp [ds] at found
      subst first
      simp
    | cons next more =>
      rw [ds, List.length_cons, List.length_cons] at bound
      omega

/-- The selected application is precisely the output of the turn at its
    mapped grant. This uses no second read of the original dependencies. -/
theorem serialized_mutations {E : Type} {orders : Retained.Orders A}
    {s : Retained.State A} {xs ys : List (Retained.Event A)} {tx : Retained.Tx A}
    (run : Retained.Serialized orders s (xs ++ .tx tx :: ys)) (writes : A → List E) :
    ∃ t, orders tx.pos = some t ∧
      Retained.judge (xs.foldl Retained.step s) t = .append tx ∧
      Retained.freshAt (xs.foldl Retained.step s) tx.request.slot tx.admittedAt t.window ∧
      (Retained.replayMutations writes (xs ++ .tx tx :: ys)).filter
        (fun pair => decide (pair.1.request.slot = tx.request.slot)) =
          Retained.mutations writes tx := by
  obtain ⟨t, original, issued, fresh⟩ :=
    Retained.original_turn (((Retained.serialized_append _ _ _ _).mp run).2)
  exact ⟨t, original, issued, fresh, ordered_mutations (serialized_ordered run) writes
    (List.mem_append.mpr (.inr (List.mem_cons.mpr (.inl rfl))))⟩

def openSlot (openFrame : Nat → B → Option (Core.Framed V))
    (slot : B × Nat) : Option (Core.Framed V) :=
  (openFrame slot.2 slot.1).bind fun f => if f.pos = slot.2 then some f else none

def pageFrames (openFrame : Nat → B → Option (Core.Framed V))
    (after : Nat) (records : List B) : Option (List (Core.Framed V)) :=
  (records.zipIdx (after + 1)).mapM (openSlot openFrame)

/-- The output of record_frame::split, after authenticated entry and
    witness decoding. Zstd is a partial external codec. -/
inductive RecordPayload where
  | plain (body : List UInt8)
  | compressed (length : Nat) (body : List UInt8)
  | invalid

def unpackRecord (inflate : Nat → List UInt8 → Option (List UInt8)) :
    RecordPayload → Option (List UInt8)
  | .plain body => some body
  | .compressed n body =>
    if 0 < n ∧ n ≤ 67108864 then
      (inflate n body).filter fun bytes => decide (bytes.length = n)
    else none
  | .invalid => none

/-- The digest belongs to the authenticated opening, even if the body
    is compressed. Do not hash the expanded application bytes in its place. -/
def decodeRecord (inflate : Nat → List UInt8 → Option (List UInt8))
    (parse : List UInt8 → Option (Core.Entry V)) (p : Nat)
    (opened : Core.Header × Core.Digest × RecordPayload) : Option (Core.Framed V) := do
  let body ← unpackRecord inflate opened.2.2
  let entry ← parse body
  return ⟨p, opened.1, ⟨entry, opened.2.1⟩⟩

theorem decoded_page_encodings (inflate : Nat → List UInt8 → Option (List UInt8))
    (parse : List UInt8 → Option (Core.Entry V)) (after : Nat) (header : Core.Header)
    (rawDigest packedDigest : Core.Digest) (plain packed : List UInt8)
    (bounded : 0 < plain.length ∧ plain.length ≤ 67108864)
    (expanded : inflate plain.length packed = some plain)
    {entry : Core.Entry V} (parsed : parse plain = some entry) :
    pageFrames (decodeRecord inflate parse) after [(header, rawDigest, .plain plain)] =
      some [⟨after + 1, header, ⟨entry, rawDigest⟩⟩] ∧
    pageFrames (decodeRecord inflate parse) after
      [(header, packedDigest, .compressed plain.length packed)] =
      some [⟨after + 1, header, ⟨entry, packedDigest⟩⟩] := by
  have opened : unpackRecord inflate (.compressed plain.length packed) = some plain := by
    simp [unpackRecord, bounded.1, bounded.2, expanded, Option.filter]
  have raw : decodeRecord inflate parse (after + 1) (header, rawDigest, .plain plain) =
      some ⟨after + 1, header, ⟨entry, rawDigest⟩⟩ := by
    simp [decodeRecord, unpackRecord, parsed]
  have compressed : decodeRecord inflate parse (after + 1)
      (header, packedDigest, .compressed plain.length packed) =
      some ⟨after + 1, header, ⟨entry, packedDigest⟩⟩ := by
    simp [decodeRecord, opened, parsed]
  simp [pageFrames, List.zipIdx_cons, List.mapM_cons, openSlot, raw, compressed]

theorem invalid_record_never_opens :
    unpackRecord (fun _ _ => some [1]) (.compressed 2 [3]) = none ∧
    unpackRecord (fun _ _ => some []) (.compressed 0 []) = none ∧
    unpackRecord (fun _ _ => some [1]) .invalid = none := by
  decide

section Opening
open Log.FrameCommitment (Bytes Hashes KeyView Metadata Opening Payload SealedFrame checkRead openUnder)
variable {Cipher Key : Type}

/-- Specialize checkRead to the commitment supplied by the signed
    position proof. This function consumes an opening, it does not
    verify a certificate or grant disclosure by itself. -/
def openJournalRecord (hashes : Hashes)
    (decrypt : Key → Cipher → Option Payload) (view : KeyView Key)
    (agrees : Nat → Nat → Metadata → Bytes → Bool)
    (header : Opening → Option Core.Header) (splitRecord : Bytes → RecordPayload)
    (inflate : Nat → Bytes → Option Bytes) (parse : Bytes → Option (Core.Entry V))
    (segment p : Nat) (frame : SealedFrame Cipher) (commit : Bytes) :
    Option (Core.Framed V) := do
  let signed := fun (s atPos : Nat) (c : Bytes) =>
    decide (s = segment ∧ atPos = p ∧ c = commit)
  match checkRead hashes signed (agrees segment p) segment p frame
      (openUnder decrypt view frame.ciphertext) with
  | .absent | .writerFault => none
  | .plaintext plain =>
    if size : frame.opening.digest.length = 32 then
      let digest : Core.Digest := ⟨frame.opening.digest.toArray, by simpa using size⟩
      let fields ← header frame.opening
      decodeRecord inflate parse p (fields, digest, splitRecord plain)
    else none

theorem punctured_journal (hashes : Hashes)
    (decrypt : Key → Cipher → Option Payload)
    (agrees : Nat → Nat → Metadata → Bytes → Bool)
    (header : Opening → Option Core.Header) (splitRecord : Bytes → RecordPayload)
    (inflate : Nat → Bytes → Option Bytes) (parse : Bytes → Option (Core.Entry V))
    (segment p : Nat) (frame : SealedFrame Cipher) (commit : Bytes) :
    openJournalRecord hashes decrypt .punctured agrees header splitRecord inflate parse
      segment p frame commit = none := by
  by_cases ok : hashes.commitment frame.opening = frame.commit ∧ frame.commit = commit
  · simp [openJournalRecord, checkRead, openUnder, ok.1, ok.2]
  · simp [openJournalRecord, checkRead, openUnder, ok]

theorem substituted_commitment (hashes : Hashes)
    (decrypt : Key → Cipher → Option Payload) (view : KeyView Key)
    (agrees : Nat → Nat → Metadata → Bytes → Bool)
    (header : Opening → Option Core.Header) (splitRecord : Bytes → RecordPayload)
    (inflate : Nat → Bytes → Option Bytes) (parse : Bytes → Option (Core.Entry V))
    (segment p : Nat) (frame : SealedFrame Cipher) (commit : Bytes)
    (different : frame.commit ≠ commit) :
    openJournalRecord hashes decrypt view agrees header splitRecord inflate parse
      segment p frame commit = none := by
  simp [openJournalRecord, checkRead, different]

/-- Independent sender-free replay. The bytes are the actual page
    element, the commitment is the certified vector element and digest
    verification and payload opening run before the owner sees a frame. -/
theorem certified_journal_page
    {chain : D → SealedFrame Cipher → D}
    {timeline : Nat → Sys Nat W (SealedFrame Cipher) X}
    (line : Log.Logkeeper.Timeline chain d0 key timeline)
    (inj : ChainInjective chain) {i j : Nat} (le : i ≤ j)
    {S : Nat} {commits : List Bytes}
    {hash : _root_.Logkeeper.Plain.HashInput Bytes D → D}
    (hs : (timeline i).sealed S = some sr) (hg : (timeline i).gen S = some g)
    (covered : batch.last ≤ sr.E) (accepted : batch.Accepted chain d0 g.base ((timeline i).log S))
    (signed : authentic g.writer S batch)
    (collisionFree : ∀ a b, hash a = hash b → a = b)
    (size : commits.length = batch.last - batch.previousLast)
    (limit : batch.last - batch.previousLast ≤ 4096)
    (root : _root_.Logkeeper.Plain.merkle hash
      ((_root_.Logkeeper.Plain.atPositions (batch.previousLast + 1) commits).map
        (fun e => hash (.leaf e.1 e.2))) = batch.plainRoot)
    (page : Log.Logkeeper.VerifiedPage chain d0 (timeline j)) (k : Nat) (inside : k < page.records.length)
    (lo : batch.previousLast + 1 ≤ page.after + k + 1)
    (hi : page.after + k + 1 ≤ batch.last)
    (hashes : Hashes) (decrypt : Key → Cipher → Option Payload) (view : KeyView Key)
    (agrees : Nat → Nat → Metadata → Bytes → Bool)
    (header : Opening → Option Core.Header) (splitRecord : Bytes → RecordPayload)
    (inflate : Nat → Bytes → Option Bytes) (parse : Bytes → Option (Core.Entry V)) :
    let p := page.after + k + 1
    let n := p - (batch.previousLast + 1)
    let read := openJournalRecord hashes decrypt view agrees header splitRecord inflate parse
    ∃ (h : n < commits.length) (path : _root_.Logkeeper.Plain.Path.Witness D),
      _root_.Logkeeper.Plain.Path.Verifies hash authentic ⟨g.writer, S, g.base⟩
        batch p (commits[n]'h) path ∧
      read S p page.records[k] (commits[n]'h) =
        read S p ((timeline i).log S p) (commits[n]'h) :=
  line.openPagePosition inj le hs hg covered accepted signed collisionFree size limit root
    page k inside lo hi (openJournalRecord hashes decrypt view agrees header splitRecord inflate parse)

end Opening

/-- An offset stream resolves the logical version before the receipt
    check. The physical page number is still the input to openFrame. -/
def streamEvents (version : Nat → Option Nat)
    (events : Core.Framed V → Option (List (Retained.Event A)))
    (f : Core.Framed V) : Option (List (Retained.Event A)) := do
  let v ← version f.pos
  (events f).filter fun es => es.all fun e => match e with
    | .tx tx => decide (tx.pos = v)
    | _ => true

def positionedEvents (events : Core.Framed V → Option (List (Retained.Event A)))
    (f : Core.Framed V) : Option (List (Retained.Event A)) :=
  streamEvents some events f

/-- Use the very same owner projection for the caller and the page.
    This specialization handles a single transaction without other events. -/
def transactionDecoder (openFrame : Nat → B → Option (Core.Framed V))
    (events : Core.Framed V → Option (List (Retained.Event A)))
    (p : Nat) (bytes : B) : Option (Core.Framed V × Retained.Tx A) := do
  let f ← openSlot openFrame (bytes, p)
  match ← positionedEvents events f with
  | [.tx tx] => some (f, tx)
  | _ => none

private theorem mapped_member {α β : Type} (f : α → Option β)
    {xs : List α} {ys : List β} {x : α} {y : β}
    (read : xs.mapM f = some ys) (member : x ∈ xs) (opened : f x = some y) :
    y ∈ ys := by
  induction xs generalizing ys with
  | nil => simp at member
  | cons a xs ih =>
    cases h : f a with
    | none => simp [List.mapM_cons, h] at read
    | some b =>
      cases rest : xs.mapM f with
      | none => simp [List.mapM_cons, h, rest] at read
      | some bs =>
        simp [List.mapM_cons, h, rest] at read
        subst ys
        rcases List.mem_cons.mp member with rfl | later
        · exact List.mem_cons.mpr (.inl (Option.some.inj (opened.symm.trans h)))
        · exact List.mem_cons.mpr (.inr (ih rest later))

/-- The selected packet contributes the very transaction consumed by
    installed_checkpoint, even if the physical page starts mid-packet. -/
theorem repaired_page_event (line : Log.Logkeeper.Timeline H d0 key states)
    (inj : ChainInjective H) {i j : Nat} (le : i ≤ j)
    (collisionFree : ∀ a b, plainHash a = plainHash b → a = b)
    (packet : InstalledPacket H d0 plainHash sealPayload authentic (states i) expected inputs batch sr g)
    (page : Log.Logkeeper.VerifiedPage H d0 (states j)) (k : Nat) (inside : k < page.records.length)
    {p : Nat} (atPos : page.after + k + 1 = p)
    (lo : expected.atPos ≤ p) (hi : p ≤ expected.lastPos)
    (openFrame : Nat → B → Option (Core.Framed V))
    (events : Core.Framed V → Option (List (Retained.Event A)))
    {frames : List (Core.Framed V)} {groups : List (List (Retained.Event A))}
    (read : pageFrames openFrame page.after page.records = some frames)
    (decoded : frames.mapM (positionedEvents events) = some groups)
    {frame : Core.Framed V} {tx : Retained.Tx A}
    (sent : transactionDecoder openFrame events p
      (sealPayload p (inputs[p - expected.atPos]'(Log.Logkeeper.Timeline.packetExtent (states := states) (i := i) packet lo hi).2.2.2).message) = some (frame, tx)) :
    frame ∈ frames ∧ Retained.Event.tx tx ∈ groups.flatten := by
  obtain ⟨_, _, bytes, _⟩ := (line.interval le).authenticated_position inj
    (line.prefixAt i).rooted.syncTrace.reachable collisionFree packet lo hi
  have actual := (Log.Logkeeper.page_record_committed inj (line.prefixAt j).rooted.syncTrace.reachable
    page k inside).1
  rw [atPos] at actual
  rw [← bytes, actual] at sent
  have member : (page.records[k], p) ∈ page.records.zipIdx (page.after + 1) := by
    refine List.mem_iff_getElem.mpr ⟨k, by simpa using inside, ?_⟩
    rw [List.getElem_zipIdx]
    exact Prod.ext rfl (by omega)
  cases opened : openSlot openFrame (page.records[k], p) with
  | none => simp [transactionDecoder, opened] at sent
  | some f =>
    have inFrames := mapped_member (openSlot openFrame) read member opened
    cases lowered : positionedEvents events f with
    | none => simp [transactionDecoder, opened, lowered] at sent
    | some es =>
      have inGroups := mapped_member (positionedEvents events) decoded inFrames lowered
      cases es with
      | nil => simp [transactionDecoder, opened, lowered] at sent
      | cons e rest =>
        cases rest with
        | cons => simp [transactionDecoder, opened, lowered] at sent
        | nil =>
          cases e <;> simp [transactionDecoder, opened, lowered] at sent
          obtain ⟨rfl, rfl⟩ := sent
          exact ⟨inFrames, List.mem_flatten.mpr ⟨_, inGroups, by simp⟩⟩

variable {state : Sys Nat W B X}

def replayPage (root : Retained.State A) (openFrame : Nat → B → Option (Core.Framed V))
    (events : Core.Framed V → Option (List (Retained.Event A)))
    (page : Log.Logkeeper.VerifiedPage H d0 state) : Option (Retained.State A) :=
  (pageFrames openFrame page.after page.records).bind
    (Retained.installed root (positionedEvents events))

/-- The suffix and actual applied cut come from one response. Neither an
    independently chosen list nor a larger checkpoint frontier is used. -/
def appliedPage (root : Retained.State A) (through : Nat)
    (openFrame : Nat → B → Option (Core.Framed V))
    (events : Core.Framed V → Option (List (Retained.Event A)))
    (page : Log.Logkeeper.VerifiedPage H d0 state) : Option (Nat × Retained.State A) :=
  if through = page.after then
    (replayPage root openFrame events page).map fun s => (page.after + page.records.length, s)
  else none

theorem page_checkpoint (xs : List (Retained.Event A))
    (openFrame : Nat → B → Option (Core.Framed V))
    (events : Core.Framed V → Option (List (Retained.Event A)))
    (page : Log.Logkeeper.VerifiedPage H d0 state)
    {frames : List (Core.Framed V)} {groups : List (List (Retained.Event A))}
    (read : pageFrames openFrame page.after page.records = some frames)
    (decoded : frames.mapM (positionedEvents events) = some groups) :
    appliedPage (Retained.project xs) page.after openFrame events page =
      some (page.after + page.records.length, Retained.project (xs ++ groups.flatten)) := by
  simp [appliedPage, replayPage, read, Retained.installed_checkpoint xs _ frames groups decoded]

theorem unavailable_page (root : Retained.State A)
    (openFrame : Nat → B → Option (Core.Framed V))
    (events : Core.Framed V → Option (List (Retained.Event A)))
    (page : Log.Logkeeper.VerifiedPage H d0 state)
    (missing : pageFrames openFrame page.after page.records = none) :
    appliedPage root page.after openFrame events page = none := by
  simp [appliedPage, replayPage, missing]

/-- A checkpoint can summarize this derivation when the old pages are
    no longer fetchable. The derivation is historical, not read authority.
    Each index is an actual response on the same timeline. -/
inductive JournalPrefix (line : Log.Logkeeper.Timeline H d0 key states)
    (openFrame : Nat → B → Option (Core.Framed V))
    (events : Core.Framed V → Option (List (Retained.Event A))) :
    Nat → Nat → List (Retained.Event A) → Prop where
  | empty : JournalPrefix line openFrame events 0 0 []
  | extend {i j : Nat} {xs : List (Retained.Event A)}
      (page : Log.Logkeeper.VerifiedPage H d0 (states j))
      (prior : JournalPrefix line openFrame events i page.after xs)
      (later : i ≤ j)
      {frames : List (Core.Framed V)} {groups : List (List (Retained.Event A))}
      (read : pageFrames openFrame page.after page.records = some frames)
      (decoded : frames.mapM (positionedEvents events) = some groups)
      (legal : orderedEvents (Retained.project xs) groups.flatten) :
      JournalPrefix line openFrame events j (page.after + page.records.length) (xs ++ groups.flatten)

theorem JournalPrefix.ordered {line : Log.Logkeeper.Timeline H d0 key states}
    {openFrame : Nat → B → Option (Core.Framed V)}
    {events : Core.Framed V → Option (List (Retained.Event A))}
    {i cut : Nat} {xs : List (Retained.Event A)}
    (run : JournalPrefix line openFrame events i cut xs) :
    orderedEvents (Retained.project []) xs := by
  induction run with
  | empty => exact True.intro
  | extend page prior later read decoded legal ih =>
    exact (ordered_append _ _ _).mpr ⟨ih, legal⟩

/-- Reopen at a derived checkpoint, extend at its exact successor and
    recover the same receipt state as uninterrupted replay. -/
theorem rooted_page {line : Log.Logkeeper.Timeline H d0 key states}
    {i j : Nat} {xs : List (Retained.Event A)}
    {openFrame : Nat → B → Option (Core.Framed V)}
    {events : Core.Framed V → Option (List (Retained.Event A))}
    (page : Log.Logkeeper.VerifiedPage H d0 (states j))
    (prior : JournalPrefix line openFrame events i page.after xs) (later : i ≤ j)
    {frames : List (Core.Framed V)} {groups : List (List (Retained.Event A))}
    (read : pageFrames openFrame page.after page.records = some frames)
    (decoded : frames.mapM (positionedEvents events) = some groups)
    (legal : orderedEvents (Retained.project xs) groups.flatten) :
    JournalPrefix line openFrame events j (page.after + page.records.length) (xs ++ groups.flatten) ∧
    appliedPage (Retained.project xs) page.after openFrame events page =
      some (page.after + page.records.length, Retained.project (xs ++ groups.flatten)) :=
  ⟨.extend page prior later read decoded legal, page_checkpoint xs openFrame events page read decoded⟩

/-- The selected prefix itself supplies the admission premise for the
    final transaction. Changing the event list requires changing a page,
    an opening, or the owner decoder. -/
theorem JournalPrefix.last_retry {line : Log.Logkeeper.Timeline H d0 key states}
    {openFrame : Nat → B → Option (Core.Framed V)}
    {events : Core.Framed V → Option (List (Retained.Event A))}
    {i cut : Nat} {xs : List (Retained.Event A)} {tx : Retained.Tx A}
    (run : JournalPrefix line openFrame events i cut (xs ++ [.tx tx]))
    (duration : Nat)
    (live : Retained.lapsed (Retained.project xs).floor tx.request.slot tx.time duration = false) :
    Retained.observe (Retained.project (xs ++ [.tx tx])) (.retry tx.request)
      duration true true = .original tx.pos tx.decision := by
  have finalStep := ((ordered_append _ _ _).mp run.ordered).2
  rw [orderedEvents] at finalStep
  have fresh : Retained.admissible (Retained.project xs) tx.request.slot := finalStep.1
  rw [Retained.checkpoint]
  exact Retained.«exact» _ tx duration fresh live

def replayStreamPage (version : Nat → Option Nat) (root : Retained.State A)
    (openFrame : Nat → B → Option (Core.Framed V))
    (events : Core.Framed V → Option (List (Retained.Event A)))
    (page : Log.Logkeeper.VerifiedPage H d0 state) : Option (Retained.State A) :=
  (pageFrames openFrame page.after page.records).bind
    (Retained.installed root (streamEvents version events))

theorem aligned_stream (root : Retained.State A)
    (openFrame : Nat → B → Option (Core.Framed V))
    (events : Core.Framed V → Option (List (Retained.Event A)))
    (page : Log.Logkeeper.VerifiedPage H d0 state) :
    replayStreamPage some root openFrame events page = replayPage root openFrame events page := rfl

private def historyRequest (ticket : UInt8) : Retained.Request :=
  ⟨⟨some 1, none, none, false, [ticket], none⟩, [42, ticket], none, none, none, [], none, none⟩

private def historyTx (ticket : UInt8) (p : Nat) : Retained.Event Nat :=
  .tx ⟨historyRequest ticket, p, 30, .applied p, [], 30⟩

/-- These histories represent the aligned stream after successful opening.
    The second branch has an independently ordered decision at seven.
    A root can retain a recorded refusal without an applied payload. -/
theorem repaired_five_and_discarded_five :
    let first := [historyTx 1 1, historyTx 2 2, historyTx 3 3]
    let repaired := first ++ [historyTx 4 4, historyTx 5 5, historyTx 6 6]
    let later := first ++ [historyTx 5 7]
    let lookup := fun (es : List (Retained.Event Nat)) k => Retained.observe (Retained.project es) (.retry (historyRequest k)) 100 true true
    lookup first 2 = .original 2 (.applied 2) ∧
    lookup first 5 = .miss ∧ lookup repaired 5 = .original 5 (.applied 5) ∧
    lookup later 5 = .original 7 (.applied 7) ∧
    lookup (first ++ [.tx ⟨historyRequest 5, 5, 30, .sourcesRetired, [], 30⟩]) 5 =
      .original 5 .sourcesRetired := by
  decide

/-- The non-vacuity witness uses Logkeeper's symbolic record alphabet.
    A byte value is the ticket, independently of the page index. -/
private def sampleRecord (p value : Nat) : Core.Framed Nat :=
  ⟨p, ⟨Vector.replicate 32 0, none⟩,
    ⟨.batch ⟨30, [.put ⟨"public", "docs"⟩ (Vector.replicate 16 (UInt8.ofNat value)) ⟨0, 1⟩ value],
      some ⟨"A", toString value⟩, none⟩, Vector.replicate 32 17⟩⟩

private def sampleFrame (p value : Nat) := some (sampleRecord p value)

private def sampleEvents (f : Core.Framed Nat) : Option (List (Retained.Event Nat)) :=
  match f.stored.entry with
  | .batch ⟨_, [.put _ _ _ value], some key, _⟩ =>
    if key = ⟨"A", toString value⟩ then some [historyTx (UInt8.ofNat value) f.pos] else none
  | _ => none

private def sampleRead (s : Sys Nat Nat Nat Nat) (seal : SealRec Nat) (p : Nat) :=
  if p ≤ seal.E then
    (transactionDecoder sampleFrame sampleEvents p (history s p)).map Prod.snd
  else none

theorem witnessed_installations :
    let hash := fun (d : List Nat) (x : Nat) => x :: d
    ∃ (s short full : Sys Nat Nat Nat Nat) (a b : SealRec Nat),
      Reachable hash [] s ∧ Acked s 1 3 ∧ s.aacc 1 1 = 6 ∧
      Steps hash [] s short ∧ short.sealed 1 = some a ∧ a.E = 3 ∧
      Steps hash [] s full ∧ full.sealed 1 = some b ∧ b.E = 6 ∧
      sampleRead short a 2 = some ⟨historyRequest 2, 2, 30, .applied 2, []⟩ ∧
      sampleRead full b 2 = sampleRead short a 2 ∧ sampleRead short a 5 = none ∧
      sampleRead full b 5 = some ⟨historyRequest 5, 5, 30, .applied 5, []⟩ ∧
      ¬ Committed full 1 5 ∧ ¬ Acked full 1 6 := by
  obtain ⟨s, short, full, a, b, reached, ack, ahead, left, hs, cutA, twoA, _, right,
    hf, cutB, twoB, five, _, minority, silent⟩ :=
    _root_.Logkeeper.Ideal.Export.history_a_two_installations
  refine ⟨s, short, full, a, b, reached, ack, ahead, left, hs, cutA, right, hf, cutB,
    ?_, ?_, ?_, ?_, minority, silent⟩
  · unfold sampleRead
    rw [cutA, twoA] <;> rfl
  · unfold sampleRead
    rw [cutA, cutB, twoA, twoB] <;> rfl
  · simp [sampleRead, cutA]
  · unfold sampleRead
    rw [cutB, five] <;> rfl

theorem offset_and_missing_controls :
    let f := sampleRecord 2 5
    let events := fun (_ : Core.Framed Nat) => some [historyTx 5 5]
    positionedEvents events f = none ∧
    streamEvents (fun p => some (p + 3)) events f = some [historyTx 5 5] ∧
    pageFrames (fun _ (_ : Nat) => (none : Option (Core.Framed Nat))) 3 [4, 5, 6] = none := by
  decide

end Journal

end RTDB.System.Multi
