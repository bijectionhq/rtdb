import RTDB.Log.RecordedPrefix
import RTDB.Recovery.Cursor
import RTDB.System.Assumptions

set_option autoImplicit false

namespace RTDB.System.Default

/-- The fold cursor hashes the link domain followed by two fixed-width digests. -/
def foldChainLinkBytes (previous stored : Core.Digest) : List UInt8 :=
  ("rtdb.fold.chain.link.v1".toUTF8.data.toList ++ previous.toList) ++ stored.toList

def heldRawOverlap {Chain : Type} [DecidableEq Chain]
    (link : Core.Digest → Core.Digest → Chain) (previous : Core.Digest) (tip : Chain)
    (inertStored : Option Core.Digest) (delivered : Core.Digest) : Bool :=
  match inertStored with
  | some original => decide (original = delivered)
  | none => decide (link previous delivered = tip)

/-- Both cursor branches check the original digest when the retained link uses the observed predecessor. -/
theorem held_raw_overlap_matches_stored_digest {V : Type} {crypto : CryptoPrimitives}
    [DecidableEq crypto.Digest] (model : CryptoModel crypto) (encode : List UInt8 → crypto.TaggedInput)
    (encoding : Function.Injective encode) (slot : Log.StoredSlot V) (previous delivered : Core.Digest)
    (tip : crypto.Digest)
    (recorded : slot.entry.isSome → tip = crypto.hash (encode (foldChainLinkBytes previous slot.digest))) :
    heldRawOverlap (fun a b => crypto.hash (encode (foldChainLinkBytes a b))) previous tip
      (if slot.entry.isNone then some slot.digest else none) delivered = decide (slot.digest = delivered) := by
  cases entry : slot.entry with
  | none => simp [heldRawOverlap]
  | some value =>
    have linked := recorded (by simp [entry])
    apply Bool.eq_iff_iff.mpr
    simp only [Option.isNone_some, Bool.false_eq_true, ite_false, heldRawOverlap, linked, decide_eq_true_iff]
    constructor
    · intro same
      have bytes := encoding (model.hashInjective same)
      exact (Vector.toList_inj.mp (List.append_cancel_left bytes)).symm
    · intro same
      rw [same]

theorem fold_chain_link_keeps_the_wire_tag_and_field_order :
    let previous : Core.Digest := Vector.replicate 32 0x11
    let stored : Core.Digest := Vector.replicate 32 0x22
    let input := foldChainLinkBytes previous stored
    input.take 23 = "rtdb.fold.chain.link.v1".toUTF8.data.toList ∧
      (input.drop 23).take 32 = List.replicate 32 0x11 ∧
      input.drop 55 = List.replicate 32 0x22 := by
  decide_cbv

inductive HeldEvidenceError where
  | wrongCut
  | frameUnavailable
  | journalRegressed
  deriving DecidableEq

/-- The retained cursor window supplies the slot's original digest, including when the slot contributes no fold entry.
    A nonzero predecessor must still be in the window. -/
def heldCutEvidence {Value : Type} {original : Log.View (Log.StoredSlot Value)}
    (window : Log.Page original) (admitted cursor : Core.Cut) (recordedTime : Option Core.Time)
    (delivered : Option (Core.Pos × Core.Digest)) : Except HeldEvidenceError (Option Core.Digest) := do
  if admitted ≠ cursor ∨ window.through ≠ cursor.through then
    throw .wrongCut
  else if cursor.through = 0 then
    if recordedTime.isNone && delivered.isNone then pure none else throw .wrongCut
  else
    let some (position, digest) := delivered | throw .frameUnavailable
    if position ≠ cursor.through then throw .wrongCut else
      let predecessor := position - 1
      if position ≤ window.after ∨ (predecessor ≠ 0 ∧ predecessor ≤ window.after) then throw .frameUnavailable else
        let some expected := window.records[position - window.after - 1]? | throw .frameUnavailable
        match Recovery.Cursor.decide cursor.through position true (some (decide (expected.digest = digest))) with
        | .skip => pure (some digest)
        | .regressed => throw .journalRegressed
        | .apply | .gap => throw .frameUnavailable

private theorem held_page_slot_is_original {Value : Type} {original : Log.View (Log.StoredSlot Value)}
    (window : Log.Page original) {position : Nat} {expected : Log.StoredSlot Value}
    (afterStart : window.after < position)
    (selected : window.records[position - window.after - 1]? = some expected) :
    original.history[position - 1]? = some expected := by
  unfold Log.Page.records at selected
  simp only [List.getElem?_take, List.getElem?_drop] at selected
  split at selected
  · rwa [show window.after + (position - window.after - 1) = position - 1 by omega] at selected
  · cases selected

/-- Success at a nonzero cut agrees with the admitted coordinates and certifies the retained slot digest. -/
theorem held_evidence_identifies_original_slot {Value : Type} {original : Log.View (Log.StoredSlot Value)}
    (window : Log.Page original) (admitted cursor : Core.Cut) (recordedTime : Option Core.Time)
    (delivered : Option (Core.Pos × Core.Digest)) {digest : Core.Digest}
    (accepted : heldCutEvidence window admitted cursor recordedTime delivered = .ok (some digest)) :
    admitted = cursor ∧ cursor.through = window.through ∧
      delivered = some (admitted.through, digest) ∧
      ∃ slot, original.history[admitted.through - 1]? = some slot ∧ slot.digest = digest := by
  unfold heldCutEvidence at accepted
  split at accepted
  next wrong => simp at accepted
  next same =>
    have sameCut : admitted = cursor := Decidable.not_not.mp (not_or.mp same).1
    have samePage : cursor.through = window.through := (Decidable.not_not.mp (not_or.mp same).2).symm
    subst admitted
    split at accepted
    next zero =>
      split at accepted <;> simp [Pure.pure, Except.pure] at accepted
    next positive =>
      cases delivered with
      | none => cases accepted
      | some found =>
        obtain ⟨position, foundDigest⟩ := found
        dsimp only at accepted
        split at accepted
        next wrongPosition => simp at accepted
        next atCut =>
          have atCursor : position = cursor.through := Decidable.not_not.mp atCut
          subst position
          split at accepted
          next unavailable => simp at accepted
          next retained =>
            have afterStart := Nat.lt_of_not_ge (not_or.mp retained).1
            cases located : window.records[cursor.through - window.after - 1]? with
            | none =>
              rw [located] at accepted
              cases accepted
            | some expected =>
              rw [located] at accepted
              by_cases equalDigest : expected.digest = foundDigest
              · have skip := Recovery.Cursor.decide_skip_preserves_overlap cursor.through cursor.through true
                  positive (Nat.le_refl _)
                simp [equalDigest, skip, Pure.pure, Except.pure] at accepted
                exact ⟨rfl, samePage, by rw [accepted], expected,
                  held_page_slot_is_original window afterStart located, equalDigest.trans accepted⟩
              · have refused := Recovery.Cursor.rewrite_detected_window cursor.through cursor.through true (Nat.le_refl _)
                simp [equalDigest, refused] at accepted

/-- The read evidence names the raw Kafka record at the admitted incarnation and cut, including an inert record.
    The logical history keeps that digest as the retention floor advances. -/
theorem held_evidence_matches_raw_kafka {Value : Type}
    (raw : Core.Incarnation → Log.Port (Core.Digest × Log.Kafka.Record (Core.Entry Value))) (capturedAt : Nat)
    (admitted cursor : Core.Cut) (window : Log.Page ((Log.kafkaPort (raw cursor.incarnation)).view capturedAt))
    (recordedTime : Option Core.Time)
    (delivered : Option (Core.Pos × Core.Digest)) {digest : Core.Digest}
    (accepted : heldCutEvidence window admitted cursor recordedTime delivered = .ok (some digest)) :
    admitted = cursor ∧ ∀ later ≥ capturedAt,
      (((raw admitted.incarnation).view later).history[admitted.through - 1]?).map Prod.fst = some digest := by
  obtain ⟨boundCut, _, _, slot, inHistory, exactDigest⟩ :=
    held_evidence_identifies_original_slot window admitted cursor recordedTime delivered accepted
  subst admitted
  have retained := Log.storedSlot_keeps_digest ((raw cursor.incarnation).view capturedAt).history (cursor.through - 1)
  change (Log.storedSlots ((raw cursor.incarnation).view capturedAt).history)[cursor.through - 1]? =
    some slot at inHistory
  rw [inHistory, Option.map_some, exactDigest] at retained
  obtain ⟨record, present, _⟩ := Option.map_eq_some_iff.mp retained.symm
  refine ⟨rfl, ?_⟩
  intro later chronological
  obtain ⟨suffix, extendsLog⟩ := ((raw cursor.incarnation).grows chronological).1
  rw [← extendsLog, List.getElem?_append_left (List.getElem?_eq_some_iff.mp present).1]
  exact retained.symm

theorem changed_inert_frame_is_a_regression_at_held_cut :
    let first : Core.Digest := Vector.replicate 32 0
    let rewritten : Core.Digest := Vector.replicate 32 1
    let cut : Core.Cut := ⟨⟨first⟩, 1⟩
    let original : Log.View (Log.StoredSlot Unit) :=
      ⟨Log.storedSlots [(first, .barrier 1)], 0, Nat.zero_le _⟩
    let held : Log.Page original := ⟨0, 1, Nat.zero_le _, Nat.zero_le _, by decide_cbv⟩
    original.history[0]?.map Log.StoredSlot.entry = some none ∧
      heldCutEvidence held cut cut none (some (1, first)) = .ok (some first) ∧
      heldCutEvidence held cut cut none (some (1, rewritten)) = .error .journalRegressed ∧
      heldCutEvidence held cut cut none none = .error .frameUnavailable ∧
      heldCutEvidence held cut ⟨⟨rewritten⟩, 1⟩ none (some (1, first)) = .error .wrongCut := by
  repeat' constructor
  all_goals cbv

theorem held_evidence_needs_the_nonzero_predecessor :
    let digest : Core.Digest := Vector.replicate 32 0
    let cut : Core.Cut := ⟨⟨digest⟩, 2⟩
    let original : Log.View (Log.StoredSlot Unit) :=
      ⟨Log.storedSlots [(digest, .barrier 1), (digest, .barrier 1)], 0, Nat.zero_le _⟩
    let held : Log.Page original := ⟨1, 2, Nat.zero_le _, by decide, by decide_cbv⟩
    heldCutEvidence held cut cut none (some (2, digest)) = .error .frameUnavailable := by
  cbv

end RTDB.System.Default
