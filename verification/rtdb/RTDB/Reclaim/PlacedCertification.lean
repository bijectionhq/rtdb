import Std

/-!
**No shipped code makes these decisions.** The placed reclaim register is deleted. A puncture now rests on the root that the keeper
checkpoint covers (shell `frame-commitment`). The files and functions named below are gone.

Placed reclaim certification (`reclaim/src/collection/placed.rs` `insert`, `PlacedHistory::{arm, clip}`,
`PlacedReclaim::{authorize_clip, authorize_disposal}` and `Clip::permits_puncture`, with the writer's
`certify_replica`, `certify_parked_checkpoint` and `cut_evidence` puncture loop).

Each register change is a compare-and-swap on the observed revision, and certified evidence is inserted at a
position at most once: a different value at an occupied position is refused, so a later readback never
replaces a frame's leaf, a catalog digest or an intake cut. A clip punctures a replica prefix only under a
checkpoint at or after its end that carries the root's own digest, with every frame present and every erase
whose ledger entry the prefix holds acknowledged by that checkpoint and covered by the keeper's masking
position. Each punctured record is the certified frame with its own unit leaf and digest.
-/

namespace RTDB.Reclaim.PlacedCertification

variable {V Seal Digest : Type}

/-- `insert`: a vacant position takes the value, an occupied one accepts only the same value. -/
def insertOnce [DecidableEq V] (stored : Nat → Option V) (slot : Nat) (value : V) : Option (Nat → Option V) :=
  match stored slot with
  | none => some (fun position => if position = slot then some value else stored position)
  | some previous => if previous = value then some stored else none

theorem insert_once_never_replaces [DecidableEq V] {stored next : Nat → Option V} {slot : Nat} {value : V}
    (inserted : insertOnce stored slot value = some next) :
    next slot = some value ∧ (∀ position, position ≠ slot → next position = stored position) ∧
      ∀ previous, stored slot = some previous → previous = value := by
  unfold insertOnce at inserted
  cases held : stored slot with
  | none =>
    simp only [held, Option.some.injEq] at inserted
    subst inserted
    refine ⟨by simp, fun position other => by simp [other], fun previous recorded => ?_⟩
    cases recorded
  | some previous =>
    simp only [held] at inserted
    by_cases same : previous = value
    · rw [ite_eq_left same] at inserted
      simp only [Option.some.injEq] at inserted
      subst inserted
      refine ⟨by rw [held, same], fun _ _ => rfl, fun earlier recorded => ?_⟩
      simp only [Option.some.injEq] at recorded
      rw [← recorded, same]
    · rw [ite_eq_right same] at inserted
      cases inserted

/-- A readback at an occupied position with a different leaf is refused. -/
theorem a_different_leaf_at_a_certified_position_is_refused [DecidableEq V] {stored : Nat → Option V}
    {slot : Nat} {previous value : V} (held : stored slot = some previous) (different : previous ≠ value) :
    insertOnce stored slot value = none := by
  unfold insertOnce
  simp only [held]
  exact ite_eq_right different

/-- An erase armed in the placed history. -/
structure Arm where
  acknowledgement : Nat
  ledgerEntry : Nat

/-- The parts of `PlacedHistory` a clip and a puncture read. -/
structure Placed (Seal Digest : Type) where
  prefixThrough : Nat
  lastErase : Nat
  frames : Nat → Option (Seal × Digest)
  catalogs : Nat → Option Digest
  arms : List Arm

/-- `covers_replica`: the frames in `after + 1..=through` number `through - after`, so every position has one. -/
abbrev coversReplica (h : Placed Seal Digest) (after through : Nat) : Prop :=
  h.prefixThrough ≤ after ∧ after ≤ through ∧ ∀ p, after < p → p ≤ through → (h.frames p).isSome = true

/-- `PlacedHistory::clip` accepts. -/
abbrev clipAdmits (h : Placed Seal Digest) (after through cut : Nat) (digest : Digest) (masking : Nat) : Prop :=
  through ≤ cut ∧ h.catalogs cut = some digest ∧ coversReplica h after through ∧ h.lastErase ≤ masking ∧
    ∀ arm ∈ h.arms, arm.ledgerEntry ≤ through → arm.acknowledgement ≤ cut ∧ arm.ledgerEntry ≤ masking

/-- `Clip::permits_puncture`. -/
abbrev permitsPuncture (h : Placed Seal Digest) (first through position : Nat) («seal» : Seal) (digest : Digest) :
    Prop :=
  first ≤ position ∧ position ≤ through ∧ h.frames position = some («seal», digest)

/-- A punctured record is the certified frame with its own leaf and digest, below the checkpoint, and every
erase whose ledger entry is at or before it was acknowledged by that checkpoint and is masked. -/
theorem a_punctured_record_is_certified {h : Placed Seal Digest} {after through cut first position masking : Nat}
    {checkpoint : Digest} {«seal» : Seal} {digest : Digest}
    (clipped : clipAdmits h after through cut checkpoint masking)
    (permitted : permitsPuncture h first through position «seal» digest) :
    h.frames position = some («seal», digest) ∧ position ≤ cut ∧ h.catalogs cut = some checkpoint ∧
      ∀ arm ∈ h.arms, arm.ledgerEntry ≤ position → arm.acknowledgement ≤ cut ∧ arm.ledgerEntry ≤ masking := by
  obtain ⟨ended, anchored, _, _, arms⟩ := clipped
  obtain ⟨_, within, framed⟩ := permitted
  refine ⟨framed, Nat.le_trans within ended, anchored, fun arm member entry => ?_⟩
  exact arms arm member (Nat.le_trans entry within)

/-- The mutant clip that permits a checkpoint before an erase's acknowledgement. -/
abbrev clipAdmitsWithoutAcknowledgement (h : Placed Seal Digest) (after through cut : Nat) (digest : Digest)
    (masking : Nat) : Prop :=
  through ≤ cut ∧ h.catalogs cut = some digest ∧ coversReplica h after through ∧ h.lastErase ≤ masking ∧
    ∀ arm ∈ h.arms, arm.ledgerEntry ≤ through → arm.ledgerEntry ≤ masking

/-- An erase at position 1 acknowledged only at 5, under a checkpoint at 1. -/
def earlyCheckpoint : Placed Unit Unit where
  prefixThrough := 0
  lastErase := 0
  frames := fun _ => some ((), ())
  catalogs := fun _ => some ()
  arms := [{ acknowledgement := 5, ledgerEntry := 1 }]

theorem the_mutant_clips_under_a_checkpoint_before_the_acknowledgement :
    clipAdmitsWithoutAcknowledgement earlyCheckpoint 0 1 1 () 1 ∧ ¬ clipAdmits earlyCheckpoint 0 1 1 () 1 := by
  constructor
  · refine ⟨Nat.le_refl 1, rfl, ⟨Nat.le_refl 0, Nat.zero_le 1, fun _ _ _ => rfl⟩, Nat.zero_le 1, ?_⟩
    intro arm member _
    rw [List.mem_singleton.mp member]
    exact Nat.le_refl 1
  · intro clipped
    have acknowledged := (clipped.2.2.2.2 { acknowledgement := 5, ledgerEntry := 1 }
      (List.mem_singleton.mpr rfl) (Nat.le_refl 1)).1
    exact absurd acknowledged (by decide)

/-- `PlacedHistory::arm`: the ledger entry at or before the receipt, acknowledged later by the frame holding
the acknowledgement's own digest. -/
abbrev armAdmits (h : Placed Seal Digest) (acknowledgement receipt ledgerEntry : Nat) (digest : Digest) : Prop :=
  ledgerEntry ≤ receipt ∧ receipt < acknowledgement ∧ ∃ «seal», h.frames acknowledgement = some («seal», digest)

theorem an_armed_erase_is_acknowledged_after_its_ledger_entry {h : Placed Seal Digest}
    {acknowledgement receipt ledgerEntry : Nat} {digest : Digest}
    (armed : armAdmits h acknowledgement receipt ledgerEntry digest) : ledgerEntry < acknowledgement :=
  Nat.lt_of_le_of_lt armed.1 armed.2.1

/-- A terminal disposal without a checkpoint: a zero cut, or intake recorded at exactly the cut with every
replica frame through it. -/
abbrev disposalCertified (h : Placed Seal Digest) (sourceAt : Nat → Bool) (cut : Nat) : Prop :=
  cut = 0 ∨ (sourceAt cut = true ∧ coversReplica h 0 cut)

theorem intake_only_at_an_earlier_cut_cannot_certify_disposal {h : Placed Seal Digest}
    {sourceAt : Nat → Bool} {cut : Nat} (positive : cut ≠ 0) (missing : sourceAt cut = false) :
    ¬ disposalCertified h sourceAt cut := by
  rintro (zero | ⟨recorded, _⟩)
  · exact positive zero
  · rw [missing] at recorded
    cases recorded

end RTDB.Reclaim.PlacedCertification
