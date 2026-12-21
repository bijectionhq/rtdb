import RTDB.System.Multi.ExplicitCompaction
import RTDB.System.Multi.TwoFile
import RTDB.Reclaim.Compaction
import RTDB.System.Multi.ResidualReplay

set_option autoImplicit false

/-!
The native branch in maintenance/src/job.rs (plan_compaction_jobs) needs
two distinct names in actual sort order, no other eligible L0 or current
root L1, and no purge, pruning or erasure override.
RecencyMode::Partition must emit no historical partition.
The current file projection requires content correspondence separately.
It establishes neither a new registered root nor retirement authority.
-/

namespace RTDB.System.Multi.RewriteRefinement

open RTDB.Repr.Catalog.Pages (Bytes Codec)
open RTDB.Core.Resolve
open RecoveredImage.Compact (retry withdraw)
open CheckpointMaterial (Payload predecessor)
open ExplicitCompaction (after job file published)

variable {A E : Type}

/-- Read the sole live descriptor selected by the later catalog.
This is a file opening, not a new root for the earlier checkpoint. -/
def readOutput (hash : Bytes → Nat) (codec : Codec (Payload A E))
    (files : Nat → Option Bytes) (old tail digest : Nat) : Option (Payload A E) :=
  match (Repr.Catalog.publish (TableCommit.l0Hot old tail) 58 (job digest)).1.live with
  | [f] => RootOpening.readFile hash codec.decode files f
  | _ => none

theorem reopened (hash : Bytes → Nat) (codec : Codec (Payload A E))
    (files : Nat → Option Bytes) (old tail : Nat) (p : Payload A E)
    (stored : files 3 = some (codec.encode p)) :
    readOutput hash codec files old tail (hash (codec.encode p)) = some p := by
  unfold readOutput
  simp only [published, ExplicitCompaction.live]
  change RootOpening.readFile hash codec.decode files (file (hash (codec.encode p))) = _
  simp [RootOpening.readFile, file, stored, codec.decode_encode]

/-- At the unchanged planning snapshot the output encodes the complete
ordered group. No unflushed transaction is part of this comparison.
The input digests and the new descriptor use the same file codec. -/
theorem joint (version : E → Nat) (hash : Bytes → Nat) (codec : Codec (Payload A E))
    (files : Nat → Option Bytes) (db : Nat) (a b : Payload A E)
    (ok : TwoFile.valid version a b = true)
    (stored : files 3 = some (codec.encode (TwoFile.combine a b))) :
    let old := hash (codec.encode a)
    let tail := hash (codec.encode b)
    let digest := hash (codec.encode (TwoFile.combine a b))
    let media := some (MultiCatalog.tree db old tail, [a,b])
    TwoFile.openFiles version media = some (TwoFile.combine a b) ∧
    readOutput hash codec files old tail digest = TwoFile.openFiles version media := by
  intro old tail digest media
  have opened := TwoFile.opened version db old tail a b ok
  exact ⟨opened, (reopened hash codec files old tail _ stored).trans opened.symm⟩

/-- For canonical stored pages this content obligation is necessary,
even when the digest fails to distinguish two pages. A collision may
admit another page but cannot make distinct decoded pages equal. -/
theorem content_iff (version : E → Nat) (hash : Bytes → Nat) (codec : Codec (Payload A E))
    (files : Nat → Option Bytes) (db old tail : Nat) (a b actual : Payload A E)
    (ok : TwoFile.valid version a b = true) (stored : files 3 = some (codec.encode actual)) :
    readOutput hash codec files old tail (hash (codec.encode (TwoFile.combine a b))) =
      TwoFile.openFiles version (some (MultiCatalog.tree db old tail, [a,b])) ↔
      actual = TwoFile.combine a b := by
  rw [TwoFile.opened version db old tail a b ok]
  constructor
  · intro same
    unfold readOutput at same
    simp only [published, ExplicitCompaction.live] at same
    change RootOpening.readFile hash codec.decode files
      (file (hash (codec.encode (TwoFile.combine a b)))) = some (TwoFile.combine a b) at same
    unfold RootOpening.readFile at same
    rw [show files (file (hash (codec.encode (TwoFile.combine a b)))).name =
      some (codec.encode actual) from stored, Option.bind_some] at same
    split at same
    · rw [codec.decode_encode] at same
      exact Option.some.inj same
    · contradiction
  · rintro rfl
    exact reopened hash codec files old tail _ stored

/-- At the old root consume precisely the original controls, even when
comparing with a new layout. Keep the entire remaining word in order.
A later rewrite is not a substitute for the incorporated tail admission. -/
theorem residual {V : Type} (version : E → Nat) (hash : Bytes → Nat)
    (codec : Codec (Payload A E)) (files : Nat → Option Bytes) (db : Nat)
    (a b : Payload A E) (ok : TwoFile.valid version a b = true)
    (stored : files 3 = some (codec.encode (TwoFile.combine a b)))
    (items rest : RecoveredImage.Chunk V A) :
    let old := hash (codec.encode a)
    let tail := hash (codec.encode b)
    let digest := hash (codec.encode (TwoFile.combine a b))
    let media := some (MultiCatalog.tree db old tail, [a,b])
    let output := TableCommit.tailRecord tail
    (TwoFile.openFiles version media).bind (fun p =>
      (ResidualReplay.consume 51 53 output items).map (fun xs => (p, xs))) =
      (readOutput hash codec files old tail digest).map (fun p => (p, rest)) ↔
      items = Incorporation.controls 51 53 output ++ rest := by
  intro old tail digest media output
  obtain ⟨opened, same⟩ := joint version hash codec files db a b ok stored
  dsimp only [media, output]
  rw [same, opened, ← ResidualReplay.consume_exact]
  cases ResidualReplay.consume 51 53 (TableCommit.tailRecord tail) items <;> simp

/-- A later restore or erasure must still find the original units.
The same floor, availability and catch-up decision are supplied on both sides. -/
def inquiry (p : Payload A E) (suffix : List (Retained.Event A))
    (floor : Option Core.Time) (slot : Retained.Slot) (wanted : Core.Digest)
    (duration : Nat) (available caughtUp : Bool) :=
  retry floor slot wanted duration available caughtUp
    ((p.lookup slot).map fun row => withdraw row suffix)

theorem masked_slot (tx : Retained.Tx A) (unit wanted : Core.Digest) :
    let row := RecoveredImage.Compact.opened [unit] (DurableOutcome.Body.ofTx tx wanted none none)
    let retained : Payload A E := ⟨none, [(tx.request.slot, row)], []⟩
    let dropped : Payload A E := ⟨none, [], []⟩
    inquiry retained [.erase unit] none tx.request.slot wanted 0 true true =
      .unverifiable tx.pos ∧
    inquiry dropped [.erase unit] none tx.request.slot wanted 0 true true = .miss := by
  intro row retained dropped
  have hit : retained.lookup tx.request.slot = some row := by
    change (if tx.request.slot = tx.request.slot then some row else none) = some row
    rw [ite_eq_left rfl]
  have absent : dropped.lookup tx.request.slot = none := rfl
  unfold inquiry
  rw [hit, absent]
  exact ⟨(RecoveredImage.Compact.units_matter tx unit wanted).2.1, rfl⟩

/-- Both old lifetimes are still needed by a reader at the second
admission. Selecting files by today's live set would lose both. -/
theorem held (old tail digest : Nat) :
    let left := TableCommit.l0Hot old tail
    let right := after old tail digest
    left.live ≠ right.live ∧ left.life ≠ right.life ∧ left.applied ≠ right.applied ∧
    left.flushed = right.flushed ∧
    ∀ f ∈ left.live, Reclaim.Compaction.HasFileAt right 53 f ∧ f ∉ right.live := by
  intro left right
  refine ⟨fun h => ?_, fun h => ?_, fun h => ?_, rfl, ?_⟩
  · have impossible : (2 : Nat) = 1 := congrArg List.length h
    contradiction
  · have impossible : (2 : Nat) = 3 := congrArg List.length h
    contradiction
  · have impossible : (2 : Nat) = 3 := congrArg List.length h
    contradiction
  · intro f member
    change f ∈ [predecessor old, TableCommit.tailFile tail] at member
    change Reclaim.Compaction.HasFileAt right 53 f ∧ f ∉ [file digest]
    simp only [List.mem_cons, List.not_mem_nil, or_false] at member
    rcases member with rfl | rfl
    · exact ⟨⟨⟨predecessor old, 49, some 58⟩, List.mem_cons_self .., rfl,
        (Reclaim.Compaction.life_interval ..).mpr (by decide)⟩,
        by simp [predecessor, file]⟩
    · exact ⟨⟨⟨TableCommit.tailFile tail, 53, some 58⟩, List.mem_cons_of_mem _ (List.mem_cons_self ..),
        rfl, (Reclaim.Compaction.life_interval ..).mpr (by decide)⟩,
        by simp [TableCommit.tailFile, file]⟩

#print axioms reopened
#print axioms joint
#print axioms content_iff
#print axioms residual
#print axioms masked_slot
#print axioms held

end RTDB.System.Multi.RewriteRefinement
