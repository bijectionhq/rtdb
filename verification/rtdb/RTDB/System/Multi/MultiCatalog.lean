import RTDB.System.Multi.RootOpening
import RTDB.System.Multi.TableCommit

set_option autoImplicit false

namespace RTDB.System.Multi.MultiCatalog

open _root_.Logkeeper.Composition
open RTDB.Log.RootStore (RootPolicy RootWitness)
open RTDB.Repr.Catalog.Pages
open CheckpointMaterial (Tree Encoding predecessor before required)
open TableCommit (tailRecord tailFile)
open RootOpening
open RecoveredImage (Header)

def live (old tail : Nat) :=
  Repr.Catalog.applyPublication (before old) 53 (tailRecord tail)

/-- One clock table, two ordered descriptor leaves in the new catalog space.
The boundary tree at six still names pages 12 and 13. -/
def tree (db old tail : Nat) : Tree :=
  ⟨(db, 11), [⟨(1, (live old tail).flushed), 22,
    [⟨0, 23, predecessor old⟩, ⟨1, 24, tailFile tail⟩]⟩]⟩

theorem required_eq (db old tail : Nat) :
    required (tree db old tail) = [predecessor old, tailFile tail] := rfl

theorem closure (db old tail : Nat) (objects : Repr.Catalog.Cold.Objects) :
    let t := tree db old tail
    Repr.Catalog.publish (before old) 53 (tailRecord tail) = (live old tail, .applied) ∧
    (live old tail).life = [⟨predecessor old, 49, none⟩, ⟨tailFile tail, 53, none⟩] ∧
    required t = (live old tail).live ∧
    (required t).map (fun f => (f.first, f.last)) = [(42, 46), (48, 48)] ∧
    required (CheckpointMaterial.tree db 6 1 (predecessor old)) ++ [tailFile tail] = required t ∧
    ∀ f, f ∈ required t ↔ Repr.Catalog.Cold.reachable objects ⟨live old tail, []⟩ f := by
  intro t
  refine ⟨rfl, rfl, rfl, rfl, rfl, ?_⟩
  intro f
  change f ∈ [predecessor old, tailFile tail] ↔ f ∈ [predecessor old, tailFile tail] ∨
    ∃ k runs, (k, runs) ∈ ([] : List Repr.Catalog.Cold.Summary) ∧ objects k = some runs ∧ f ∈ runs
  simp

variable {D P : Type} [DecidableEq D] {hash : Bytes → Nat} {enc : Encoding}
  {db old tail mask floor : Nat} {files : Nat → Option Bytes}
  {pages : CheckpointPages Nat} {codec : Codec P} {a b : P}

theorem references (db old tail : Nat) (hash : Bytes → Nat) (enc : Encoding) :
    let t := tree db old tail
    let refs : Table Nat Nat Nat :=
      [⟨0, 23, hash (enc.leaf.encode (predecessor old))⟩,
       ⟨1, 24, hash (enc.leaf.encode (tailFile tail))⟩]
    topOf hash enc t = ((db, 11), [⟨(1, 48), 22, hash (enc.table.encode refs)⟩]) ∧
    (checkpointPages hash enc t).tables =
      [((22, enc.table.encode refs), [(23, enc.leaf.encode (predecessor old)),
        (24, enc.leaf.encode (tailFile tail))])] ∧
    restore hash enc (rootDigest hash enc t) (checkpointPages hash enc t) = some t :=
  ⟨rfl, rfl, pages_roundtrip hash enc _⟩

variable {disk : Log.RootStore.RootDisk Nat D (Header D)} {policy : RootPolicy Nat D}
  {digest : Header D → D} {noRoot : D} {candidate : RootWitness Nat D}
  {obj : Log.RootStore.Object Nat D (Header D)}

theorem selected_pair {reader : Header D → Option (Tree × List P)} {t : Tree}
    (opened : Log.RootStore.Opens disk policy digest noRoot candidate reader (t, [a, b])) :
    selected disk candidate.ref reader = some (t, [a, b]) := by
  obtain ⟨o, found, _, read⟩ := opened
  simp [selected, found, read]

/-- All three media queries use the same lineage.
The register compares full tags before projecting the winning catalog name. -/
theorem open_pair (project : D → Nat) (lineage : Nat)
    (trees : Nat → Option (CheckpointPages Nat)) (objects : Nat → Nat → Option Bytes)
    (access : Nat → Repr.Catalog.Cold.Storage)
    (transfer : Log.RootStore.Transfer disk policy digest noRoot candidate obj)
    (scope : candidate.ref.db = db) (cut : candidate.ref.through = 11)
    (current : candidate.ref.lastMasking = mask) (held : floor ≤ 11)
    (headerCut : obj.bytes.through = 11) (headerMask : obj.bytes.mask = mask)
    (winner : Option D) (won : winner = some obj.bytes.catalog)
    (named : project obj.bytes.catalog = rootDigest hash enc (tree db old tail))
    (retained : trees lineage = some (checkpointPages hash enc (tree db old tail)))
    (baseDigest : old = hash (codec.encode a)) (tailDigest : tail = hash (codec.encode b))
    (baseKept : objects lineage 1 = some (codec.encode a))
    (tailKept : objects lineage 2 = some (codec.encode b))
    (baseAccess : Repr.Catalog.Cold.follow (access lineage) db 0 (predecessor old) =
      .opened (predecessor old))
    (tailAccess : Repr.Catalog.Cold.follow (access lineage) db 0 (tailFile tail) =
      .opened (tailFile tail)) :
    Log.RootStore.Opens disk policy digest noRoot candidate
      (directRead (access lineage) db (fromRegister project hash enc codec.decode
        candidate.ref.db candidate.ref.through candidate.ref.lastMasking floor winner
        (trees lineage) (objects lineage))) (tree db old tail, [a, b]) := by
  apply transfer.opened
  have bounded := transfer.completed.1.2.1
  rw [cut, current] at bounded
  rw [scope, cut, current]
  let t := tree db old tail
  have restored := pages_roundtrip hash enc (tree db old tail)
  unfold rootDigest at restored named
  have payloads : (required t).mapM (readFile hash codec.decode (objects lineage)) =
      some [a, b] := by
    rw [required_eq]
    simp [readFile, predecessor, tailFile, baseKept, tailKept, baseDigest, tailDigest,
      codec.decode_encode]
  have decoded : fromRegister project hash enc codec.decode db 11 mask floor winner
      (trees lineage) (objects lineage) obj.bytes = some (t, [a, b]) := by
    unfold fromRegister
    rw [ite_eq_left won, retained]
    have coordinates : (tree db old tail).metadata = (db, 11) := rfl
    unfold t at payloads
    simp [openRegistered, openAt, headerCut, headerMask, bounded, held, won, named,
      restored, coordinates, payloads, t]
  simp [directRead, decoded, t, required_eq, baseAccess, tailAccess]

/-- On independently fetched pages, successful traversal determines both objects.
Only compare bytes actually found at each of the two names. -/
theorem bound_pair {h : Header Nat} {winner : Option Nat} {actual : Tree} {ps : List P}
    (named : h.catalog = rootDigest hash enc (tree db old tail))
    (binding : DigestInjective hash (checkpointPages hash enc (tree db old tail)) pages)
    (baseDigest : old = hash (codec.encode a)) (tailDigest : tail = hash (codec.encode b))
    (baseBound : ∀ x, files 1 = some x → hash x = old → x = codec.encode a)
    (tailBound : ∀ x, files 2 = some x → hash x = tail → x = codec.encode b)
    (opened : openRegistered hash enc codec.decode db 11 mask floor winner pages files h =
      some (actual, ps)) :
    actual = tree db old tail ∧ files 1 = some (codec.encode a) ∧
      files 2 = some (codec.encode b) ∧ ps = [a, b] := by
  obtain ⟨same, _, read⟩ := successful (tag := id) (h := h) (decode := codec.decode)
    (winner := winner) (db := db) (through := 11) (mask := mask) (floor := floor)
    (files := files) named (fun eq => eq) binding opened
  rw [required_eq] at read
  cases first : files 1 with
  | none => simp [readFile, predecessor, first] at read
  | some x =>
    by_cases valid : hash x = old
    · have eq := baseBound x first valid
      subst x
      cases second : files 2 with
      | none => simp [readFile, predecessor, tailFile, first, second, baseDigest, codec.decode_encode] at read
      | some y =>
        by_cases ok : hash y = tail
        · have eq := tailBound y second ok
          subst y
          refine ⟨same, rfl, rfl, ?_⟩
          simpa [readFile, predecessor, tailFile, first, second, baseDigest, tailDigest,
            codec.decode_encode] using read.symm
        · simp [readFile, predecessor, tailFile, first, second, baseDigest, codec.decode_encode, ok] at read
    · simp [readFile, predecessor, first, valid] at read

theorem missing_or_swapped {h : Header Nat} {winner : Option Nat} (decode : Bytes → Option P)
    (named : h.catalog = rootDigest hash enc (tree db old tail))
    (binding : DigestInjective hash (checkpointPages hash enc (tree db old tail)) pages)
    (lost : files 1 = none ∨ ∃ x, files 1 = some x ∧ hash x = tail ∧ tail ≠ old)
    (sketch : Nat × Nat) (held : Option Bytes) :
    openRegistered hash enc decode db 11 mask floor winner pages files h = none ∧
      reconcileUnsealedSketch sketch.1 held sketch none = some (some sketch) := by
  refine ⟨?_, an_unreadable_sketch_page_keeps_its_announced_sealed_reference sketch held⟩
  cases opened : openRegistered hash enc decode db 11 mask floor winner pages files h with
  | none => rfl
  | some pair =>
    obtain ⟨actual, ps⟩ := pair
    have read := (successful (tag := id) (h := h) (decode := decode)
      (winner := winner) (db := db) (through := 11) (mask := mask) (floor := floor)
      (files := files) named (fun eq => eq) binding opened).2.2
    rw [required_eq] at read
    rcases lost with missing | ⟨x, found, swapped, distinct⟩
    · simp [readFile, predecessor, missing] at read
    · simp [readFile, predecessor, found, swapped, distinct] at read

#print axioms closure
#print axioms references
#print axioms selected_pair
#print axioms open_pair
#print axioms bound_pair
#print axioms missing_or_swapped

end RTDB.System.Multi.MultiCatalog
