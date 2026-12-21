import RTDB.Repr.Catalog.Bounded
import RTDB.System.Multi.MultiRoot

set_option autoImplicit false

namespace RTDB.System.Multi.NativeRecord

open RTDB.Repr.Catalog
open TableCommit (First L0 tailFile tailRecord l0Hot)
open CheckpointMaterial (before predecessor boundaryOutput)

noncomputable section
set_option maxRecDepth 8192
set_option maxHeartbeats 2000000

/-- Names in File.objects order for write_l0, before any derivation or backfill.
The section list projects only object names, omitting identity and generation. -/
structure Extras where
  metadata : Nat
  sections : List Nat
  unitSet : Option Nat

/-- A nonempty L0 with a present position range.
Names stand for scoped object identities and the token for the whole descriptor body.
The stored data digest need not digest the plaintext Arrow file. -/
structure Output where
  data : Nat × Nat
  token : Nat
  first : Nat
  last : Nat
  extras : Extras

def Output.file (o : Output) : File :=
  ⟨o.data.1, o.data.2, o.token, o.first, o.last, true⟩

def Output.keys (o : Output) : List Nat :=
  o.data.1 :: o.extras.metadata :: (o.extras.sections ++ o.extras.unitSet.toList)

/-- Original flush_cut branch after native file validation.
PublishRecord::new compares the projected data references in order.
The other kernel fields are copied unchanged from the plan.
No erase absorption, marker drop, horizon, cold or derived change occurs here. -/
def record (oid lower through : Nat) (refs : List (Nat × Nat)) (o : Output) :
    Option (TableCommit.Entry × List Nat) :=
  if refs = [o.data] then
    some ((oid, ⟨through, [], some ⟨lower, through⟩, [o.file], none, none⟩), o.keys)
  else none

def upload (oid lower through : Nat) (o : Output) :=
  record oid lower through [o.data] o

def ofRun (r : FrozenGroup.Run) (metadata : Nat) (unitSet : Option Nat) : Output :=
  ⟨(r.target.name, r.target.digest), r.target.descriptor, r.first, r.last,
    ⟨metadata, r.target.sections.map FrozenGroup.Section.object, unitSet⟩⟩

/-- In particular, section names come from the same run as the rows.
The trie frontier can exceed the last measured row. -/
theorem run_record (r : FrozenGroup.Run) (through metadata : Nat) (unitSet : Option Nat) :
    upload r.target.oid r.target.flushed through (ofRun r metadata unitSet) =
      some (r.entry through, r.target.name :: metadata ::
        (r.target.sections.map FrozenGroup.Section.object ++ unitSet.toList)) := by
  unfold upload record
  rw [ite_eq_left rfl] <;> rfl

theorem wrong_refs (oid lower through : Nat) (refs : List (Nat × Nat)) (o : Output)
    (different : refs ≠ [o.data]) : record oid lower through refs o = none :=
  ite_eq_right different

/-- Only the batch projection uses the first and last frozen positions this way.
For another table the last row can precede the upper frontier. -/
theorem batch_projection (oid lower through : Nat) (o : Output) (positions : List Nat)
    (first : positions.head? = some o.first) (last : positions.getLast? = some o.last)
    (starts : lower < o.first) (ends : o.last = through) :
    upload oid lower through o =
      (TableCommit.cutUpload oid o.data.1 o.data.2 o.token lower (some through) positions).map
        (fun entry => (entry, o.keys)) := by
  subst through
  simp [upload, record, TableCommit.cutUpload, first, last, guard, starts, Output.file]

def earlier (old : Nat) (prior : Extras) : Output := ⟨(1, old), 1, 42, 46, prior⟩
def later (tail : Nat) (fresh : Extras) : Output := ⟨(2, tail), 2, 48, 48, fresh⟩

def installed (old tail : Nat) : Bounded.State :=
  let initial := (Bounded.step {} 49 (.publication (boundaryOutput old))).1
  (Bounded.step initial 53 (.publication (tailRecord tail))).1

/-- Two admissions of one table, with separate physical dependencies.
The equalities identify the modeled entries, without turning a file receipt
into evidence of IO for the keys on the right. -/
theorem ordinary_pair {old tail : Nat} (a : First old) (b : L0 old tail)
    (prior fresh : Extras) :
    upload 1 0 46 (earlier old prior) =
      (a.work.commit a.reserve {} (TableCommit.boundaryUpload old)).map
        (fun entry => (entry, (earlier old prior).keys)) ∧
    upload 1 (before old).flushed 48 (later tail fresh) =
      (b.work.commit b.reserve (before old) (TableCommit.frozenUpload old tail)).map
        (fun entry => (entry, (later tail fresh).keys)) ∧
    (installed old tail).live = (l0Hot old tail).live ∧
    (installed old tail).life = [⟨predecessor old, 49, none⟩, ⟨tailFile tail, 53, none⟩] ∧
    (installed old tail).flushed = 48 := by
  rw [a.committed, b.committed]
  unfold upload record
  rw [ite_eq_left rfl, ite_eq_left rfl]
  exact ⟨rfl, rfl, rfl, rfl, rfl⟩

/-- Read the clock record back from the suffix used for the root.
The clock target in FrozenGroup.tail has no inline sections. -/
theorem root_record {R : Type} (r : ProducedSuffix.L0 R) (prior : Extras) (metadata : Nat)
    (unitSet : Option Nat) :
    let fresh : Extras := ⟨metadata, [], unitSet⟩
    upload 1 0 46 (earlier r.material.oldDigest prior) =
      (r.readTable r.nine).map (fun entry => (entry, (earlier r.material.oldDigest prior).keys)) ∧
    upload 1 46 48 (later r.material.fileDigest fresh) =
      (r.readTable (MultiRoot.rows r 13)).map (fun entry =>
        (entry, 2 :: metadata :: unitSet.toList)) ∧
    CheckpointMaterial.required (MultiRoot.catalog r) =
      (installed r.material.oldDigest r.material.fileDigest).live := by
  intro fresh
  have pair := ordinary_pair r.gates.a r.gates.b prior fresh
  have first := pair.1
  rw [r.gates.a.committed] at first
  have nine : r.readTable r.nine = some r.gates.a.entry := by
    rw [ProducedSuffix.L0.readTable, r.readNine] <;> rfl
  have read : r.readTable (MultiRoot.rows r 13) =
      some (1, tailRecord r.material.fileDigest) := r.admitted.1
  have entry := pair.2.1
  rw [r.gates.b.committed] at entry
  have live := (MultiRoot.frozen_group r).2.1
  rw [read] at live
  change some (l0Hot r.material.oldDigest r.material.fileDigest).live =
    some (CheckpointMaterial.required (MultiRoot.catalog r)) at live
  rw [nine, read]
  exact ⟨first, entry, (Option.some.inj live).symm.trans pair.2.2.1.symm⟩

/-- A rival descriptor adds a section while keeping the data reference.
The token changes with the body. This is a retry observation, not permission
to reuse an allocation or publish the rival. -/
def rival (tail metadata sectionKey : Nat) : Output :=
  ⟨(2, tail), 3, 48, 48, ⟨metadata, [sectionKey], none⟩⟩

theorem section_separation (old tail : Nat) :
    let plain := later tail ⟨4, [], none⟩
    let indexed := rival tail 4 5
    let changed := { tailRecord tail with outputs := [indexed.file] }
    record 1 46 48 [plain.data] indexed = some ((1, changed), [2, 4, 5]) ∧
    5 ∉ plain.keys ∧ 5 ∈ indexed.keys ∧
    Bounded.step (installed old tail) 54 (.publication changed) =
      (installed old tail, .alreadyApplied) ∧
    indexed.file ∉ (installed old tail).live := by
  dsimp only
  refine ⟨?_, ?_, ?_, rfl, ?_⟩
  · unfold record
    rw [ite_eq_left (show [(later tail ⟨4, [], none⟩).data] = [(rival tail 4 5).data] from rfl)] <;> rfl
  · change 5 ∉ ([2, 4] : List Nat)
    decide
  · change 5 ∈ ([2, 4, 5] : List Nat)
    decide
  · change (rival tail 4 5).file ∉ [predecessor old, tailFile tail]
    simp [rival, Output.file, predecessor, tailFile]

/-- Losing only the section can preserve a successful data read.
The store is already scoped to a lineage. Presence alone says nothing
about the integrity or readability of auxiliary objects. -/
theorem missing_section {P : Type} (hash : Pages.Bytes → Nat) (codec : Pages.Codec P)
    (value : P) (objects : Nat → Option Pages.Bytes)
    (data : objects 2 = some (codec.encode value)) (metadata : objects 4 ≠ none)
    (lost : objects 5 = none) :
    let digest := hash (codec.encode value)
    let plain := later digest ⟨4, [], none⟩
    let indexed := rival digest 4 5
    (objects indexed.file.name).bind (fun bytes =>
      Pages.read hash codec ⟨(), indexed.file.name, indexed.file.digest⟩
        (indexed.file.name, bytes)) = some value ∧
    (∀ key ∈ plain.keys, objects key ≠ none) ∧
    ¬ (∀ key ∈ indexed.keys, objects key ≠ none) := by
  simp [later, rival, Output.file, Output.keys, Pages.read, data, codec.decode_encode,
    metadata, lost]

end

end RTDB.System.Multi.NativeRecord
