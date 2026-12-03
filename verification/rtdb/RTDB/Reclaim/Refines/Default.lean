import RTDB.Reclaim.CatalogAdmissionFloor
import RTDB.Reclaim.GenerationRetention
import RTDB.Reclaim.ReplicaHoldClose
import RTDB.Reclaim.SnapshotOwnership
import RTDB.Reclaim.Interval
import RTDB.Reclaim.Log

namespace RTDB.Reclaim.Refines.Default

def CatalogEdge (database : Incarnation) (life : Name → Life) : EdgeRel := fun src object =>
  ∃ cut, src = .cut ⟨database, cut⟩ ∧ (life object).contains cut

theorem lifetime_edge_exact {database : Incarnation} {life : Name → Life} {object : Name} {lo hi : Position}
    (valid : ∀ finish, (life object).retired = some finish → (life object).first < finish) :
    intervalLive (life object) lo hi ↔
      ∃ cut, lo ≤ cut ∧ cut ≤ hi ∧ CatalogEdge database life (.cut ⟨database, cut⟩) object := by
  rw [interval_reach_iff valid]
  simp [CatalogEdge]

theorem protected_suffix_survives_trim {s : State} {id : RootId} {checkpoint : Position}
    (closure : ClosureComplete s id checkpoint) {p : Position} (later : checkpoint < p)
    (applied : p ≤ s.head) : trimBound s < p :=
  Nat.lt_of_not_ge (recovery_not_trimmed closure later applied)

def generationRoots (database : Incarnation) (inventory : GenerationRetention.State) : Names :=
  fun name => ∃ cut, GenerationRetention.entitled inventory cut ∧ name = .cut ⟨database, cut⟩

theorem held_generation_dependency {database : Incarnation} {inventory : GenerationRetention.State}
    {dependencies : GenerationRetention.Dependencies} {edges : EdgeRel} {cut : Position}
    {object : GenerationRetention.Object} {publication : Name}
    (safe : GenerationRetention.safe dependencies inventory)
    (held : GenerationRetention.entitled inventory cut) (needs : dependencies cut object)
    (edge : edges (.cut ⟨database, cut⟩) publication) :
    Reach edges (generationRoots database inventory) publication ∧
      inventory.present object ∧ ¬ inventory.pendingDeletion object :=
  ⟨.edge (.seed ⟨cut, held, rfl⟩) edge, safe cut object held needs⟩

def replicaRoots {Reader : Type} (registry : ReplicaHoldClose.Registry Reader) : Names :=
  fun name => ∃ reader position, registry.holds reader = some position ∧ name = .pos position

theorem close_replica_preserves_other_roots {Reader : Type} [DecidableEq Reader]
    (registry : ReplicaHoldClose.Registry Reader) {closing other : Reader} {position : Position}
    (retained : registry.holds other = some position) (distinct : other ≠ closing) :
    replicaRoots (ReplicaHoldClose.close registry closing) (.pos position) := by
  refine ⟨other, position, ?_, rfl⟩
  rw [(ReplicaHoldClose.close_consumes_only_its_hold registry closing).2 other distinct]
  exact retained

def snapshotRoots (snapshot : SnapshotOwnership.State) (objects : Names) : Names :=
  fun name => (snapshot.published = true ∨ snapshot.readers > 0) ∧ objects name

theorem retained_snapshot_is_reachable {initial current : SnapshotOwnership.State}
    {edges : EdgeRel} {objects : Names} {name : Name}
    (valid : SnapshotOwnership.Valid initial) (history : SnapshotOwnership.History initial current)
    (readers : current.readers > 0) (object : objects name) :
    Reach edges (snapshotRoots current objects) name ∧ current.released = false :=
  ⟨.seed ⟨Or.inr readers, object⟩, SnapshotOwnership.retained_readers_prevent_final_release valid history readers⟩

def catalogRoots (database : Incarnation) (inventory : CatalogAdmissionFloor.Ledger) : Names :=
  fun name => ∃ cut, some cut ∈ inventory.readers ∧ name = .cut ⟨database, cut⟩

theorem catalog_floor_keeps_admitted_dependency {database : Incarnation}
    {initial current : CatalogAdmissionFloor.Ledger} {edges : EdgeRel} {cut : Position} {name : Name}
    (consistent : CatalogAdmissionFloor.consistent initial)
    (history : CatalogAdmissionFloor.Reachable initial current)
    (reader : some cut ∈ current.readers) (dependency : edges (.cut ⟨database, cut⟩) name) :
    CatalogAdmissionFloor.permits current.floor (some cut) ∧
      Reach edges (catalogRoots database current) name :=
  ⟨CatalogAdmissionFloor.any_history_preserves_held_readers consistent history (some cut) reader,
    .edge (.seed ⟨cut, reader, rfl⟩) dependency⟩

end RTDB.Reclaim.Refines.Default
