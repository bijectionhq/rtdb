import RTDB.Erase.Reclamation
import RTDB.Reclaim.Log
import RTDB.Recovery.Cover

namespace RTDB.Recovery.Cover

open RTDB.Reclaim

structure LedgerProtects (ledger : State) (physical : Physical ledger)
    (base : AnnouncedBase Core.ObjectName Core.KeyName) (id : RootId) (root : Root) : Prop where
  live : ledger.live id root
  owner : root.owner = .recovery base.position
  known : ledger.known root.target
  image : .obj base.edges.imageRoot ∈ root.target.names
  written : physical.put (.obj base.edges.imageRoot)
  suffix : root.target.suffix = some (base.edges.through + 1)
  exactHead : base.edges.head = ledger.head
  keys : ∀ key ∈ base.edges.keys, Reach ledger.edges (ledger.expand root.target) (.key key)

theorem always_recoverable_from_ledger (ledger : State) (physical : Physical ledger)
    (valid : ledger.inv) (liveRoots : List (AnnouncedBase Core.ObjectName Core.KeyName))
    (trimCoverage : ledger.floor + 1 = 1 ∨
      ∃ base ∈ liveRoots, CoversRetained base (ledger.floor + 1) ledger.head)
    (rooted : ∀ base ∈ liveRoots, ∃ id root, LedgerProtects ledger physical base id root) :
    ledger.floor + 1 = 1 ∨ ∃ base ∈ liveRoots,
      CoversRetained base (ledger.floor + 1) ledger.head ∧
      physical.present (.obj base.edges.imageRoot) ∧
      (∀ position, base.edges.through < position → position ≤ ledger.head → ledger.floor < position) ∧
      (∀ key ∈ base.edges.keys, ¬ ledger.closed (.key key)) := by
  refine always_recoverable (ledger.floor + 1) ledger.head liveRoots
    (fun image => physical.present (.obj image)) (fun position => ledger.floor < position)
    (fun key => ¬ ledger.closed (.key key)) trimCoverage ?_ ?_ ?_
  · intro base member
    obtain ⟨id, root, proof⟩ := rooted base member
    have reachable : ledger.reach (.obj base.edges.imageRoot) :=
      .seed (Or.inr (Or.inr ⟨id, root, proof.live, Or.inl proof.image⟩))
    exact live_roots_present valid physical reachable proof.written
  · intro base member position covered
    obtain ⟨id, root, proof⟩ := rooted base member
    have closure : ClosureComplete ledger id base.edges.through :=
      ⟨⟨root, base.position, proof.live, proof.owner, proof.suffix, proof.known⟩⟩
    obtain ⟨later, bounded⟩ := covered
    rw [proof.exactHead] at bounded
    exact Nat.lt_of_le_of_lt
      (active_recovery_survives_trim closure valid (Nat.lt_of_lt_of_le later bounded)) later
  · intro base member key required
    obtain ⟨_, _, proof⟩ := rooted base member
    exact Erase.Reclamation.recovery_root_keeps_its_keys valid proof.live (proof.keys key required)

end RTDB.Recovery.Cover
