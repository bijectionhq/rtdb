import RTDB.Reclaim.Disposal
import RTDB.Reclaim.Liveness

namespace RTDB.Erase.Reclamation

open RTDB.Reclaim

theorem key_condemned_unreachable {initial ledger : State} {key : RTDB.Core.KeyName}
    (built : Build initial ledger) (condemned : ledger.closed (.key key)) :
    ¬ ledger.reach (.key key) := by
  intro reachable
  exact reach_disjoint_granted built (.key key) reachable condemned

theorem key_stays_closed_after_step {before after : State} {key : RTDB.Core.KeyName}
    (step : Step before after) (condemned : before.granted (.key key)) :
    after.granted (.key key) ∧ ¬ after.reach (.key key) :=
  ⟨granted_monotone step (.key key) condemned, granted_never_rereferenced step condemned⟩

theorem scoped_key_can_settle {ledger : State} {epoch : Epoch} {key : RTDB.Core.KeyName}
    (installed : Installed ledger epoch) (valid : ledger.inv) (born : ledger.born (.key key))
    (clipped : ¬ ledger.reach (.key key)) (new : ¬ ledger.granted (.key key)) :
    ∃ granted settled,
      apply ledger (some epoch) (.grant [.key key]) = .ok granted ∧
      apply granted none (.settle (.key key)) = .ok settled ∧
      settled.dead (.key key) ∧ (ledger.recovery → settled.recovery) := by
  obtain ⟨granted, grant, eligible⟩ := grant_enabled installed valid ⟨born, clipped, new⟩
  have grantSound := apply_sound grant
  obtain ⟨settled, settle, dead⟩ := settle_enabled grantSound.1 eligible
  exact ⟨granted, settled, grant, settle, dead, (apply_sound settle).2.1 ∘ grantSound.2.1⟩

theorem settlement_requires_the_exact_grant {ledger after : State} {key : RTDB.Core.KeyName}
    (committed : apply ledger none (.settle (.key key)) = .ok after) :
    ledger.granted (.key key) ∧
      ∀ other, after.dead (.key other) ↔ ledger.dead (.key other) ∨ other = key := by
  obtain ⟨grant, rfl⟩ := settle_exact committed
  refine ⟨grant, ?_⟩
  intro other
  change _ ∨ RTDB.Core.Name.key other = RTDB.Core.Name.key key ↔ _
  simp

theorem recovery_root_keeps_its_keys {ledger : State} {root : Root} {id : RootId}
    {key : RTDB.Core.KeyName} (valid : ledger.inv) (live : ledger.live id root)
    (reachable : Reach ledger.edges (ledger.expand root.target) (.key key)) :
    ¬ ledger.closed (.key key) := by
  have reachableFromLedger : ledger.reach (.key key) :=
    closure_mono (fun _ _ edge => edge)
      (fun _ named => Or.inr (Or.inr ⟨id, root, live, named⟩)) (.key key) reachable
  exact valid.1 (.key key) reachableFromLedger

theorem disposal_retains_exact_fork_names (ledger : State) (name : Name) :
    ledger.disposalReach name ↔
      ∃ id root child,
        ledger.live id root ∧ root.owner = .fork child ∧
          Reach ledger.edges (ledger.expand root.target) name := by
  constructor
  · intro retained
    change Reach ledger.edges ledger.forkSeeds name at retained
    induction retained with
    | seed member =>
      obtain ⟨id, root, child, live, owner, coverage⟩ := member
      exact ⟨id, root, child, live, owner, .seed coverage⟩
    | edge _ dependency ih =>
      obtain ⟨id, root, child, live, owner, coverage⟩ := ih
      exact ⟨id, root, child, live, owner, .edge coverage dependency⟩
  · rintro ⟨id, root, child, live, owner, coverage⟩
    exact RTDB.Reclaim.disposal_preserves_fork live owner name coverage

theorem end_fork_without_retarget_loses_exclusive_name {ledger : State} {root : Root}
    {id : RootId} {child : RTDB.Core.Incarnation} {name : Name}
    (live : ledger.live id root) (owner : root.owner = .fork child)
    (coverage : Reach ledger.edges (ledger.expand root.target) name)
    (otherSeeds : Name → Prop) (onlyFork : ¬ Reach ledger.edges otherSeeds name) :
    ledger.disposalReach name ∧ ¬ Reach ledger.edges otherSeeds name :=
  ⟨RTDB.Reclaim.disposal_preserves_fork live owner name coverage, onlyFork⟩

theorem grant_reachable_key_breaks_reclamation_safety (ledger : State) (key : RTDB.Core.KeyName)
    (reachable : ledger.reach (.key key)) :
    ¬ ({ ledger with granted := fun name => ledger.granted name ∨ name = .key key } : State).safe :=
  any_reachable_grant_breaks_safety ledger (.key key) reachable

end RTDB.Erase.Reclamation
