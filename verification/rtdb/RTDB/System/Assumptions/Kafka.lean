import RTDB.System.Assumptions

set_option autoImplicit false

namespace RTDB.System.KafkaConfig

/-- The topic flush delay and the slowest assigned broker's scheduler interval bound the same flush. -/
def scheduledFlushBound (topicMillis : Nat) (schedulers : List (Option Nat)) : Option Nat :=
  if schedulers.all (fun scheduler =>
      scheduler.any (fun interval => decide (0 < interval ∧ topicMillis + interval < 2 ^ 63 - 1))) then
    (schedulers.filterMap id).max?.map (topicMillis + ·)
  else none

theorem scheduled_flush_covers_every_assigned_broker {topicMillis bound : Nat} {schedulers : List (Option Nat)}
    (accepted : scheduledFlushBound topicMillis schedulers = some bound) :
    0 < bound ∧ bound < 2 ^ 63 - 1 ∧
      ∀ scheduler ∈ schedulers, ∃ interval, scheduler = some interval ∧
        0 < interval ∧ topicMillis + interval ≤ bound := by
  unfold scheduledFlushBound at accepted
  split at accepted
  · rename_i admitted
    obtain ⟨largest, maximum, rfl⟩ := Option.map_eq_some_iff.mp accepted
    obtain ⟨scheduler, included, selected⟩ := List.mem_filterMap.mp (List.max?_mem maximum)
    change scheduler = some largest at selected
    subst scheduler
    have valid : 0 < largest ∧ topicMillis + largest < 2 ^ 63 - 1 := by
      simpa using List.all_eq_true.mp admitted (some largest) included
    refine ⟨Nat.lt_of_lt_of_le valid.1 (Nat.le_add_left _ _), valid.2, ?_⟩
    intro scheduler present
    have ready := List.all_eq_true.mp admitted scheduler present
    cases scheduler with
    | none => simp at ready
    | some interval =>
      have positive : 0 < interval := by simpa using (of_decide_eq_true ready).1
      have member : interval ∈ schedulers.filterMap id := List.mem_filterMap.mpr ⟨some interval, present, rfl⟩
      have below := (List.max?_eq_some_iff.mp maximum).2 interval member
      exact ⟨interval, rfl, positive, Nat.add_le_add_left below topicMillis⟩
  · contradiction

theorem scheduled_flush_exists_for_complete_broker_settings {topicMillis : Nat} {schedulers : List (Option Nat)}
    (assigned : schedulers ≠ [])
    (checked : ∀ scheduler ∈ schedulers, ∃ interval, scheduler = some interval ∧
      0 < interval ∧ topicMillis + interval < 2 ^ 63 - 1) :
    ∃ bound, scheduledFlushBound topicMillis schedulers = some bound := by
  have covered : schedulers.all (fun scheduler =>
      scheduler.any (fun interval => decide (0 < interval ∧ topicMillis + interval < 2 ^ 63 - 1))) = true := by
    apply List.all_eq_true.mpr
    intro scheduler present
    obtain ⟨interval, rfl, positive, finite⟩ := checked scheduler present
    simp [positive, finite]
  have intervals : schedulers.filterMap id ≠ [] := by
    cases schedulers with
    | nil => exact False.elim (assigned rfl)
    | cons broker rest =>
      obtain ⟨interval, rfl, _, _⟩ := checked broker List.mem_cons_self
      simp
  refine ⟨topicMillis + (schedulers.filterMap id).max intervals, ?_⟩
  unfold scheduledFlushBound
  rw [ite_eq_left covered, List.max?_eq_some_max intervals]
  rfl

theorem scheduled_flush_discharges_the_open_bound (settings : KafkaConfig)
    {topicMillis bound : Nat} {schedulers : List (Option Nat)}
    (accepted : scheduledFlushBound topicMillis schedulers = some bound) :
    ({settings with flushMillis := some bound} : KafkaConfig).hasFlushBound = true := by
  simp [hasFlushBound, (scheduled_flush_covers_every_assigned_broker accepted).1]

theorem scheduled_flush_uses_the_slowest_broker_and_requires_all_brokers :
    scheduledFlushBound 0 [some 10, some 20] = some 20 ∧
    scheduledFlushBound 50 [some 10, none, some 20] = none ∧
    scheduledFlushBound 50 [some 10, some 0, some 20] = none ∧
    scheduledFlushBound 50 [some 10, some (2 ^ 63 - 2), some 20] = none ∧
    scheduledFlushBound 50 [] = none := by decide

end RTDB.System.KafkaConfig
