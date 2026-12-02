import RTDB.System.Compose.Kafka

set_option autoImplicit false

namespace RTDB.System.Execution

open Compose

/-- A backend log step is foreign when it preserves this database's journal and observations. -/
def ForeignTo {Value : Type} {backend : Backend Value} (db : DatabaseId)
    (before : State backend) (action : Action backend) (after : State backend) : Prop :=
  match action with
  | .idle => True
  | .log _ => backend.journal after.log db = backend.journal before.log db
  | .replica target _ _ | .ledger target _ _ => db ≠ target
  | .object _ action => db ≠ action.key.incarnation
  | .crash _ | .restart _ => False

private theorem idle_projection {Value : Type} {before after : Database.State Value}
    (step : Database.Next before .idle after) : after = before := by
  cases step
  rfl

/-- Foreign work preserves the database projection and every object bearing its incarnation. -/
theorem foreign_step_preserves_projection {Value : Type} {backend : Backend Value}
    {before after : State backend} {action : Action backend} (step : Next before action after)
    {db : DatabaseId} (foreign : ForeignTo db before action after) :
    after.database db = before.database db ∧
      ∀ sequence, after.store.objects ⟨db, sequence⟩ = before.store.objects ⟨db, sequence⟩ := by
  cases step with
  | idle => exact ⟨rfl, fun _ => rfl⟩
  | @log logAction updated pending advanced consumed =>
    exact ⟨congrArg (fun journal => Database.State.mk journal (before.database db).replicas
      (before.database db).ledger) foreign, fun _ => rfl⟩
  | crash _ | restart _ => exact False.elim foreign
  | @replica target node boot replicas command running allowed bounded =>
    have stable := (Next.replica running allowed bounded).database_project db
      ⟨List.prefix_rfl, Nat.le_refl _⟩
    rw [Action.database, ite_eq_right foreign] at stable
    exact ⟨idle_projection stable, fun _ => rfl⟩
  | @ledger target node boot replicas updateAction ledger running allowed advanced =>
    have stable := (Next.ledger running allowed advanced).database_project db
      ⟨List.prefix_rfl, Nat.le_refl _⟩
    rw [Action.database, ite_eq_right foreign] at stable
    exact ⟨idle_projection stable, fun _ => rfl⟩
  | object running advanced =>
    have stable := (Next.object running advanced).database_project db
      ⟨List.prefix_rfl, Nat.le_refl _⟩
    refine ⟨idle_projection stable, fun sequence => advanced.other_key ?_⟩
    intro same
    exact foreign (congrArg Core.ObjectName.incarnation same)

theorem foreign_interval_preserves_projection {Value : Type} {backend : Backend Value}
    (run : Run (machine backend)) (db : DatabaseId) (start length : Nat)
    (foreign : ∀ i < length, ForeignTo db (run.state (start + i)) (run.action (start + i))
      (run.state (start + i + 1))) :
    (run.state (start + length)).database db = (run.state start).database db ∧
      ∀ sequence, (run.state (start + length)).store.objects ⟨db, sequence⟩ =
        (run.state start).store.objects ⟨db, sequence⟩ := by
  induction length with
  | zero => exact ⟨rfl, fun _ => rfl⟩
  | succ length ih =>
    have tail := foreign_step_preserves_projection (run.next (start + length))
      (foreign length (Nat.lt_succ_self _))
    have earlier := ih (fun i inside => foreign i (Nat.lt_trans inside (Nat.lt_succ_self _)))
    exact ⟨tail.1.trans earlier.1, fun sequence => (tail.2 sequence).trans (earlier.2 sequence)⟩

theorem different_kafka_partition_is_foreign {Value : Type}
    {before after : State (Kafka.backend Value)} {db target : DatabaseId} {op : Kafka.Partition.Action Value}
    (different : db ≠ target) (step : Next before (.log (.partition target op)) after) :
    ForeignTo db before (.log (.partition target op)) after := by
  cases step with
  | log advanced consumed =>
    change Kafka.Next _ _ _ at advanced
    cases advanced with
    | partition next => simp [ForeignTo, Kafka.backend, update_elsewhere _ different]

def pendingFor (db : DatabaseId) (requests : List Request) : List Request :=
  requests.filter fun request => decide (request.database = db)

private theorem consume_other_requests_keeps_pending {db : DatabaseId}
    {pending required remaining : List Request} (consumed : Request.consume pending required = some remaining)
    (foreign : ∀ request ∈ required, request.database ≠ db) : pendingFor db remaining = pendingFor db pending := by
  induction required generalizing pending with
  | nil =>
    simp [Request.consume] at consumed
    rw [consumed]
  | cons request rest ih =>
    by_cases queued : request ∈ pending
    · have next : Request.consume (pending.erase request) rest = some remaining := by
        simpa [Request.consume, queued] using consumed
      rw [ih next (fun other member => foreign other (List.mem_cons_of_mem _ member))]
      unfold pendingFor
      rw [← List.erase_filter]
      apply List.erase_of_not_mem
      intro member
      exact foreign request List.mem_cons_self (of_decide_eq_true (List.mem_filter.mp member).2)
    · simp [Request.consume, queued] at consumed

def RequestsOutside {Value : Type} {backend : Backend Value} (db : DatabaseId)
    (before : State backend) (action : Action backend) (after : State backend) : Prop :=
  match action with
  | .log label => ∀ request ∈ backend.requires before.log label after.log, request.database ≠ db
  | _ => True

theorem foreign_step_preserves_pending {Value : Type} {backend : Backend Value}
    {before after : State backend} {action : Action backend} (step : Next before action after)
    {db : DatabaseId} (foreign : ForeignTo db before action after)
    (outstanding : RequestsOutside db before action after) : pendingFor db after.pending = pendingFor db before.pending := by
  cases step with
  | log _ consumed => exact consume_other_requests_keeps_pending consumed outstanding
  | @replica target node boot replicas command running allowed bounded =>
    have otherDb : db ≠ target := foreign
    simp [State.applyCommand, pendingFor, List.filter_map, Ne.symm otherDb]
  | _ => rfl

theorem foreign_interval_preserves_pending {Value : Type} {backend : Backend Value}
    (run : Run (machine backend)) (db : DatabaseId) (start length : Nat)
    (foreign : ∀ i < length, ForeignTo db (run.state (start + i)) (run.action (start + i))
      (run.state (start + i + 1)))
    (outstanding : ∀ i < length, RequestsOutside db (run.state (start + i)) (run.action (start + i))
      (run.state (start + i + 1))) :
    pendingFor db (run.state (start + length)).pending = pendingFor db (run.state start).pending := by
  induction length with
  | zero => rfl
  | succ length ih =>
    have last := foreign_step_preserves_pending (run.next (start + length))
      (foreign length (Nat.lt_succ_self _)) (outstanding length (Nat.lt_succ_self _))
    exact last.trans (ih (fun i inside => foreign i (Nat.lt_trans inside (Nat.lt_succ_self _)))
      (fun i inside => outstanding i (Nat.lt_trans inside (Nat.lt_succ_self _))))

theorem different_kafka_partition_never_requires_our_requests {Value : Type}
    {before after : State (Kafka.backend Value)} {db target : DatabaseId} {op : Kafka.Partition.Action Value}
    (different : db ≠ target) : RequestsOutside db before (.log (.partition target op)) after := by
  cases op with
  | trim => simp [RequestsOutside, Kafka.backend]
  | append records =>
    intro request needed
    change request ∈ records.map (Kafka.Produced.request target) at needed
    obtain ⟨entry, present, rfl⟩ := List.mem_map.mp needed
    cases entry <;> exact Ne.symm different

end RTDB.System.Execution
