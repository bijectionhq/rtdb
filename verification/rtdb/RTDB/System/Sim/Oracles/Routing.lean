import RTDB.System.Sim.Oracle

set_option autoImplicit false

namespace RTDB.System.Sim

inductive RouteRepairReason where
  | miss | fenced | notHolder | executionTargetChanged

structure ClientRouteSpan where
  request : Nat
  database : Nat

structure RouteRepair where
  sequence : Nat
  span : ClientRouteSpan
  reason : RouteRepairReason

structure RouteEffect where
  sequence : Nat
  database : Option Nat
  periodicScan : Bool
  bindsName : Bool
  servingSpans : List ClientRouteSpan
  causes : List Nat

structure RouteObservations where
  effects : List RouteEffect
  repairs : List RouteRepair

private def repairsSpan (effect : RouteEffect) (span : ClientRouteSpan) (repair : RouteRepair) : Prop :=
  repair.span.request = span.request ∧ repair.span.database = span.database ∧
  effect.database = some span.database ∧ span.request < repair.sequence ∧
  repair.sequence < effect.sequence ∧ repair.sequence ∈ effect.causes

private instance (effect : RouteEffect) (span : ClientRouteSpan) (repair : RouteRepair) :
    Decidable (repairsSpan effect span repair) := by
  unfold repairsSpan
  infer_instance

def routing : Oracle RouteObservations where
  name := .routing
  Holds := fun trace => ∀ effect ∈ trace.effects,
    effect.periodicScan = false ∧ effect.bindsName = false ∧
    ∀ span ∈ effect.servingSpans, ∃ repair ∈ trace.repairs, repairsSpan effect span repair
  check := fun trace => trace.effects.all fun effect =>
    decide (effect.periodicScan = false ∧ effect.bindsName = false) &&
    effect.servingSpans.all fun span => trace.repairs.any fun repair => decide (repairsSpan effect span repair)
  decides := by
    intro trace
    simp only [Bool.and_eq_true, List.all_eq_true, List.any_eq_true, decide_eq_true_eq, and_assoc]
  antecedent := fun trace => trace.effects.any fun effect => !effect.servingSpans.isEmpty

private def readSpan : ClientRouteSpan := ⟨2, 7⟩
private def redirect : RouteRepair := ⟨4, readSpan, .notHolder⟩
private def refresh : RouteEffect := ⟨6, some 7, false, false, [readSpan], [2, 4]⟩

example : routing.check ⟨[refresh], [redirect]⟩ = true := by decide

example : routing.check ⟨[{ refresh with servingSpans := [] }], []⟩ = true := by decide

theorem route_lookup_without_retry_rejected :
    routing.check ⟨[refresh], []⟩ = false := by decide

theorem unrelated_route_trigger_rejected :
    routing.check ⟨[{ refresh with causes := [2] }], [redirect]⟩ = false := by decide

theorem different_database_route_trigger_rejected :
    routing.check ⟨[refresh], [{ redirect with span := { readSpan with database := 8 } }]⟩ = false := by decide

theorem periodic_route_scan_rejected :
    routing.check ⟨[{ refresh with periodicScan := true, servingSpans := [] }], []⟩ = false := by decide

theorem route_name_binding_rejected :
    routing.check ⟨[{ refresh with bindsName := true }], [redirect]⟩ = false := by decide

end RTDB.System.Sim
