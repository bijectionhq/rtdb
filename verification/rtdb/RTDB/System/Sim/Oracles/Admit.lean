import RTDB.System.Sim.Oracle

set_option autoImplicit false

namespace RTDB.System.Sim

inductive AdmissionDecision where
  | admitted | refused
  deriving DecidableEq

inductive AdmissionEffect where
  | transient
  | durable
  | charge (units : Nat)

structure AdmissionSpan where
  request : Nat
  decision : AdmissionDecision
  effects : List AdmissionEffect

private def inert : AdmissionEffect → Prop
  | .transient => True
  | .durable => False
  | .charge units => units = 0

private instance (effect : AdmissionEffect) : Decidable (inert effect) := by
  cases effect <;> unfold inert <;> infer_instance

def admissionEffects : Oracle (List AdmissionSpan) where
  name := .admission
  Holds := fun spans => (spans.map AdmissionSpan.request).Nodup ∧
    ∀ span ∈ spans, span.decision = .refused → ∀ effect ∈ span.effects, inert effect
  check := fun spans => decide (spans.map AdmissionSpan.request).Nodup && spans.all fun span =>
    match span.decision with
    | .admitted => true
    | .refused => span.effects.all fun effect => decide (inert effect)
  decides := by
    intro spans
    simp only [Bool.and_eq_true, decide_eq_true_eq, List.all_eq_true]
    apply and_congr_right
    intro _
    apply forall_congr'
    intro span
    apply forall_congr'
    intro _
    cases span.decision <;> simp [List.all_eq_true]
  antecedent := fun spans => spans.any fun span => decide (span.decision = .refused)

example : admissionEffects.check [⟨7, .refused, [.transient, .charge 0]⟩] = true := by decide

theorem refused_durable_effect_rejected :
    admissionEffects.check [⟨7, .refused, [.transient, .durable]⟩] = false := by decide

theorem refused_charge_rejected :
    admissionEffects.check [⟨7, .refused, [.charge 1]⟩] = false := by decide

example : admissionEffects.check
    [⟨7, .refused, [.transient]⟩, ⟨7, .admitted, [.durable]⟩] = false := by decide

example : admissionEffects.check
    [⟨7, .refused, [.transient]⟩, ⟨8, .admitted, [.durable, .charge 1]⟩] = true := by decide

end RTDB.System.Sim
