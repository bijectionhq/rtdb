import RTDB.Link.Generated
import RTDB.Query.Parameters

namespace RTDB.Link.plan_parameters

open RTDB.Query

theorem link_covers_slots (slots values : Nat) :
    covers_slots slots values ↔ Parameters.coversSlots slots values :=
  (Parameters.covers_iff slots values).symm

theorem link_parameter_number (i : Nat) : parameter_number i = Parameters.sqlNumber i := rfl

theorem link_bound_value_spec {V : Type} [Nonempty V] (values : List V) (index : Nat) :
    bound_value_spec values index = Parameters.lookup values index := by
  by_cases inside : index < values.length
  · simp [bound_value_spec, Parameters.lookup, inside, seqIndex, List.getElem?_eq_getElem inside]
  · simp [bound_value_spec, Parameters.lookup, Parameters.sqlNumber, inside,
      List.getElem?_eq_none (Nat.le_of_not_gt inside)]

theorem link_relation_parameter_count_spec (highest : Option Nat) :
    relation_parameter_count_spec highest = Parameters.slotCount highest := by
  cases highest with
  | none => rfl
  | some i =>
    simp only [relation_parameter_count_spec, Parameters.slotCount, Parameters.sqlNumber]
    split <;> omega

theorem link_parameter_bound_rule (prior next : Nat) :
    parameter_bound_rule prior next = Parameters.combined prior next := by
  unfold parameter_bound_rule Parameters.combined
  split <;> omega

theorem link_parameter_count_after_spec (prior index : Nat) :
    parameter_count_after_spec prior index = Parameters.afterIndex prior index := by
  simp only [parameter_count_after_spec, link_relation_parameter_count_spec, Parameters.afterIndex,
    Parameters.combined]
  split <;> omega

#print axioms link_relation_parameter_count_spec
#print axioms link_parameter_bound_rule
#print axioms link_parameter_count_after_spec

def slotOf : Slot → Parameters.Slot
  | .Ordinary => .ordinary
  | .Endpoint => .endpoint

def argumentOf {V : Type} : Input V → Parameters.Argument V
  | .Nullish value => .nullish value
  | .Temporal value => .temporal value
  | .Other value => .other value

theorem link_bind_value {V : Type} [Nonempty V] (slot : Option Slot) (input : Input V) (null : V) :
    bind_value slot input null = Parameters.bindValue (slot.map slotOf) (argumentOf input) null := by
  cases slot with
  | none => cases input <;> simp [bind_value, Parameters.bindValue, argumentOf, Parameters.Argument.value]
  | some s =>
    cases s <;> cases input <;>
      simp [bind_value, Parameters.bindValue, slotOf, argumentOf, Parameters.Argument.value]

#print axioms link_covers_slots
#print axioms link_parameter_number
#print axioms link_bound_value_spec
#print axioms link_bind_value

end RTDB.Link.plan_parameters
