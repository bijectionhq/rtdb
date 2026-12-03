import RTDB.System.Sim.Oracle

set_option autoImplicit false

namespace RTDB.System.Sim

structure KeeperCopy where
  keeper : Nat
  zone : String
  deriving DecidableEq

structure RecordCopies where
  position : Nat
  members : List KeeperCopy

structure KeeperAppend where
  first : Nat
  last : Nat
  ensemble : List KeeperCopy
  copies : Option (List RecordCopies)

private def recordDurable (ensemble : List KeeperCopy) (record : RecordCopies) : Prop :=
  let f := ensemble.length / 2
  (record.members.map KeeperCopy.keeper).Nodup ∧
  f < record.members.length ∧
  ∀ member ∈ record.members,
    member ∈ ensemble ∧
    (record.members.filter (fun copy => copy.zone == member.zone)).length ≤ f

private instance (ensemble : List KeeperCopy) (record : RecordCopies) :
    Decidable (recordDurable ensemble record) := by
  unfold recordDurable
  infer_instance

private def appendDurable (append : KeeperAppend) : Prop :=
  0 < append.first ∧ append.first ≤ append.last ∧
  (append.ensemble.map KeeperCopy.keeper).Nodup ∧
  match append.copies with
  | none => False
  | some reports =>
    reports.length = append.last + 1 - append.first ∧
    ∀ entry ∈ reports.zipIdx append.first,
      entry.1.position = entry.2 ∧ recordDurable append.ensemble entry.1

private instance (append : KeeperAppend) : Decidable (appendDurable append) := by
  unfold appendDurable
  cases append.copies <;> infer_instance

def durableCopies : Oracle (List KeeperAppend) where
  name := .durable
  Holds := fun appends => ∀ append ∈ appends, appendDurable append
  check := fun appends => appends.all (fun append => decide (appendDurable append))
  decides := by
    intro appends
    simp only [List.all_eq_true, decide_eq_true_eq]
  antecedent := fun appends => !appends.isEmpty

private def roster : List KeeperCopy := [⟨1, "a"⟩, ⟨2, "b"⟩, ⟨3, "c"⟩]

example : durableCopies.check [⟨1, 2, roster,
    some [⟨1, [⟨1, "a"⟩, ⟨2, "b"⟩]⟩, ⟨2, [⟨2, "b"⟩, ⟨3, "c"⟩]⟩]⟩] = true := by decide

theorem early_ack_rejected :
    durableCopies.check [⟨1, 2, roster,
      some [⟨1, [⟨1, "a"⟩, ⟨2, "b"⟩]⟩, ⟨2, [⟨3, "c"⟩]⟩]⟩] = false := by decide

example : durableCopies.check [⟨1, 2, roster, some [⟨1, roster⟩]⟩] = false := by decide

example : durableCopies.check [⟨1, 1, roster, some [⟨2, roster⟩]⟩] = false := by decide

example : durableCopies.check
    [⟨1, 1, [⟨1, "a"⟩, ⟨2, "a"⟩, ⟨3, "b"⟩], some [⟨1, [⟨1, "a"⟩, ⟨2, "a"⟩]⟩]⟩] =
      false := by decide

end RTDB.System.Sim
