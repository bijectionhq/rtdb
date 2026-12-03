import RTDB.Core.History
import RTDB.System.Sim.Oracle

set_option autoImplicit false

namespace RTDB.System.Sim

open RTDB.Core (Epoch ObjectName)

structure ObjectPut where
  object : ObjectName
  putAt : Nat
  producerEpoch : Epoch
  installedEpoch : Epoch

structure PublishedRoot where
  root : ObjectName
  publishedAt : Nat
  reachable : List ObjectName

structure RootStorage where
  puts : List ObjectPut
  roots : List PublishedRoot

private def lastPut (name : ObjectName) (publishedAt : Nat) (puts : List ObjectPut) : Option ObjectPut :=
  puts.foldl (fun last put =>
    if put.object = name ∧ put.putAt < publishedAt ∧ last.all (fun prior => decide (prior.putAt < put.putAt)) then
      some put
    else last) none

private def backs (name : ObjectName) (publishedAt : Nat) (puts : List ObjectPut) : Prop :=
  match lastPut name publishedAt puts with
  | some put => put.producerEpoch = put.installedEpoch
  | none => False

private instance (name : ObjectName) (publishedAt : Nat) (puts : List ObjectPut) :
    Decidable (backs name publishedAt puts) := by
  unfold backs
  cases lastPut name publishedAt puts <;> infer_instance

def publishedRootStorage : Oracle RootStorage where
  name := .storage
  Holds := fun trace => (trace.puts.map ObjectPut.putAt).Nodup ∧
    ∀ root ∈ trace.roots, ∀ name ∈ root.root :: root.reachable, backs name root.publishedAt trace.puts
  check := fun trace => decide (trace.puts.map ObjectPut.putAt).Nodup &&
    trace.roots.all (fun root =>
      (root.root :: root.reachable).all fun name => decide (backs name root.publishedAt trace.puts))
  decides := by
    intro trace
    simp only [Bool.and_eq_true, List.all_eq_true, decide_eq_true_eq]
  antecedent := fun trace => !trace.roots.isEmpty

private def object (seq : Nat) : ObjectName := ⟨⟨Vector.replicate 32 1⟩, seq⟩
private def root : PublishedRoot := ⟨object 0, 5, [object 1]⟩
private def rootPut : ObjectPut := ⟨object 0, 3, 8, 8⟩
private def childPut : ObjectPut := ⟨object 1, 2, 7, 7⟩

example : publishedRootStorage.check ⟨[rootPut, childPut], [root]⟩ = true := by decide

theorem root_with_missing_object_rejected :
    publishedRootStorage.check ⟨[rootPut], [root]⟩ = false := by decide

theorem root_with_late_put_rejected :
    publishedRootStorage.check ⟨[rootPut, { childPut with putAt := 6 }], [root]⟩ = false := by decide

theorem root_with_stale_producer_rejected :
    publishedRootStorage.check ⟨[rootPut, { childPut with installedEpoch := 8 }], [root]⟩ = false := by decide

theorem root_with_stale_replacement_rejected : publishedRootStorage.check
    ⟨[{ childPut with putAt := 4, installedEpoch := 8 }, rootPut, childPut], [root]⟩ = false := by decide

end RTDB.System.Sim
