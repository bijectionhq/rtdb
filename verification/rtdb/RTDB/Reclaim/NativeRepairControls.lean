import RTDB.Reclaim.NativeRepair

namespace RTDB.Reclaim.NativeRepair.Controls

open Lean (Json toJson)

private def firstInvocation := "67a07a55-b4fb-4b13-87d7-f16fd5c134dc"
private def secondInvocation := "67a07a55-b4fb-4b13-87d7-f16fd5c134dd"
private def digest (byte : Nat) : Json := toJson (Array.replicate 32 byte)
private def target (invocation := firstInvocation) (block : Nat := 7) (byte : Nat := 11) : Json :=
  Json.mkObj [("invocation", toJson invocation), ("block", toJson block),
    ("boundary", toJson (13 : Nat)), ("root", digest byte)]

private def row (kind : String) (repairTarget : Json) (inventoryByte : Nat := 21)
    (observedByte : Nat := inventoryByte) (anchorBoundary : Nat := 10)
    (anchorRoot : Json := digest 10) : String :=
  (Json.mkObj [("event", toJson kind), ("residence", toJson "/replica/base"),
    ("anchor_block", toJson (5 : Nat)), ("anchor_boundary", toJson anchorBoundary),
    ("anchor_root", anchorRoot), ("inventory", digest inventoryByte),
    ("observed_inventory", digest observedByte), ("target", repairTarget)]).compress

private def enrolled := row "repair-inventory-enrolled" .null
private def verified := row "repair-inventory-verified" (target firstInvocation)
private def replayed := row "repair-replayed" (target firstInvocation)
private def same (events : List String) : Except String Nat := check [String.intercalate "\n" events]
private def result (answer : Except String Nat) (count : Nat) : Bool :=
  match answer with
  | .ok value => value == count
  | .error _ => false
private def rejected (answer : Except String Nat) (message : String) : Bool :=
  match answer with
  | .ok _ => false
  | .error problem => problem.endsWith message

#guard result (same [enrolled, verified, replayed]) 2
#guard result (check [verified, replayed, enrolled]) 2
#guard result (check [String.intercalate "\n" [enrolled, replayed], verified]) 2
#guard rejected (check [String.intercalate "\n" [replayed, enrolled], verified])
  "repair replay precedes its observed durable enrollment"
#guard result (same [enrolled, verified, verified, replayed]) 3
#guard rejected (same [enrolled, replayed, verified])
  "repair replay lacks its verified staged inventory"
#guard rejected (same [verified, enrolled, replayed])
  "repair verification lacks its durable enrollment"
#guard rejected (check [enrolled, replayed])
  "repair replay lacks its verified staged inventory"
#guard rejected (check [String.intercalate "\n" [enrolled, replayed, verified], verified])
  "repair replay lacks its verified staged inventory"
#guard rejected (check [String.intercalate "\n" [verified, enrolled], enrolled, replayed])
  "repair verification lacks its durable enrollment"
#guard result (check [String.intercalate "\n" [enrolled, verified, replayed, verified], verified]) 4
#guard rejected (same [enrolled, row "repair-inventory-verified" (target firstInvocation) 22, replayed])
  "repair verification lacks its durable enrollment"
#guard rejected (same [enrolled, row "repair-inventory-verified" (target firstInvocation) 21 22])
  "repair inventory differs from its enrolled primary"
#guard rejected (same [enrolled, verified, row "repair-replayed" (target secondInvocation)])
  "repair replay lacks its verified staged inventory"
#guard rejected (same [enrolled, verified, row "repair-replayed" (target firstInvocation 7 12)])
  "repair replay lacks its verified staged inventory"
#guard rejected (same [enrolled, verified,
  row "repair-inventory-verified" (target firstInvocation 7 12), replayed])
  "the repair invocation changed its verified inventory or replay target"
#guard rejected (same [enrolled, row "repair-inventory-verified" (target firstInvocation 5)])
  "repair replay lacks its exact advancing target"
#guard rejected (same [row "repair-inventory-enrolled" (target firstInvocation)])
  "repair enrollment names a replay target"
#guard rejected (same [row "repair-inventory-enrolled" .null 21 21 (2 ^ 63)])
  "anchor_boundary exceeds the signed position range"
#guard rejected (same [row "repair-inventory-enrolled" .null 21 21 10 (digest 256)])
  "anchor_root contains a value outside one byte"
#guard rejected (same [row "repair-inventory-enrolled" .null 21 21 10 (toJson ([1] : List Nat))])
  "anchor_root must contain 32 bytes"
#guard rejected (same [enrolled, row "repair-inventory-verified" (target "different-invocation")])
  "repair invocation is not a canonical UUID"

end RTDB.Reclaim.NativeRepair.Controls
