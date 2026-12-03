import Lean.Data.Json
import Std.Data.TreeMap
import RTDB.System.Sim.Oracles.Durable
import RTDB.System.Sim.Wire

set_option autoImplicit false

namespace RTDB.System.Sim

open Lean

private inductive Backend where
  | keepers (members : List KeeperCopy)
  | objects

private structure OpenAppend where
  stream : Nat
  first : Nat

private structure AwaitingCopies where
  stream : Nat
  reply : Nat
  append : KeeperAppend

private structure Scan where
  streams : Std.TreeMap Nat Backend := ∅
  calls : Std.TreeMap Nat OpenAppend := ∅
  awaiting : Option AwaitingCopies := none
  appends : List KeeperAppend := []

private def decodeMembers (row : Json) : Except String (List KeeperCopy) := do
  let members ← (← row.getObjVal? "members").getArr?
  members.toList.mapM fun member =>
    return ⟨← member.getObjValAs? Nat "keeper", ← member.getObjValAs? String "zone"⟩

private def decodeCopies (row : Json) : Except String (List RecordCopies) := do
  let records ← (← row.getObjVal? "records").getArr?
  records.toList.mapM fun record =>
    return ⟨← record.getObjValAs? Nat "position", ← decodeMembers record⟩

private def Scan.record (scan : Scan) (pending : AwaitingCopies) : Scan :=
  { scan with awaiting := none, appends := pending.append :: scan.appends }

private def Scan.flush (scan : Scan) : Scan :=
  match scan.awaiting with
  | none => scan
  | some pending => scan.record pending

private def Scan.step (scan : Scan) (row : Json) : Except String Scan := do
  let kind ← row.getObjValAs? String "kind"
  let sequence ← row.getObjValAs? Nat "seq"
  if kind == "copies" then
    let some pending := scan.awaiting | throw "copies must follow a keeper append reply"
    let stream ← row.getObjValAs? Nat "stream"
    let reply ← row.getObjValAs? Nat "reply"
    unless stream == pending.stream && reply == pending.reply do
      throw "copies identifies a different append reply"
    let records ← decodeCopies row
    return scan.record { pending with append := { pending.append with copies := some records } }
  let scan := scan.flush
  match kind with
  | "stream" =>
    let stream ← row.getObjValAs? Nat "stream"
    if scan.streams.contains stream then throw "duplicate stream declaration"
    let backend ← row.getObjVal? "backend"
    let backend ← match ← backend.getObjValAs? String "kind" with
      | "keepers" =>
        let members ← decodeMembers row
        unless (← row.getObjValAs? Nat "n") == members.length do
          throw "genesis n differs from the declared keeper ensemble"
        pure (.keepers members)
      | "object" => pure .objects
      | kind => throw s!"unknown stream backend {kind}"
    return { scan with streams := scan.streams.insert stream backend }
  | "call" =>
    let op ← row.getObjVal? "op"
    if (← op.getObjValAs? String "kind") != "append" then return scan
    let stream ← row.getObjValAs? Nat "stream"
    let first ← op.getObjValAs? Nat "at"
    return { scan with calls := scan.calls.insert sequence ⟨stream, first⟩ }
  | "reply" =>
    let call ← row.getObjValAs? Nat "call"
    let some pending := scan.calls[call]? | return scan
    let scan := { scan with calls := scan.calls.erase call }
    let result ← row.getObjVal? "result"
    if (← result.getObjValAs? String "kind") != "position" then return scan
    match scan.streams[pending.stream]? with
    | none => throw "append reply has no stream declaration"
    | some .objects => return scan
    | some (.keepers members) =>
      let last ← result.getObjValAs? Nat "lsn"
      return { scan with awaiting := some ⟨pending.stream, sequence, ⟨pending.first, last, members, none⟩⟩ }
  | _ => return scan

def traceKeeperAppends (input : String) : Except String (List KeeperAppend) := do
  let rows ← decodeFramedBody input
  let scan ← rows.foldlM Scan.step {}
  return (scan.flush).appends.reverse

private def keeperRows : List String :=
  [r#"{"kind":"stream","seq":1,"stream":10,"backend":{"kind":"keepers"},"n":3,"members":[{"keeper":0,"zone":"a"},{"keeper":1,"zone":"b"},{"keeper":2,"zone":"c"}]}"#,
   r#"{"kind":"call","seq":2,"stream":10,"op":{"kind":"append","at":1}}"#,
   r#"{"kind":"reply","seq":3,"call":2,"result":{"kind":"position","lsn":1}}"#]

private def checkRows (rows : List String) (version : Nat := 2) : Except String Bool := do
  let start := (Json.mkObj [("kind", toJson "start"), ("seed", toJson (0 : Nat)),
    ("version", toJson version)]).compress
  let finish := (Json.mkObj [("kind", toJson "finish"), ("seq", toJson (rows.length + 1))]).compress
  let trace := String.intercalate "\n" (start :: rows ++ [finish])
  return durableCopies.check (← traceKeeperAppends trace)

#eval show IO Unit from do
  let copies := r#"{"kind":"copies","seq":4,"stream":10,"reply":3,"records":[{"position":1,"members":[{"keeper":0,"zone":"a"},{"keeper":1,"zone":"b"}]}]}"#
  match checkRows (keeperRows ++ [copies]) with
  | .ok true => pure ()
  | _ => throw (IO.userError "acknowledgement with matching copies was rejected")
  match checkRows keeperRows with
  | .ok false => pure ()
  | _ => throw (IO.userError "acknowledgement without a copy observation passed durability")
  let scopedKeeperRows := keeperRows.modify 0 fun declaration =>
    declaration.replace "\"stream\":10," (r#""stream":10,"contract":"next","authorization":"scope","writer":{"cell":"cell","pool":"writers"},"reader":{"cell":"cell","pool":"readers"},"#)
  match checkRows (scopedKeeperRows ++ [copies]) 3 with
  | .ok true => pure ()
  | _ => throw (IO.userError "a scoped acknowledgement with matching copies was rejected")
  match checkRows scopedKeeperRows 3 with
  | .ok false => pure ()
  | _ => throw (IO.userError "a scoped acknowledgement without copies passed durability")
  let detached := r#"{"kind":"copies","seq":4,"stream":11,"reply":3,"records":[]}"#
  match checkRows (keeperRows ++ [detached]) with
  | .error "copies identifies a different append reply" => pure ()
  | _ => throw (IO.userError "copy observation on an unrelated stream was accepted")

end RTDB.System.Sim
