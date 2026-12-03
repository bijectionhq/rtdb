import Lean.Data.Json
import RTDB.Reclaim.Name

namespace RTDB.Reclaim.NativeCertificate

open Lean (Json FromJson)

structure Authority where
  stream : String
  epoch : Epoch
  ensemble : Digest
  through : Position
  decision : Digest
  deriving DecidableEq, Repr

structure Invocation where
  nonce : Vector UInt8 16
  authority : Authority
  deriving DecidableEq, Repr

structure Certificate where
  authority : Authority
  statement : ByteArray

structure Publication where
  stream : String
  epoch : Epoch
  ensemble : Digest
  through : Position
  decision : Option Digest
  deriving DecidableEq, Repr

structure Checkpoint where
  stream : String
  writer : Epoch
  through : Position
  decision : Digest

inductive Event where
  | certificate (installed : Certificate)
  | probe (invocation : Invocation)
  | capture (invocation : Invocation)
  | answer (invocation : Invocation)
  | publication (decision : Publication)
  | receipt (decision : Publication)
  | checkpoint (checkpoint : Checkpoint)

structure Observation where
  capture : Nat
  offset : Nat
  event : Event

private def require (valid : Bool) (problem : String) : Except String Unit :=
  if valid then pure () else throw problem

private def field [FromJson α] (row : Json) (name : String) : Except String α :=
  (row.getObjValAs? α name).mapError fun problem => s!"{name}: {problem}"

private def bytes (value : Json) : Except String (Array UInt8) := do
  let octets : Array Nat ← Lean.fromJson? value
  require (octets.all (· < 256)) "expected bytes between 0 and 255"
  pure (octets.map UInt8.ofNat)

private def vector (value : Json) (length : Nat) : Except String (Vector UInt8 length) := do
  let octets ← bytes value
  if size : octets.size = length then
    pure ⟨octets, size⟩
  else
    throw s!"expected {length} bytes"

private def digest (row : Json) (name : String) : Except String Digest :=
  (row.getObjVal? name).bind (vector · 32)

private def optionalDigest (row : Json) (name : String) : Except String (Option Digest) := do
  match row.getObjValD name with
  | .null => pure none
  | value => some <$> vector value 32

private def position (row : Json) (name : String) : Except String Position := do
  let coordinate : Nat ← field row name
  require (coordinate < 2 ^ 63) s!"{name} exceeds the signed position range"
  pure coordinate

private def epoch (row : Json) (name : String) : Except String Epoch := do
  let number : Nat ← field row name
  require (0 < number && number < 2 ^ 64) s!"invalid {name}"
  pure number

private def stream (row : Json) : Except String String := do
  let name : String ← field row "stream"
  require (!name.isEmpty) "missing certified stream"
  pure name

private def decodeAuthority (row : Json) : Except String Authority := do
  pure ⟨← stream row, ← epoch row "epoch", ← digest row "ensemble",
    ← position row "through", ← digest row "decision"⟩

private def decodeInvocation (row : Json) : Except String Invocation := do
  let nonce ← vector (← row.getObjVal? "invocation") 16
  require (nonce.toArray.any (· != 0)) "certified read lacks its probe invocation"
  pure ⟨nonce, ← decodeAuthority row⟩

private def distinct [BEq α] (members : List α) : Bool :=
  members.eraseDups.length == members.length

private def decodeCertificate (row : Json) : Except String Certificate := do
  let authority ← decodeAuthority row
  let predecessor : Int ← field row "predecessor"
  require (predecessor >= -1 && predecessor < Int.ofNat authority.through)
    "the portable statement belongs to another prefix"
  let _ ← digest row "prefix_digest"
  let _ ← digest row "predecessor_digest"
  let roster : List String ← field row "roster"
  let quorum : Nat ← field row "quorum"
  require (roster.all (fun member => !member.isEmpty) &&
    roster == (roster.eraseDups.mergeSort (fun left right => decide (left ≤ right))) &&
    roster.length / 2 < quorum && quorum ≤ roster.length)
    "the decision has no intersecting authority roster"
  for name in ["voters", "installers"] do
    let members : List String ← field row name
    require (members.length == quorum && distinct members && members.all roster.contains)
      "the decision lacks its distinct physical-journal quorum"
  let statement ← bytes (← row.getObjVal? "statement")
  require (!statement.isEmpty) "empty portable decision statement"
  pure ⟨authority, ⟨statement⟩⟩

private def decodePublication (row : Json) (through : String) : Except String Publication := do
  pure ⟨← stream row, ← epoch row "epoch", ← digest row "ensemble",
    ← position row through, ← optionalDigest row "decision"⟩

private def decode (row : Json) : Except String (Option Event) := do
  match ← field row "event" with
  | "certified-decision" => pure (some (.certificate (← decodeCertificate row)))
  | "certified-read-index" => pure (some (.probe (← decodeInvocation row)))
  | "certified-catalog-capture" => pure (some (.capture (← decodeInvocation row)))
  | "certified-answer" => pure (some (.answer (← decodeInvocation row)))
  | "quorum-publication" =>
      let quorum : Nat ← field row "quorum"
      let installed : List Nat ← field row "installed"
      require (0 < quorum && quorum ≤ installed.length && distinct installed)
        "publication lacks its durable quorum"
      pure (some (.publication (← decodePublication row "through")))
  | "quorum-receipt" =>
      let acknowledged ← position row "through"
      let authority ← decodePublication row "decision_through"
      require (acknowledged ≤ authority.through) "append receipt exceeds its observed quorum publication"
      pure (some (.receipt authority))
  | "publish-checkpoint" =>
      let some decision ← optionalDigest row "decision" | pure none
      pure (some (.checkpoint ⟨← stream row, ← epoch row "writer_epoch", ← position row "through", decision⟩))
  | _ => pure none

private def findPrior (observations : List Observation) (effect : Observation)
    (matchesEvent : Event → Bool) : Bool :=
  let witnesses := observations.filter (fun witness => matchesEvent witness.event)
  let sameCapture := witnesses.filter (fun witness => witness.capture == effect.capture)
  if sameCapture.isEmpty then !witnesses.isEmpty
  else sameCapture.any (fun witness => witness.offset < effect.offset)

private def hasCertificate (authority : Authority) : Event → Bool
  | .certificate installed => installed.authority == authority
  | _ => false

private def hasProbe (invocation : Invocation) : Event → Bool
  | .probe read => read == invocation
  | _ => false

private def verifiesPublication (decision : Publication) (fingerprint : Digest) : Event → Bool
  | .certificate installed => installed.authority ==
      ⟨decision.stream, decision.epoch, decision.ensemble, decision.through, fingerprint⟩
  | _ => false

private def coversCheckpoint (checkpoint : Checkpoint) : Event → Bool
  | .certificate installed =>
      installed.authority.decision == checkpoint.decision &&
      installed.authority.stream == checkpoint.stream && installed.authority.epoch == checkpoint.writer &&
      checkpoint.through ≤ installed.authority.through
  | _ => false

private def invocationAgrees (nonce : Vector UInt8 16) (authority : Authority) : Event → Bool
  | .probe read | .capture read | .answer read => read.nonce != nonce || read.authority == authority
  | _ => true

private def verifyBinding (observations : List Observation) (invocation : Invocation) : Except String Unit :=
  require (observations.all (fun observation => invocationAgrees invocation.nonce invocation.authority observation.event))
    "a read probe changed its certified decision"

def verify (observations : List Observation) (hash : ByteArray → IO Digest) : IO (Except String Nat) := do
  for observation in observations do
    if let .certificate record := observation.event then
      let fingerprint ← hash ("rtdb.logkeeper/decision/v1".toUTF8.push 0 ++ record.statement)
      if fingerprint != record.authority.decision then
        return .error "the portable statement belongs to another prefix"
  return do
    let mut answers := 0
    for effect in observations do
      let seen := findPrior observations effect
      match effect.event with
      | .certificate record =>
          require (observations.all (fun observation => match observation.event with
            | .certificate other => other.authority.decision != record.authority.decision || other.authority == record.authority
            | _ => true)) "decision fingerprint changed its certified scope"
      | .probe invocation =>
          verifyBinding observations invocation
          require (seen (hasCertificate invocation.authority)) "read probe lacks its exact installed certificate"
      | .capture invocation =>
          verifyBinding observations invocation
          require (seen (hasProbe invocation))
            "catalog capture lacks its exact certified read probe"
          require (seen (hasCertificate invocation.authority))
            "catalog capture precedes its observed installation certificate"
      | .answer invocation =>
          verifyBinding observations invocation
          require (seen (fun event => match event with | .capture other => other == invocation | _ => false))
            "answer lacks its exact certified catalog capture"
          require (seen (hasProbe invocation)) "answer precedes its observed certified read probe"
          require (seen (hasCertificate invocation.authority))
            "answer precedes its observed installation certificate"
          answers := answers + 1
      | .publication decision =>
          if let some fingerprint := decision.decision then
            require (seen (verifiesPublication decision fingerprint))
              "publication precedes its observed installation certificate"
      | .receipt decision =>
          require (seen (fun event => match event with | .publication other => other == decision | _ => false))
            "append receipt precedes its observed quorum publication"
          if let some fingerprint := decision.decision then
            require (seen (verifiesPublication decision fingerprint))
              "append receipt precedes its observed installation certificate"
      | .checkpoint checkpoint =>
          require (seen (coversCheckpoint checkpoint)) "checkpoint lacks its covering certified decision"
    pure answers

def decodeCaptures (captures : List String) : Except String (List Observation) := do
  let mut observations := []
  for (input, capture) in captures.zipIdx do
    for (line, offset) in (input.splitOn "\n").zipIdx do
      unless line.trimAscii.isEmpty do
        let event ← ((Json.parse line).bind decode).mapError (fun problem =>
          s!"capture {capture + 1}, observation {offset + 1}: {problem}")
        if let some event := event then
          observations := ⟨capture, offset, event⟩ :: observations
  pure observations.reverse

end RTDB.Reclaim.NativeCertificate
