import Lean.Data.Json

namespace RTDB.Reclaim.ResidenceProjection

open Lean (Json FromJson fromJson? toJson)

structure Publication where
  key : String
  version : String
  epoch : Int
  deriving DecidableEq

structure Scope where
  history : String
  residence : String
  fork : String
  publications : List (String × Publication)
  loglets : Array String
  claims : Json

structure Observation where
  kind : String
  cut : Int
  body : String
  epoch : Int
  outcome : String
  systemTime : Int

private def require (valid : Bool) (problem : String) : Except String Unit :=
  if valid then pure () else throw problem

private def field [FromJson α] (row : Json) (name : String) : Except String α :=
  row.getObjValAs? α name

private def withDefault [FromJson α] (row : Json) (name : String) (fallback : α) : Except String α :=
  match row.getObjVal? name with
  | .error _ => pure fallback
  | .ok value => fromJson? value

private def decodePublication (row : Json) : Except String Publication := do
  pure ⟨← field row "key", ← field row "version", ← field row "epoch"⟩

private def decodeScope (trace : Json) : Except String Scope := do
  let history : String ← field trace "history"
  let residence : String ← field trace "residence"
  let fork : String ← field trace "fork"
  require (!([history, residence, fork].any String.isEmpty) && residence != fork)
    "the trace needs a history and distinct residences"
  let published ← trace.getObjVal? "publications"
  let object ← published.getObj?
  require (object.size == 3) "expected the three model publications"
  let mut publications := []
  for role in ["old", "shared", "new"] do
    let publication ← decodePublication (← published.getObjVal? role)
    require (publication.key.startsWith (residence ++ "/") && !publication.version.isEmpty &&
      !(publications.any fun (_, older) => older.key == publication.key && older.version == publication.version))
      "invalid or aliased publication"
    require (publication.epoch == (if role == "new" then 1 else 0))
      "publication belongs to another naming epoch"
    publications := (role, publication) :: publications
  let loglets : Array String ← field trace "loglets"
  match loglets.toList with
  | [first, successor] =>
      require (!first.isEmpty && !successor.isEmpty && first != successor) "expected two exact loglet identities"
  | _ => throw "expected two exact loglet identities"
  let attempt : String ← field trace "attempt"
  let keySlot : String ← field trace "key_slot"
  require (!attempt.isEmpty && !keySlot.isEmpty) "the trace needs an attempt and a key slot"
  pure ⟨history, residence, fork, publications, loglets, trace⟩

private def Scope.compare (scope : Scope) (row : Json) (fieldName : String) (problem : String)
    (claim := fieldName) : Except String Unit := do
  let observed : String ← (field row fieldName).mapError fun _ => problem
  let recorded : String ← (field scope.claims claim).mapError fun _ => problem
  require (!recorded.isEmpty && observed == recorded) problem

private def Scope.role (scope : Scope) (row : Json) : Except String String := do
  let publication ← decodePublication (← row.getObjVal? "publication")
  let some (role, _) := scope.publications.find? (fun (_, recorded) => decide (recorded = publication))
    | throw "observation names another publication"
  pure role

private def transports := ["admit-transport-answer", "handoff-transport-answer",
  "advance-transport-time", "refuse-transport-answer"]
private def erasures := ["prepare-erasure", "arm-erasure", "revoke-key", "read-old-cache"]
private def forkInventory := ["select-fork-inventory", "verify-fork-inventory"]
private def forkMembers := ["verify-fork-replacement", "withdraw-fork-edge"]
private def detachedEffects := ["grant-detached-body", "withdraw-body-key", "remove-detached-body", "settle-detached-body"]

private def Scope.project (scope : Scope) (row : Json) : Except String Observation := do
  let history : String ← field row "history"
  let residence : String ← field row "residence"
  require (history == scope.history && residence == scope.residence) "observation crosses a residence"
  let kind : String ← field row "event"
  let cut ← withDefault row "cut" (-1 : Int)
  let epoch ← withDefault row "epoch" (-1 : Int)
  let systemTime ← withDefault row "system_time" (-1 : Int)
  let outcome ← withDefault row "outcome" ""
  let transport := transports.contains kind
  let erasure := erasures.contains kind
  let body ← if transport || erasure ||
      ["install", "authorize-version", "remove-version", "settle-version", "copy-fork", "erase-residence"].contains kind then
    scope.role row
  else if detachedEffects.contains kind then do
    scope.compare row "unit" "detached effect names another publication" "detached_unit"
    pure "detached"
  else if forkInventory.contains kind then do
    scope.compare row "inventory" "fork inventory differs from the selected closure" "fork_inventory"
    pure "closure"
  else if forkMembers.contains kind then do
    scope.compare row "pack_member" "fork edge names another pack member" "fork_pack_member"
    pure "pack-member"
  else if ["enroll-repair-inventory", "verify-repair-inventory", "replay-repair-inventory"].contains kind then do
    scope.compare row "inventory" "repair inventory differs from the enrolled primary" "repair_inventory"
    pure "primary"
  else
    withDefault row "body" ""
  if ["install-body-census", "grant-detached-body"].contains kind then
    scope.compare row "recovery_root" "body census names another committed recovery closure"
    scope.compare row "decision" "body census names another committed recovery closure"
  let forkEffect := forkInventory.contains kind || forkMembers.contains kind
  if forkEffect || ["prepare-fork", "publish-fork", "copy-fork"].contains kind then
    let destination : String ← field row "destination"
    require (destination == scope.fork) (if forkEffect then "fork inventory names another residence"
      else "fork observation names a different residence")
  let readIndex := ["read-index", "capture-fresh"].contains kind
  if readIndex || kind == "change-loglet" then
    let loglet : String ← field row "loglet"
    require ((epoch == 0 || epoch == 1) && scope.loglets[epoch.toNat]? == some loglet)
      "loglet identity does not match its epoch"
  if ["certify-decision", "publish-decision", "ack-commit"].contains kind || (readIndex && cut > 0) then
    scope.compare row "decision" "decision belongs to another committed prefix"
  if ["install-recovery-fence", "authorize-version", "trim"].contains kind then
    scope.compare row "recovery_root" "recovery fence names another closure"
  if ["attempt-outcome", "receipt-clock", "redeem-receipt", "collect-receipt"].contains kind then
    scope.compare row "attempt" "receipt observation names another attempt"
  if transport || erasure then
    scope.compare row "key_slot" "observation names another key slot"
  if transport then
    scope.compare row "answer" "transport observation names another answer"
  if kind == "handoff-transport-answer" then
    require (["partial", "complete"].contains outcome) "transport handoff has no delivery state"
  pure ⟨kind, cut, body, epoch, outcome, systemTime⟩

def encode (observation : Observation) : Json :=
  .arr #[toJson observation.kind, toJson observation.cut, toJson observation.body,
    toJson observation.epoch, toJson observation.outcome, toJson observation.systemTime]

def project (trace : Json) : Except String (List Observation) := do
  let scope ← decodeScope trace
  let events ← (← trace.getObjVal? "events").getArr?
  require (!events.isEmpty) "the composed trace is empty"
  events.toList.zipIdx.mapM fun (event, index) =>
    (scope.project event).mapError fun problem => s!"composed observation {index + 1}: {problem}"

end RTDB.Reclaim.ResidenceProjection
