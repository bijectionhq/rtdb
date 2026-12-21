import RTDB.Reclaim.Exec
import RTDB.Reclaim.State
import Lean.Data.Json

namespace RTDB.Reclaim.Native

open Lean (Json FromJson fromJson?)

structure Identity where
  name : Name
  digest : Option Digest
  deriving DecidableEq, Repr

structure SessionCoverage where
  renewal : Nat
  cuts : List Cuts
  deriving DecidableEq, Repr

inductive SessionState where
  | active (coverage : SessionCoverage)
  | expired

inductive SessionEdit where
  | register (coverage : SessionCoverage)
  | replace (coverage : SessionCoverage)
  | renew (coverage : SessionCoverage)
  | fence (coverage : Option SessionCoverage)
  | expire (observed : Nat)
  deriving Repr

structure TerminalIdentity where
  incarnation : Incarnation
  finalPosition : Position
  lastRecordDigest : Digest
  terminalDigest : Digest
  deriving DecidableEq, Repr

structure TerminalArm where
  identity : TerminalIdentity
  attempt : Nat
  deadline : Int
  acknowledged : Bool
  deriving Repr

structure TerminalApplication where
  identity : TerminalIdentity
  deadline : Int
  appliedAt : Int
  armReadbackRevision : Nat
  deriving Repr

inductive TerminalState where
  | active (arm : Option TerminalArm)
  | disposed (application : TerminalApplication)

inductive Edit where
  | install
  | advanceHead
  | retain
  | session (id : Incarnation) (edit : SessionEdit)
  | grant (names : List Identity)
  | settle (name : Identity)
  | armDisposal (arm : TerminalArm)
  | dispose (application : TerminalApplication)
  | releaseFork
  | trimReplica (through : Position)
  | trimSource (through : RTDB.Core.Intake)
  deriving Repr

structure CAS where
  sequence : Nat
  expected : Nat
  replacement : Nat
  epoch : Option Epoch
  head : Position
  edit : Edit
  deriving Repr

structure Issuance where
  identity : Identity
  revision : Nat
  sequence : Nat
  deriving Repr

structure Ledger where
  revision : Nat := 0
  epoch : Option Epoch := none
  head : Position := 0
  replicaFloor : Position := 0
  sourceFloors : List RTDB.Core.Intake := []
  issued : List Issuance := []
  sessions : List (Incarnation × SessionState) := []
  terminal : TerminalState := .active none

structure Readback where
  sequence : Nat
  revision : Nat
  identity : Identity

structure Deletion where
  sequence : Nat
  identity : Identity

inductive LocalEdit where
  | admitSlot
  | beginIO
  | close
  | drain
  | drop

structure LocalIdentity where
  session : Incarnation
  sequence : Nat
  deriving DecidableEq

structure LocalCoverage where
  revision : Nat
  cut : Position

structure LocalObservation where
  sequence : Nat
  slot : LocalIdentity
  edit : LocalEdit
  coverage : Option LocalCoverage

def LocalEdit.event (slot : Nat) : LocalEdit → Exec.Observations.Event
  | .admitSlot => .admitLocal slot
  | .beginIO => .beginIO slot
  | .close => .closeLocal slot
  | .drain => .drainIO slot
  | .drop => .dropLocal slot

inductive Observation where
  | committed (database : String) (value : CAS)
  | readback (database : String) (value : Readback)
  | deletion (database : String) (value : Deletion)
  | localSlot (database : String) (value : LocalObservation)

def Observation.database : Observation → String
  | .committed database _ | .readback database _ | .deletion database _
    | .localSlot database _ => database

def guard (condition : Bool) (refusal : String) : Except String Unit :=
  if condition then pure () else throw refusal

private def rootedCuts (cuts : List Cuts) : Bool :=
  (cuts.getLast?.any fun suffix => suffix.last.isNone) &&
  (cuts.dropLast.all fun point => point.last == some point.first) &&
  ((cuts.zip cuts.tail).all fun (earlier, later) => decide (earlier.first < later.first))

private def recordCoverage (cas : CAS) (coverage : SessionCoverage) :
    Except String (Option SessionState) := do
  guard (coverage.renewal == cas.replacement) "session renewal is not the committed revision"
  guard (rootedCuts coverage.cuts) "session coverage is not a suffix with ordered exact cuts"
  guard (coverage.cuts.all fun cuts =>
    decide (cuts.first ≤ cas.head) && cuts.last.all fun hi => decide (hi ≤ cas.head))
    "session coverage exceeds the committed head"
  return some (.active coverage)

private def SessionEdit.commit (edit : SessionEdit) (cas : CAS) (previous : Option SessionState) :
    Except String (Option SessionState) := do
  let active := previous.bind fun
    | .active coverage => some coverage
    | .expired => none
  match edit with
  | .register coverage =>
    guard previous.isNone "session incarnation was already registered"
    guard (coverage.cuts.length == 1) "session registration requires one suffix"
    recordCoverage cas coverage
  | .replace coverage =>
    let some old := active | throw "session replacement lacks an active registration"
    let next ← recordCoverage cas coverage
    guard (old.cuts.getLast?.any fun prior =>
      coverage.cuts.getLast?.any fun suffix => decide (prior.first ≤ suffix.first))
      "session replacement regresses the suffix"
    return next
  | .renew coverage =>
    guard (active.any fun old => old.cuts == coverage.cuts) "session renewal changes coverage"
    recordCoverage cas coverage
  | .fence coverage =>
    guard (active == coverage) "session fence changes the committed session"
    return previous
  | .expire observed =>
    guard (active.any fun old => old.renewal == observed) "session expiry compares an old renewal"
    return some .expired

def Ledger.commit (ledger : Ledger) (cas : CAS) : Except String Ledger := do
  guard (cas.expected == ledger.revision && cas.replacement == cas.expected + 1)
    "committed revisions do not form a consecutive ledger history"
  let next := { ledger with revision := cas.replacement }
  if let .install := cas.edit then
    let some epoch := cas.epoch | throw "install lacks a writer epoch"
    guard (ledger.epoch.all (· ≤ epoch) && cas.head == ledger.head)
      "install regresses the epoch or changes the head"
    return { next with epoch := some epoch }
  guard (cas.epoch.isSome && cas.epoch == ledger.epoch) "mutation lacks its installed epoch"
  if let .disposed _ := ledger.terminal then
    match cas.edit with
    | .grant _ | .settle _ | .releaseFork => pure ()
    | _ => throw "active mutation follows terminal disposal"
  if let .advanceHead := cas.edit then
    guard (decide (ledger.head ≤ cas.head)) "applied head regressed"
    return { next with head := cas.head }
  guard (cas.head == ledger.head) "mutation disagrees with the applied head"
  match cas.edit with
  | .armDisposal arm =>
    let .active prior := ledger.terminal | throw "terminal arm follows disposal"
    match prior with
    | none =>
      guard (!arm.acknowledged) "terminal acknowledgement lacks a committed proposal"
      guard (arm.attempt == 0) "initial terminal proposal does not start at attempt zero"
    | some previous =>
      guard (decide (previous.identity = arm.identity)) "terminal arm changes its exact identity"
      if arm.acknowledged then
        guard (previous.attempt == arm.attempt && previous.deadline == arm.deadline)
          "terminal acknowledgement differs from the current proposal"
      else
        guard (!previous.acknowledged) "terminal arm replaces an acknowledged deadline"
        guard (arm.attempt == previous.attempt + 1) "terminal proposal does not advance one attempt"
        guard (decide (previous.deadline ≤ arm.deadline)) "terminal arm regresses the deadline"
    return { next with terminal := .active (some arm) }
  | .dispose applied =>
    guard (applied.identity.finalPosition == ledger.head) "terminal disposal disagrees with the applied head"
    let .active (some arm) := ledger.terminal | throw "terminal disposal lacks a committed arm"
    guard (applied.armReadbackRevision == cas.expected) "terminal disposal uses a stale arm readback"
    guard (arm.acknowledged) "terminal disposal lacks an acknowledged deadline"
    guard (decide (arm.identity = applied.identity) && arm.deadline == applied.deadline)
      "terminal disposal changes the acknowledged arm"
    guard (decide (applied.deadline ≤ applied.appliedAt)) "terminal disposal precedes the deadline"
    return { next with terminal := .disposed applied, sessions := [] }
  | .releaseFork =>
    let .disposed _ := ledger.terminal | throw "terminal fork release lacks a disposed ledger"
    return next
  | .session id edit =>
    let previous := (ledger.sessions.find? fun entry => entry.1 == id).map Prod.snd
    let current ← edit.commit cas previous
    let others := ledger.sessions.filter fun entry => entry.1 != id
    return { next with sessions := current.elim others (fun value => (id, value) :: others) }
  | .grant names =>
    guard (!names.isEmpty) "grant batch is empty"
    let issued ← names.foldlM (fun issued identity => do
      guard (!(issued.any fun old => decide (old.identity.name = identity.name)))
        "allocation has multiple grant revisions"
      return ⟨identity, cas.replacement, cas.sequence⟩ :: issued) ledger.issued
    return { next with issued }
  | .settle identity =>
    guard (ledger.issued.any fun issued => decide (issued.identity = identity))
      "settlement has no exact grant"
    return next
  | .trimReplica through =>
    guard (decide (ledger.replicaFloor ≤ through ∧ through ≤ ledger.head))
      "replica trim regresses or exceeds the applied head"
    return { next with replicaFloor := through }
  | .trimSource through =>
    let floor := ledger.sourceFloors.find? fun prior => decide (prior.src = through.src)
    guard (floor.all fun prior => compare prior.coord through.coord != .gt)
      "source trim regresses for that source"
    let other := ledger.sourceFloors.filter fun prior => decide (prior.src ≠ through.src)
    return { next with sourceFloors := through :: other }
  | _ => return next

def verifyLocal (rows : List LocalObservation) : Except String Unit := do
  let slots := (rows.map (·.slot)).eraseDups
  let mut state : Exec.Observations.State := {}
  for row in rows do
    let some id := slots.findIdx? (fun slot => decide (slot = row.slot))
      | throw "local slot identity was not indexed"
    let some next := Exec.Observations.step state (row.edit.event id)
      | throw s!"invalid local slot transition at observation {row.sequence}"
    state := next

def Ledger.checkLocalCoverage (ledger : Ledger) (observation : LocalObservation)
    (coverage : LocalCoverage) : Except String Unit := do
  let entry := ledger.sessions.find? fun entry => entry.1 == observation.slot.session
  let some (_, .active session) := entry | throw "local admission lacks an active session at its revision"
  guard (decide (coverage.cut ≤ ledger.head) && (session.cuts.any fun cuts =>
    decide (cuts.first ≤ coverage.cut) && cuts.last.all fun last => decide (coverage.cut ≤ last)))
    "local admission lies outside its committed coverage"

def verifyLedger (rows : List Observation) : Except String Unit := do
  let locals := rows.filterMap fun row => match row with
    | .localSlot _ event => some event
    | _ => none
  let admissions := locals.filterMap fun observation => observation.coverage.map (fun coverage => (observation, coverage))
  let mut pending := admissions.mergeSort fun left right => decide (left.2.revision ≤ right.2.revision)
  let writes := rows.filterMap fun row => match row with
    | .committed _ cas => some cas
    | _ => none
  let writes := writes.mergeSort fun left right => decide (left.replacement ≤ right.replacement)
  let mut ledger : Ledger := {}
  for cas in writes do
    ledger ← ledger.commit cas
    let current := pending.takeWhile fun (_, coverage) => coverage.revision == ledger.revision
    for (observation, coverage) in current do
      ledger.checkLocalCoverage observation coverage
    pending := pending.drop current.length
  guard (ledger.revision > 0) "no committed ledger history"
  guard pending.isEmpty "local admission cites an absent ledger revision"
  let readbacks := rows.filterMap fun row => match row with
    | .readback _ read => some read
    | _ => none
  let deletions := rows.filterMap fun row => match row with
    | .deletion _ deletion => some deletion
    | _ => none
  for read in readbacks do
    guard (decide (read.revision ≤ ledger.revision) &&
      (ledger.issued.any fun issued =>
        decide (issued.identity = read.identity ∧ issued.revision ≤ read.revision)))
      "readback has no exact committed grant at its revision"
  for deletion in deletions do
    let observedGrant := ledger.issued.any fun issued =>
      decide (issued.identity = deletion.identity ∧ issued.sequence < deletion.sequence)
    let observedRead := readbacks.any fun read =>
      decide (read.identity = deletion.identity ∧ read.sequence < deletion.sequence)
    guard (observedGrant || observedRead) "provider effect precedes its exact grant observation"
  for cas in writes do
    if let .settle identity := cas.edit then
      guard (deletions.any fun deletion =>
        decide (deletion.identity = identity ∧ deletion.sequence < cas.sequence))
        "settlement precedes its exact provider confirmation"
  verifyLocal locals

def verify (rows : List Observation) : Except String Nat := do
  guard (!rows.isEmpty) "no reclamation observations"
  let databases := (rows.map (·.database)).eraseDups
  for database in databases do
    (verifyLedger (rows.filter (fun row => row.database == database))).mapError
      (fun issue => s!"ledger {database}: {issue}")
  return databases.length

private def nibble (digit : Char) : Option Nat :=
  if '0' ≤ digit ∧ digit ≤ '9' then some (digit.toNat - '0'.toNat)
  else if 'a' ≤ digit ∧ digit ≤ 'f' then some (digit.toNat - 'a'.toNat + 10)
  else none

private def hexBytes : List Char → Option (List UInt8)
  | [] => some []
  | first :: second :: rest => do
    let high ← nibble first
    let low ← nibble second
    return UInt8.ofNat (16 * high + low) :: (← hexBytes rest)
  | [_] => none

private def decodeDigest (text : String) : Except String Digest := do
  guard (text.length == 64) "wrong identity width"
  let some bytes := hexBytes text.toList | throw "identity is not lowercase hexadecimal"
  let array := bytes.toArray
  if size : array.size = 32 then return ⟨array, size⟩
  else throw "identity has the wrong byte length"

private def normalizeIncarnation (text : String) : String :=
  if text.length == 32 then "00000000000000000000000000000000" ++ text else text

private def decodeIncarnation (text : String) : Except String Incarnation := do
  return ⟨← decodeDigest (normalizeIncarnation text)⟩

private def fitsU64 (value : Nat) : Bool :=
  decide (value < 2 ^ 64)

private def decodeU64 (row : Json) (field : String) : Except String Nat := do
  let value ← row.getObjValAs? Nat field
  guard (fitsU64 value) s!"{field} is out of range"
  return value

private def decodeIdentity (database : String) (value : Json) : Except String Identity := do
  let name ← value.getObjVal? "name"
  let tagged ← name.getObj?
  let [(tag, fields)] := tagged.toList | throw "grant must name one object or key"
  let digestText : Option String ← value.getObjValAs? (Option String) "digest"
  match tag with
  | "object" =>
    let producer ← fields.getObjValAs? String "producer"
    let producer ← decodeIncarnation producer
    let sequence ← decodeU64 fields "sequence"
    let some text := digestText | throw "object grant has no content digest"
    let digest ← decodeDigest text
    return ⟨.obj ⟨producer, sequence⟩, some digest⟩
  | "key" =>
    let domain ← fields.getObjValAs? String "domain"
    guard (normalizeIncarnation domain == database && digestText.isNone) "invalid key domain or digest"
    let domain ← decodeIncarnation domain
    let generation ← decodeU64 fields "generation"
    return ⟨.key ⟨domain, generation⟩, none⟩
  | _ => throw "grant must name an object or key"

private def decodeReplicaTrim (row : Json) : Except String Position := do
  let trim ← row.getObjVal? "trim"
  let replica ← trim.getObjVal? "replica"
  decodeU64 replica "through"

private def decodeSourceTrim (row : Json) : Except String RTDB.Core.Intake := do
  let trim ← row.getObjVal? "trim"
  let source ← trim.getObjVal? "source"
  let identity ← source.getObjVal? "identity"
  let kind ← identity.getObjValAs? String "kind"
  guard (kind == "source") "invalid source trim identity"
  let point ← source.getObjVal? "through"
  let time ← point.getObjValAs? Int "time"
  let ordinal ← point.getObjValAs? Nat "ordinal"
  guard (decide (RTDB.Core.tMin ≤ time ∧ time ≤ RTDB.Core.tMax) && fitsU64 ordinal)
    "source trim coordinate is out of range"
  return ⟨.source, ⟨time, ordinal⟩⟩

private def decodeSessionCut (row : Json) : Except String Cuts := do
  let first ← row.getObjValAs? Position "first"
  let last ← row.getObjValAs? (Option Position) "last"
  guard (fitsU64 first && last.all fun hi => decide (first ≤ hi) && fitsU64 hi)
    "session cut interval is out of range"
  return ⟨first, last⟩

private def decodeSession (change : String) (row : Json) : Except String Edit := do
  let session ← row.getObjVal? "session"
  let id : Incarnation := ⟨← decodeDigest (← session.getObjValAs? String "identity")⟩
  let renewal ← session.getObjValAs? (Option Nat) "renewal_revision"
  let observed ← session.getObjValAs? (Option Nat) "observed_renewal_revision"
  guard (renewal.all fitsU64 && observed.all fitsU64) "session renewal revision is out of range"
  let cuts ← (← session.getObjValAs? (List Json) "cuts").mapM decodeSessionCut
  let coverage : Option SessionCoverage ← match renewal, cuts with
    | none, [] => pure none
    | some rev, first :: rest => pure (some ⟨rev, first :: rest⟩)
    | _, _ => throw "session renewal and coverage disagree"
  let edit ← match change, observed, coverage with
    | "register_session", none, some current => pure (.register current)
    | "replace_session", none, some current => pure (.replace current)
    | "renew_session", none, some current => pure (.renew current)
    | "fence_session", none, advertised => pure (.fence advertised)
    | "expire_session", some revision, none => pure (.expire revision)
    | _, _, _ => throw "invalid reclamation session edit"
  return .session id edit

private def decodeTime (row : Json) (field : String) : Except String Int := do
  let value ← row.getObjValAs? Int field
  guard (decide (RTDB.Core.tMin ≤ value ∧ value ≤ RTDB.Core.tMax)) s!"{field} is out of range"
  return value

private def decodeTerminalIdentity (database : String) (row : Json) : Except String TerminalIdentity := do
  let text ← row.getObjValAs? String "incarnation"
  let incarnation : Incarnation := ⟨← decodeDigest text⟩
  guard (text == database) "terminal identity names another database"
  let finalPosition ← decodeU64 row "final_position"
  let lastRecordDigest ← decodeDigest (← row.getObjValAs? String "last_record_digest")
  let terminalDigest ← decodeDigest (← row.getObjValAs? String "terminal_digest")
  return ⟨incarnation, finalPosition, lastRecordDigest, terminalDigest⟩

private def decodeTerminalArm (database : String) (row : Json) : Except String Edit := do
  let terminal ← row.getObjVal? "terminal"
  let identity ← decodeTerminalIdentity database terminal
  let attempt ← decodeU64 terminal "attempt"
  let deadline ← decodeTime terminal "deadline_micros"
  let acknowledged ← terminal.getObjValAs? Bool "acknowledged"
  return .armDisposal ⟨identity, attempt, deadline, acknowledged⟩

private def decodeTerminalApplication (database : String) (row : Json) : Except String Edit := do
  let terminal ← row.getObjVal? "terminal"
  let identity ← decodeTerminalIdentity database terminal
  let deadline ← decodeTime terminal "acknowledged_deadline_micros"
  let appliedAt ← decodeTime terminal "applied_at_micros"
  let armReadbackRevision ← decodeU64 terminal "arm_readback_revision"
  return .dispose ⟨identity, deadline, appliedAt, armReadbackRevision⟩

private def decodeCAS (sequence : Nat) (database : String) (row : Json) : Except String CAS := do
  let expected ← decodeU64 row "expected_revision"
  let replacement ← decodeU64 row "replacement_revision"
  let epoch ← row.getObjValAs? (Option Epoch) "epoch"
  guard (epoch.all fitsU64) "epoch is out of range"
  let head ← decodeU64 row "head"
  let change ← row.getObjValAs? String "change"
  let entries ← row.getObjValAs? (List Json) "grants"
  let names ← entries.mapM (decodeIdentity database)
  let edit ← match change, names with
    | "install", [] => pure .install
    | "advance_head", [] => pure .advanceHead
    | "allocate", [] | "release_allocation", [] | "retain_checkpoint", [] => pure .retain
    | "grant", batch => pure (.grant batch)
    | "settle", [name] => pure (.settle name)
    | "erasure_disposal_arm", [] => decodeTerminalArm database row
    | "erasure_dispose", [] => decodeTerminalApplication database row
    | "release_fork", [] => pure .releaseFork
    | "trim_replica", [] => pure (.trimReplica (← decodeReplicaTrim row))
    | "trim_source", [] => pure (.trimSource (← decodeSourceTrim row))
    | "register_session", [] | "replace_session", [] | "renew_session", []
      | "fence_session", [] | "expire_session", [] => decodeSession change row
    | _, _ => throw "invalid reclamation CAS edit"
  return ⟨sequence, expected, replacement, epoch, head, edit⟩

private def decodeLocal (sequence : Nat) (edit : LocalEdit) (row : Json) :
    Except String LocalObservation := do
  let session ← row.getObjValAs? String "session"
  let session ← decodeIncarnation session
  let slot ← row.getObjValAs? Nat "slot_sequence"
  guard (fitsU64 slot) "local slot sequence is out of range"
  let cut ← (row.getObjVal? "cut").toOption.mapM fun _ => decodeU64 row "cut"
  let revision ← (row.getObjVal? "coverage_revision").toOption.mapM fun _ =>
    decodeU64 row "coverage_revision"
  let coverage ← match edit, cut, revision with
    | .admitSlot, some cut, some revision => pure (some ⟨revision, cut⟩)
    | .admitSlot, _, none | _, none, none => pure none
    | .admitSlot, none, some _ => throw "local coverage revision requires its cut"
    | _, _, _ => throw "coverage fields are only valid on local admission"
  return ⟨sequence, ⟨session, slot⟩, edit, coverage⟩

private def decode (sequence : Nat) (kind : String) (row : Json) : Except String (Option Observation) := do
  if kind == "reclamation_cas" then
    let outcome ← row.getObjValAs? String "outcome"
    guard (["committed", "conflict", "unknown"].contains outcome) "invalid CAS outcome"
    if outcome != "committed" then return none
  let database := normalizeIncarnation (← row.getObjValAs? String "database")
  let _ ← decodeDigest database
  match kind with
  | "reclamation_cas" =>
    return some (.committed database (← decodeCAS sequence database row))
  | "reclamation_grant_readback" =>
    let revision ← decodeU64 row "revision"
    let actual ← decodeIdentity database (← row.getObjVal? "grant")
    return some (.readback database ⟨sequence, revision, actual⟩)
  | "reclamation_delete_confirmed" =>
    let outcome ← row.getObjValAs? String "outcome"
    guard (["deleted", "absent"].contains outcome) "provider effect has no confirmation"
    let actual ← decodeIdentity database (← row.getObjVal? "grant")
    return some (.deletion database ⟨sequence, actual⟩)
  | "reclamation_local_admit" => return some (.localSlot database (← decodeLocal sequence .admitSlot row))
  | "reclamation_io_begin" => return some (.localSlot database (← decodeLocal sequence .beginIO row))
  | "reclamation_local_close" => return some (.localSlot database (← decodeLocal sequence .close row))
  | "reclamation_io_drain" => return some (.localSlot database (← decodeLocal sequence .drain row))
  | "reclamation_local_drop" => return some (.localSlot database (← decodeLocal sequence .drop row))
  | _ => throw "unknown reclamation observation"

def check (input : String) : Except String Nat := do
  let mut rows : List Observation := []
  let mut previous : Nat := 0
  for (line, offset) in (input.splitOn "\n").zipIdx do
    let line := line.trimAscii.toString
    let prefixed := line.startsWith "RTDB_DST "
    let payload := if prefixed then (line.drop 9).toString else line
    if prefixed || payload.startsWith "{" then
      let context (reason : String) := s!"line {offset + 1}: {reason}"
      let row ← (Json.parse payload).mapError context
      let kind ← (row.getObjValAs? String "event").mapError context
      if kind.startsWith "reclamation_" then
        let schema ← (row.getObjValAs? Nat "schema_version").mapError context
        let sequence ← (decodeU64 row "seq").mapError context
        (guard (schema == 1 && previous < sequence) "invalid trace schema or sequence").mapError context
        previous := sequence
        if let some observation ← (decode sequence kind row).mapError context then
          rows := observation :: rows
  verify rows.reverse

namespace ReaderSession

def active (owner : Incarnation) (head revision first : Nat) : Ledger :=
  { epoch := some 1, head, revision, sessions := [(owner, .active ⟨revision, [⟨first, none⟩]⟩)] }

def admission (owner : Incarnation) (prior : Nat) : LocalObservation :=
  ⟨2, ⟨owner, 1⟩, .admitSlot, some ⟨1, prior⟩⟩

/-- A local history starting at an installed writer and applied head.
Renew in place while IO is outstanding. The comparison for expiry uses
the renewal, even when the protected suffix has not moved at all. -/
def Lineage (owner : Incarnation) (prior cut head : Nat) : Prop :=
  let initial : Ledger := { epoch := some 1, head }
  let registered := active owner head 1 prior
  let renewed := active owner head 2 prior
  initial.commit ⟨1, 0, 1, some 1, head, .session owner (.register ⟨1, [⟨prior, none⟩]⟩)⟩ =
    .ok registered ∧
  registered.checkLocalCoverage (admission owner prior) ⟨1, prior⟩ = .ok () ∧
  registered.commit ⟨4, 1, 2, some 1, head, .session owner (.renew ⟨2, [⟨prior, none⟩]⟩)⟩ =
    .ok renewed ∧
  (renewed.commit ⟨5, 2, 3, some 1, head, .session owner (.expire 1)⟩).toOption = none ∧
  renewed.commit ⟨8, 2, 3, some 1, head, .session owner (.replace ⟨3, [⟨cut, none⟩]⟩)⟩ =
    .ok (active owner head 3 cut) ∧
  ((active owner head 3 cut).checkLocalCoverage (admission owner prior) ⟨3, prior⟩).toOption = none

set_option maxHeartbeats 2000000 in
theorem lineage (owner : Incarnation) {prior cut head : Nat}
    (advance : prior < cut) (applied : cut ≤ head) : Lineage owner prior cut head := by
  have priorCut := Nat.le_of_lt advance
  have within := Nat.le_trans priorCut applied
  simp [Lineage, active, admission, Ledger.commit, Ledger.checkLocalCoverage, SessionEdit.commit,
    recordCoverage, rootedCuts, guard, within, applied, priorCut, Nat.not_le_of_lt advance,
    Bind.bind, Except.bind, Pure.pure, Except.pure, List.find?, Option.elim, Option.any,
    Option.all, Option.bind, Option.map, List.all, List.any]
  exact ⟨rfl, rfl⟩

end ReaderSession

end RTDB.Reclaim.Native
