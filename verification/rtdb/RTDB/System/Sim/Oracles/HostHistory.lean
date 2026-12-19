import RTDB.System.Sim.Oracle

set_option autoImplicit false

/-!
# Host simulation history law

The oracle of the host deterministic simulations, stated once.
`rust/crates/host/tests/support/history_law.rs` is its executable transliteration: one Rust
function per clause below, with the clause's name, and the host simulations
(`rust/crates/host/tests/sim.rs` and `rust/crates/host/tests/sim_model.rs`) judge every seed
through it.
Each clause names the `spec/rtdb.allium` system guarantee it refines; the correspondence, with
the guarantees no simulation checks, is `verification/rtdb/TRACE.md` § Simulation oracles.

A history is what the database's own bitemporal history answers (`FOR SYSTEM_TIME ALL`) and
what its clients were told.
Every write tags the version it makes with a value unique to that operation, so a version names
the operation that wrote it.
-/

namespace RTDB.System.Sim

/-- A row as the simulations read it back: `_id`, the tag of the operation that wrote it, and
its counter `n`. -/
structure HostRow where
  id : Int
  tag : String
  n : Int
  deriving DecidableEq, Repr

/-- One version of the bitemporal history: its row and its system-time interval
`[sysFrom, sysTo)`, open while `sysTo` is `none`. -/
structure HostVersion where
  row : HostRow
  sysFrom : Int
  sysTo : Option Int
  deriving DecidableEq, Repr

/-- `v` is visible at system time `cut`. -/
def HostVersion.openAt (v : HostVersion) (cut : Int) : Bool :=
  decide (v.sysFrom ≤ cut) && v.sysTo.all (fun upper => decide (cut < upper))

/-- `v` is a non-empty interval that ends no later than `t`. -/
def HostVersion.endsBy (v : HostVersion) (t : Int) : Bool :=
  match v.sysTo with
  | some upper => decide (v.sysFrom < upper) && decide (upper ≤ t)
  | none => false

/-- `v` is alive just before system time `t`, which an operation committed at `t` acts on. -/
def HostVersion.aliveBefore (v : HostVersion) (key t : Int) : Bool :=
  decide (v.row.id = key) && decide (v.sysFrom < t) && v.sysTo.all (fun upper => decide (t ≤ upper))

inductive HostOp where
  | insert (key : Int) (tag : String)
  | increment (key : Int) (tag : String)
  | rollbackInsert (key : Int) (tag : String)
  | delete (key : Int)
  | erase (key : Int)
  | transfer
  deriving DecidableEq, Repr

def HostOp.tag : HostOp → Option String
  | .insert _ tag | .increment _ tag | .rollbackInsert _ tag => some tag
  | .delete _ | .erase _ | .transfer => none

/-- What the client was told: committed at a system time, definitely not applied, or in doubt. -/
inductive HostAnswer where
  | committed (time : Int)
  | refused
  | inDoubt
  deriving DecidableEq, Repr

def HostAnswer.committedTime : HostAnswer → Option Int
  | .committed time => some time
  | .refused | .inDoubt => none

structure HostAttempt where
  op : HostOp
  answer : HostAnswer
  deriving DecidableEq, Repr

/-- A read of the current rows (`cut = none`) or of the rows `FOR SYSTEM_TIME AS OF cut`. -/
structure HostRead where
  cut : Option Int
  rows : List HostRow
  deriving DecidableEq, Repr

structure HostHistory where
  attempts : List HostAttempt
  versions : List HostVersion
  reads : List HostRead
  balances : List Int
  openingTotal : Int
  deriving DecidableEq, Repr

/-- Another committed delete, insert or increment of `key` at `t`, or an in-doubt delete of
`key`, ended the version alive before `t`. -/
def HostAttempt.closesAt (o : HostAttempt) (key t : Int) (skip : String) : Bool :=
  match o.op, o.answer with
  | .delete k, .committed e => decide (k = key) && decide (e = t)
  | .delete k, .inDoubt => decide (k = key)
  | .insert k tag, .committed e | .increment k tag, .committed e =>
    decide (k = key) && decide (e = t) && decide (tag ≠ skip)
  | _, _ => false

namespace HostHistory

/-- An erase of `key` committed or may have committed. -/
def touchedByErase (h : HostHistory) (key : Int) : Prop :=
  ∃ a ∈ h.attempts, a.op = HostOp.erase key ∧ a.answer ≠ HostAnswer.refused

instance (h : HostHistory) (key : Int) : Decidable (touchedByErase h key) := by
  unfold touchedByErase; infer_instance

/-- `LogicalErasure`: no version that predates a committed erase of its key is visible. -/
def erasedVersionsInvisible (h : HostHistory) : Prop :=
  ∀ v ∈ h.versions, ∀ a ∈ h.attempts, a.op = HostOp.erase v.row.id →
    a.answer.committedTime.all (fun e => decide (e ≤ v.sysFrom)) = true

/-- `KeyedRetryOnce` and `SerialHistory` (`VersionsNeverReused`): an operation's tag names at
most one version. -/
def tagsNameOneVersion (h : HostHistory) : Prop :=
  (h.versions.map (fun v => v.row.tag)).Nodup

/-- `DefiniteOutcome` and `DurableAcknowledgement`: every version was written by an attempt
that was not refused, and starts at the system time any committed attempt was told. -/
def versionsHaveAuthors (h : HostHistory) : Prop :=
  ∀ v ∈ h.versions,
    (∃ a ∈ h.attempts, a.op.tag = some v.row.tag ∧ a.answer ≠ HostAnswer.refused) ∧
    ∀ a ∈ h.attempts, a.op.tag = some v.row.tag →
      a.answer.committedTime.all (fun e => decide (e = v.sysFrom)) = true

/-- What an attempt acknowledged at system time `t` must have left in the history. -/
def acknowledgedAt (h : HostHistory) (a : HostAttempt) (t : Int) : Prop :=
  match a.op with
  | .insert key tag => ¬ h.touchedByErase key → ∃ v ∈ h.versions, v.row.tag = tag
  | .increment key tag => ¬ h.touchedByErase key →
      (∃ v ∈ h.versions, v.row.tag = tag) ∨
      ∀ p ∈ h.versions, p.aliveBefore key t = true →
        p.sysTo = some t ∧ ∃ o ∈ h.attempts, o.closesAt key t tag = true
  | .delete key => ¬ h.touchedByErase key →
      ∀ p ∈ h.versions, p.aliveBefore key t = true → p.sysTo = some t
  | _ => True

instance (h : HostHistory) (a : HostAttempt) (t : Int) : Decidable (acknowledgedAt h a t) := by
  unfold acknowledgedAt
  cases a.op <;> infer_instance

/-- `DurableAcknowledgement`: an acknowledged insert left its version, and an acknowledged
increment or delete acted on the row present just before it.
A zero-row update or delete commits at its snapshot's time and mints no version, so a version
another operation already ended at that time satisfies it.
Keys an erase touched are exempt: their history is masked, not lost. -/
def acknowledgedDurable (h : HostHistory) : Prop :=
  ∀ a ∈ h.attempts, a.answer.committedTime.all (fun t => decide (acknowledgedAt h a t)) = true

/-- `SerialHistory`: the versions of one row tile system time, each one non-empty and closed
before the next begins. -/
def versionsTile (versions : List HostVersion) : Prop :=
  ∀ v ∈ versions, ∀ w ∈ versions, v.row.id = w.row.id → v ≠ w →
    v.endsBy w.sysFrom = true ∨ w.endsBy v.sysFrom = true

/-- `SerializableDecision`: an increment's version immediately follows its predecessor and
holds its counter plus one (no lost update); the first version of a row is an increment only
where an erase masked what it incremented; an inserted version holds `n = 0`. -/
def incrementsFollow (h : HostHistory) : Prop :=
  ∀ w ∈ h.versions,
    ((∃ a ∈ h.attempts, a.op = HostOp.increment w.row.id w.row.tag) →
      (∃ v ∈ h.versions, v.row.id = w.row.id ∧ v.sysTo = some w.sysFrom ∧ w.row.n = v.row.n + 1) ∨
      (h.touchedByErase w.row.id ∧ ∀ v ∈ h.versions, v.row.id = w.row.id → w.sysFrom ≤ v.sysFrom)) ∧
    ((∃ a ∈ h.attempts, a.op = HostOp.insert w.row.id w.row.tag) → w.row.n = 0)

/-- What a read must have answered: at a system time, exactly the history sliced at that
instant; at the head during the run, versions of the history or rows of keys an erase touched. -/
def cutAnswered (h : HostHistory) (r : HostRead) : Prop :=
  match r.cut with
  | some cut => r.rows.Perm ((h.versions.filter (fun v => v.openAt cut)).map (fun v => v.row))
  | none => ∀ row ∈ r.rows, (∃ v ∈ h.versions, v.row = row) ∨ h.touchedByErase row.id

instance (h : HostHistory) (r : HostRead) : Decidable (cutAnswered h r) := by
  unfold cutAnswered
  cases r.cut <;> infer_instance

/-- `ExactCut` and `ReferenceAnswer`: every read answers its cut of the history. -/
def exactCuts (h : HostHistory) : Prop :=
  ∀ r ∈ h.reads, cutAnswered h r

/-- `ExactCut` at the head: the current answer is the history's open versions. -/
def currentIsOpen (versions : List HostVersion) (current : List HostRow) : Prop :=
  current.Perm ((versions.filter (fun v => v.sysTo.isNone)).map (fun v => v.row))

/-- `SerializableDecision`: a transfer moves value atomically, so every read of the accounts sums
to the opening total. -/
def conservedTransfers (h : HostHistory) : Prop :=
  ∀ balance ∈ h.balances, balance = h.openingTotal

/-- The law the host model simulation checks on every seed and phase. -/
def Holds (h : HostHistory) : Prop :=
  erasedVersionsInvisible h ∧ tagsNameOneVersion h ∧ versionsHaveAuthors h ∧
  acknowledgedDurable h ∧ versionsTile h.versions ∧ incrementsFollow h ∧ exactCuts h ∧
  conservedTransfers h

instance (versions : List HostVersion) (current : List HostRow) :
    Decidable (currentIsOpen versions current) := by
  unfold currentIsOpen; infer_instance

instance (h : HostHistory) : Decidable (Holds h) := by
  unfold Holds erasedVersionsInvisible tagsNameOneVersion versionsHaveAuthors acknowledgedDurable
    versionsTile incrementsFollow exactCuts conservedTransfers
  infer_instance

end HostHistory

/-- The host model simulation oracle (`sim_model.rs` `judge`). -/
def hostHistory : Oracle HostHistory where
  name := .history
  Holds := HostHistory.Holds
  check := fun h => decide (HostHistory.Holds h)
  decides := fun _ => decide_eq_true_iff
  antecedent := fun h => !h.versions.isEmpty

/-! ## Linearizable receipts and reads (`sim.rs` `LinearizabilityOracle`) -/

/-- A committed write receipt: the key, the value written, its commit version and its system
time. -/
structure Receipt where
  key : Int
  value : String
  version : Nat
  time : Int
  deriving DecidableEq, Repr

/-- A linearizable read: the causal floor the reader already knew and the cut it observed. -/
structure CutObservation where
  floorVersion : Nat
  floorTime : Int
  cutVersion : Nat
  cutTime : Int
  rows : List (Int × String)
  deriving DecidableEq, Repr

structure Linearized where
  receipts : List Receipt
  /-- Values whose write may have applied: the client could not tell. -/
  inDoubt : List (Int × String)
  reads : List CutObservation
  final : CutObservation
  deriving DecidableEq, Repr

namespace Linearized

/-- The value of `key` at commit version `cut`: the receipt with the greatest version at or
below it. -/
def valueAt (receipts : List Receipt) (key : Int) (cut : Nat) : Option String :=
  ((receipts.filter (fun r => decide (r.key = key) && decide (r.version ≤ cut))).foldl
    (fun (best : Option Receipt) r => match best with
      | some b => if b.version < r.version then some r else some b
      | none => some r) none).map (fun r => r.value)

/-- The value `r` answered for `key` is one whose write is in doubt. -/
def doubted (l : Linearized) (r : CutObservation) (key : Int) : Bool :=
  (r.rows.lookup key).any (fun value => decide ((key, value) ∈ l.inDoubt))

/-- `SerialHistory` (`InstantsStrictlyIncrease`, `VersionsNeverReused`): commit versions are
unique and system time strictly increases with them. -/
def receiptsStrictlyIncrease (l : Linearized) : Prop :=
  (l.receipts.map (fun r => r.version)).Nodup ∧
  ∀ a ∈ l.receipts, ∀ b ∈ l.receipts, a.version < b.version → a.time < b.time

/-- `SerialHistory` (head-lease reads observe the order): no read regresses below what its reader
already knew. -/
def readsAboveFloor (l : Linearized) : Prop :=
  ∀ r ∈ l.final :: l.reads, r.floorVersion ≤ r.cutVersion ∧ r.floorTime ≤ r.cutTime

/-- `ExactCut`: a read at commit version `cut` holds exactly the latest committed value of every
key at or below `cut`, except that a value whose write is in doubt may stand in for a key's
value.
This is weaker than `ExactCut` for in-doubt writes: the oracle cannot order an in-doubt write it
never saw acknowledged, so a stale in-doubt value is admitted (TRACE.md § Simulation oracles). -/
def readsAtCut (l : Linearized) : Prop :=
  ∀ r ∈ l.final :: l.reads,
    (∀ w ∈ l.receipts, w.version ≤ r.cutVersion →
      (r.rows.lookup w.key = valueAt l.receipts w.key r.cutVersion ∨ l.doubted r w.key = true)) ∧
    ∀ kv ∈ r.rows, valueAt l.receipts kv.1 r.cutVersion = some kv.2 ∨ (kv.1, kv.2) ∈ l.inDoubt

/-- `DurableAcknowledgement`: the quiescent read after every fault healed is at or above the last
receipt and holds every key's last committed value exactly. -/
def finalReadComplete (l : Linearized) : Prop :=
  (∀ w ∈ l.receipts, w.version ≤ l.final.cutVersion ∧ w.time ≤ l.final.cutTime) ∧
  ∀ w ∈ l.receipts, l.final.rows.lookup w.key = valueAt l.receipts w.key l.final.cutVersion

def Holds (l : Linearized) : Prop :=
  l.receipts ≠ [] ∧ receiptsStrictlyIncrease l ∧ readsAboveFloor l ∧ readsAtCut l ∧
  finalReadComplete l

instance (l : Linearized) : Decidable (Holds l) := by
  unfold Holds receiptsStrictlyIncrease readsAboveFloor readsAtCut finalReadComplete
  infer_instance

end Linearized

/-- The whole-cluster chaos simulation oracle (`sim.rs` `LinearizabilityOracle::verify_strict`). -/
def linearizable : Oracle Linearized where
  name := .linearizable
  Holds := Linearized.Holds
  check := fun l => decide (Linearized.Holds l)
  decides := fun _ => decide_eq_true_iff
  antecedent := fun l => !l.receipts.isEmpty

/-! ## Negative controls

Each control is a history a defect would produce, and the law rejects it. -/

private def hostRow (id : Int) (tag : String) (n : Int) : HostRow := ⟨id, tag, n⟩

private def hostBase : HostHistory where
  attempts := [⟨.insert 1 "a", .committed 10⟩, ⟨.increment 1 "b", .committed 20⟩]
  versions := [⟨hostRow 1 "a" 0, 10, some 20⟩, ⟨hostRow 1 "b" 1, 20, none⟩]
  reads := [⟨some 15, [hostRow 1 "a" 0]⟩, ⟨none, [hostRow 1 "b" 1]⟩]
  balances := [400]
  openingTotal := 400

example : hostHistory.check hostBase = true := by decide

/-- A lost update: the increment's version did not add one to its predecessor. -/
theorem lost_update_rejected : hostHistory.check
    { hostBase with versions := [⟨hostRow 1 "a" 0, 10, some 20⟩, ⟨hostRow 1 "b" 0, 20, none⟩],
                reads := [] } = false := by decide

/-- An acknowledged insert whose version is gone after restart (lost acknowledged write). -/
theorem acknowledged_insert_lost_rejected : hostHistory.check
    { hostBase with attempts := hostBase.attempts ++ [⟨.insert 2 "c", .committed 30⟩] } = false := by decide

/-- A definitely refused write that nevertheless left a version (phantom write). -/
theorem refused_write_visible_rejected : hostHistory.check
    { hostBase with attempts := hostBase.attempts ++ [⟨.insert 2 "c", .refused⟩],
                versions := hostBase.versions ++ [⟨hostRow 2 "c" 0, 30, none⟩], reads := [] } = false := by decide

/-- Two versions of one row overlap in system time. -/
theorem overlapping_versions_rejected : hostHistory.check
    { hostBase with versions := [⟨hostRow 1 "a" 0, 10, some 25⟩, ⟨hostRow 1 "b" 1, 20, none⟩], reads := [] } = false := by
  decide

/-- A version written before a committed erase of its key is still visible (resurrection). -/
theorem erased_version_visible_rejected : hostHistory.check
    { hostBase with attempts := hostBase.attempts ++ [⟨.erase 1, .committed 30⟩] } = false := by decide

/-- A historical read answers another cut than the one it asked for. -/
theorem wrong_cut_rejected : hostHistory.check
    { hostBase with reads := [⟨some 25, [hostRow 1 "a" 0]⟩] } = false := by decide

/-- The current answer still holds a version the history closed (a stale head after restart). -/
theorem stale_current_rejected :
    decide (HostHistory.currentIsOpen hostBase.versions [hostRow 1 "a" 0]) = false := by decide

example : decide (HostHistory.currentIsOpen hostBase.versions [hostRow 1 "b" 1]) = true := by decide

/-- A transfer applied one leg only. -/
theorem torn_transfer_rejected : hostHistory.check { hostBase with balances := [400, 397] } = false := by
  decide

private def hostReceipts : List Receipt := [⟨1, "x", 1, 10⟩, ⟨1, "y", 2, 20⟩]

private def observedAt (version : Nat) (time : Int) (rows : List (Int × String)) : CutObservation :=
  ⟨version, time, version, time, rows⟩

private def linearBase : Linearized := ⟨hostReceipts, [], [observedAt 1 10 [(1, "x")]], observedAt 2 20 [(1, "y")]⟩

example : linearizable.check linearBase = true := by decide

/-- A later commit version carried an earlier system time. -/
theorem regressed_receipt_time_rejected : linearizable.check
    { linearBase with receipts := [⟨1, "x", 1, 20⟩, ⟨1, "y", 2, 10⟩], final := observedAt 2 20 [(1, "y")] } = false := by
  decide

/-- A linearizable read served a cut below the reader's own causal floor. -/
theorem read_below_floor_rejected : linearizable.check
    { linearBase with reads := [⟨2, 20, 1, 10, [(1, "x")]⟩] } = false := by decide

/-- A read at version 2 still answers the overwritten value. -/
theorem stale_cut_rejected : linearizable.check
    { linearBase with reads := [observedAt 2 20 [(1, "x")]] } = false := by decide

/-- The quiescent read after healing lost the last acknowledged write. -/
theorem final_read_lost_write_rejected : linearizable.check
    { linearBase with final := observedAt 2 20 [(1, "x")] } = false := by decide

end RTDB.System.Sim
