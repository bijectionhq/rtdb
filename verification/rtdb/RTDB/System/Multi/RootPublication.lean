import RTDB.System.Multi.NativeHistory

set_option autoImplicit false

namespace RTDB.System.Multi.RootPublication

open _root_.RTDB.Writer.RootLife
open NativePublication (Tagged Proposal write cas)
open RecoveredImage

noncomputable section

/-- One database, a fresh cut and a contiguous table group.
The writer can serve after a boundary cut, so start need not equal through + 1.
The table and puncture lists are in append order. -/
structure Plan where
  id : RootId
  epoch : Nat
  start : Nat
  tables : List Nat
  punctures : List Nat
  unrooted : Option Nat

def Plan.publishAt (p : Plan) := p.start + p.tables.length + 1

def Plan.endAt (p : Plan) :=
  p.publishAt + p.punctures.length + (if p.unrooted.isNone then 1 else 0)

/-- RootLife projection only. Other sections still occupy physical positions. -/
def Plan.observations (p : Plan) : List Observation :=
  .publish p.id p.publishAt ::
    (if p.unrooted.isNone then [.cover p.id p.publishAt p.endAt] else [])

def Plan.closed (p : Plan) := project (RTDB.Writer.RootLife.replay p.id {} p.observations)

theorem covered_iff (p : Plan) (ordered : p.id.through ≤ p.start) :
    p.closed = true ↔ p.unrooted = none := by
  have before : p.id.through < p.publishAt := by unfold Plan.publishAt; omega
  have first : observe p.id {} (.publish p.id p.publishAt) =
      ⟨some p.publishAt, none, none⟩ := by simp [observe, before]
  cases h : p.unrooted with
  | none =>
    have later : p.publishAt < p.endAt := by
      unfold Plan.endAt
      rw [h]
      change p.publishAt < p.publishAt + p.punctures.length + 1
      omega
    have accepted := (coverage_exact p.id p.id p.publishAt p.publishAt p.endAt).2
      ⟨before, rfl, rfl, later⟩
    simp [Plan.closed, RTDB.Writer.RootLife.replay, Plan.observations, h, first, accepted]
  | some mark =>
    simp [Plan.closed, RTDB.Writer.RootLife.replay, Plan.observations, h, project, observe, before]

variable {D : Type}

/-- Retain birth and the sealed predecessor at six in this history.
Only the target slot is used below. No seal has installed a winner there. -/
def Plan.pending (p : Plan) (catalog : D) (prior : Tagged D) : Tagged D :=
  write prior p.epoch (.hot [0, 6, p.id.through] .absent (some (p.id.through, catalog)))

def Plan.registered (p : Plan) (catalog : D) (prior : Tagged D) : Tagged D :=
  let point := (p.id.through, catalog)
  let proposal := if p.closed then Proposal.covered point else .withheld point
  write (p.pending catalog prior) p.epoch (.hot [0, 6, p.id.through] proposal none)

variable {p : Plan} {catalog : D} {prior : Tagged D}

theorem staged (fresh : prior.value.epoch ≤ p.epoch) :
    let slot := ((p.pending catalog prior).value.roots p.id.through)
    slot.protects catalog ∧ slot.winner = (prior.value.roots p.id.through).winner := by
  simp [Plan.pending, write, cas, Nat.not_lt.mpr fresh, NativePublication.Inventory.edit,
    NativePublication.Inventory.hot, NativePublication.Inventory.stage,
    NativePublication.Inventory.propose, NativePublication.Inventory.add,
    NativePublication.Inventory.select, Register.add, Register.protects]

theorem projection (fresh : prior.value.epoch ≤ p.epoch) :
    ((p.registered catalog prior).value.roots p.id.through).winner =
      (if p.closed then (prior.value.roots p.id.through).winner.orElse (fun _ => some catalog)
       else (prior.value.roots p.id.through).winner) := by
  have epoch : (p.pending catalog prior).value.epoch = p.epoch := by
    simp [Plan.pending, write, cas, Nat.not_lt.mpr fresh, NativePublication.Inventory.edit]
  have pendingWinner := (staged (catalog := catalog) fresh).2
  cases h : p.closed <;>
    simp [Plan.registered, h, write, cas, epoch, NativePublication.Inventory.edit,
      NativePublication.Inventory.hot, NativePublication.Inventory.stage,
      NativePublication.Inventory.propose, NativePublication.Inventory.add,
      NativePublication.Inventory.select, Register.add, pendingWinner]

theorem winner (fresh : prior.value.epoch ≤ p.epoch)
    (free : (prior.value.roots p.id.through).winner = none)
    (ready : p.unrooted = none) (ordered : p.id.through ≤ p.start) :
    ((p.registered catalog prior).value.roots p.id.through).winner = some catalog := by
  rw [projection fresh, (covered_iff p ordered).2 ready, free]
  rfl

theorem withheld (fresh : prior.value.epoch ≤ p.epoch)
    (owed : p.unrooted ≠ none) (ordered : p.id.through ≤ p.start) :
    ((p.registered catalog prior).value.roots p.id.through).winner =
      (prior.value.roots p.id.through).winner := by
  rw [projection fresh]
  simp [mt (covered_iff p ordered).1 owed]

/-- The mark remains in place throughout cover_unrooted. These are the
results of the complete issuer walk. A failed run with a durable due item
counts as armed even when the call reports an error. -/
def Plan.afterPass (p : Plan) (mark : Nat) (jobs : List NativePublication.Job) : Plan :=
  { p with unrooted := if NativePublication.covered jobs then none else some mark }

theorem pass_result (mark : Nat) (jobs : List NativePublication.Job)
    (fresh : prior.value.epoch ≤ p.epoch)
    (free : (prior.value.roots p.id.through).winner = none)
    (ordered : p.id.through ≤ p.start) :
    let q := p.afterPass mark jobs
    (q.closed = true ↔ NativePublication.covered jobs = true) ∧
    ((q.registered catalog prior).value.roots p.id.through).winner =
      (if NativePublication.covered jobs then some catalog else none) := by
  intro q
  have settledPass : q.closed = true ↔ NativePublication.covered jobs = true := by
    rw [covered_iff q ordered]
    cases result : NativePublication.covered jobs <;> simp [q, Plan.afterPass, result]
  refine ⟨settledPass, ?_⟩
  change ((q.registered catalog prior).value.roots q.id.through).winner = _
  rw [projection (p := q) fresh]
  have vacant : (prior.value.roots q.id.through).winner = none := free
  rw [vacant]
  by_cases done : NativePublication.covered jobs = true
  · simp [settledPass.2 done, done]
  · simp [mt settledPass.1 done, done]

theorem armed_and_owed (p : Plan) (mark : Nat) :
    (p.afterPass mark [.ran, .armed]).endAt = p.publishAt + p.punctures.length + 1 ∧
    (p.afterPass mark [.ran, .owed]).endAt = p.publishAt + p.punctures.length :=
  ⟨rfl, rfl⟩

theorem incumbent (fresh : prior.value.epoch ≤ p.epoch) {other : D}
    (won : (prior.value.roots p.id.through).winner = some other) :
    ((p.registered catalog prior).value.roots p.id.through).winner = some other := by
  rw [projection fresh, won]
  cases p.closed <;> rfl

/-- One-table projection. The boundary at seven remains open across B at eight.
Its own coverage is the tip sealed by the next cut. -/
def boundary (digest : Nat) : Plan := ⟨⟨6, digest⟩, 2, 8, [1], [], none⟩

def single (digest : Nat) : Plan := ⟨⟨11, digest⟩, 2, 12, [1], [], none⟩

def quiet (digest table : Nat) : Plan :=
  ⟨⟨13, digest⟩, 2, 14, [0, 1, table], [], none⟩

/-- Both edits run in the same inventory. Losing the second response cannot
erase the predecessor slot that the retirement scan will have to reread. -/
def pair (a b : Nat) (old current : D) : Tagged D :=
  (single b).registered current
    ((boundary a).registered old ⟨0, NativePublication.empty D⟩)

theorem both_slots (a b : Nat) (old current : D) :
    ((pair a b old current).value.roots 6).winner = some old ∧
    ((pair a b old current).value.roots 11).winner = some current ∧
    (pair a b old current).tag = 4 := by
  have first : (boundary a).closed = true := (covered_iff (boundary a) (by decide : 6 ≤ 8)).2 rfl
  have second : (single b).closed = true := (covered_iff (single b) (by decide : 11 ≤ 12)).2 rfl
  unfold pair Plan.registered
  rw [first, second]
  exact ⟨rfl, rfl, rfl⟩

theorem positions (a b : Nat) :
    (boundary a).publishAt = 10 ∧ (boundary a).endAt = (single b).id.through ∧
    (single b).start = (boundary a).endAt + 1 ∧
    (single b).publishAt = 14 ∧ (single b).endAt = 15 := by
  exact ⟨rfl, rfl, rfl, rfl, rfl⟩

/-- Same table projection in the maintained writer replay.
The second control of each pair is a beacon in Schedule and a referenced
coverage in RootLife. The transaction stamp stays at B across both pairs. -/
theorem two_cuts :
    let old : Schedule.Stamp := ⟨6, 6, 220⟩
    let next : Schedule.Stamp := ⟨7, 8, 222⟩
    let opening : Schedule.RS := ⟨6, old, 0, 0, none, none, true, true⟩
    let first : Schedule.Root := ⟨6, 0, old, 0⟩
    let second : Schedule.Root := ⟨11, 0, next, 0⟩
    Schedule.replay Schedule.verify opening
      [.boundary, .tx (.at .terminal 222), .file .material, .publish first, .beacon,
       .cut, .file .material, .publish second, .beacon] =
      some ⟨15, next, 0, 0, none, some second, false, false⟩ := by
  rfl

/-- Positive leased path only, in keeper microseconds.
The zero fallback in upload_lease_expires supplies no lease witness here.
Each mark lists the lineage issuers and their observed ledger ends. -/
structure Checks where
  tableIssued : Nat
  tableCheck : Nat
  rootIssued : Nat
  beforePut : Nat
  beforeAppend : Nat
  planned : List (Nat × Nat)
  refreshed : List (Nat × Nat)
  sketchDrops : List Nat

def margin (issued now : Nat) : Bool :=
  decide (900000000 + issued < 2 ^ 63 ∧ 300000000 + now < 900000000 + issued)

def Checks.canStage (c : Checks) : Bool :=
  margin c.tableIssued c.tableCheck && margin c.rootIssued c.beforePut

def Checks.accepts (c : Checks) : Bool :=
  c.canStage && margin c.rootIssued c.beforeAppend &&
    decide (c.planned = c.refreshed ∧ c.sketchDrops = [])

/-- Store effects on a successful, uncontended writer path, stopped at the
first failed fence. An interrupted put and a withheld edit are different
from an edit whose response never returned. -/
def Plan.finish (p : Plan) (catalog : D) (prior : Tagged D) (c : Checks) : Tagged D :=
  if c.accepts then p.registered catalog prior
  else if c.canStage then p.pending catalog prior else prior

theorem guarded_pair (a b : Nat) (old current : D) (u v : Checks)
    (hu : u.accepts = true) (hv : v.accepts = true) :
    let book := (single b).finish current ((boundary a).finish old
      ⟨0, NativePublication.empty D⟩ u) v
    (book.value.roots 6).winner = some old ∧ (book.value.roots 11).winner = some current ∧
      book.tag = 4 := by
  dsimp only
  simp only [Plan.finish, hu, hv, ite_true]
  exact both_slots a b old current

theorem margin_equality (issued : Nat) : margin issued (issued + 600000000) = false := by
  simp only [margin, decide_eq_false_iff_not]
  omega

/-- Same certified put, same absent caller reply. In the first history a
lineage change prevents append. In the second the register edit is durable.
Only a fresh read of the latter slot supplies this winner. -/
theorem orphan_or_lost_reply (c : Checks) (fresh : prior.value.epoch ≤ p.epoch)
    (free : (prior.value.roots p.id.through).winner = none)
    (ready : p.unrooted = none) (ordered : p.id.through ≤ p.start)
    (ok : c.accepts = true) (mark : List (Nat × Nat)) (changed : c.planned ≠ mark) :
    let orphan := (p.finish catalog prior { c with refreshed := mark }).value.roots p.id.through
    let durable := (p.finish catalog prior c).value.roots p.id.through
    orphan.protects catalog ∧ orphan.winner = none ∧ durable.winner = some catalog := by
  have stage : c.canStage = true := by
    simp only [Checks.accepts, Bool.and_eq_true] at ok
    exact ok.1.1
  have refused : ({ c with refreshed := mark } : Checks).accepts = false := by
    simp [Checks.accepts, changed]
  have same : ({ c with refreshed := mark } : Checks).canStage = true := stage
  have h := staged (catalog := catalog) fresh
  have noAppend : ({ c with refreshed := mark } : Checks).accepts ≠ true := by
    rw [refused]
    decide
  simp only [Plan.finish, noAppend, same, ok, ite_true]
  exact ⟨h.1, h.2.trans free, winner fresh free ready ordered⟩

/-- Each append_section_group needs its own settled prefix. The original
captured epoch stays fixed. The writer window advances between groups. -/
structure Reservation (epoch ack : Nat) where
  writer : Schedule.W
  window : RTDB.Writer.Window.State Nat Nat
  appliedEpoch : Nat
  held : Schedule.HeldPrefix writer window epoch epoch appliedEpoch ack (some epoch)

theorem Reservation.next {epoch ack : Nat} (r : Reservation epoch ack) :
    r.window.position = ack + 1 := by
  obtain ⟨_, _, _, atTip, position, _⟩ := r.held
  rw [position]
  exact congrArg (· + 1) atTip.symm

open _root_.Logkeeper.Ideal (Sys Evidence Checkpoint Committed history)
open _root_.Logkeeper.Composition (RootRef)

variable {W B X V A : Type} {H : _root_.Logkeeper.Ideal.ChainHash D B} {d0 : D} {key : W → Nat}
  {states : Nat → Sys Nat W B X}

/-- The table group and the two reserved positions come from the writer.
The decoder at each position reads the actual surviving log. A different
reference, missing table or substituted cut cannot project this edit. -/
def Plan.readback (p : Plan) (frontier : Nat) (catalog : D) (prior : Tagged D)
    (checks : Checks) (rows : Nat → B) (table : B → Option Nat)
    (decode : B → Option NativePublication.Positioned.Section)
    (first publication coverage : Nat) : Option (Register D) :=
  if (List.range' first p.tables.length).mapM (fun n => table (rows n)) = some p.tables ∧
      decode (rows publication) = some (.publish p.id frontier) ∧
      decode (rows coverage) = some (.cover p.id p.publishAt) then
    some ((p.finish catalog prior checks).value.roots p.id.through)
  else none

theorem Plan.readback_exact (p : Plan) (frontier : Nat) (catalog : D) (prior : Tagged D)
    (checks : Checks) (rows : Nat → B) (table : B → Option Nat)
    (decode : B → Option NativePublication.Positioned.Section)
    (files : (List.range' (p.start + 1) p.tables.length).mapM
      (fun n => table (rows n)) = some p.tables)
    (publication : decode (rows p.publishAt) = some (.publish p.id frontier))
    (coverage : decode (rows p.endAt) = some (.cover p.id p.publishAt)) :
    p.readback frontier catalog prior checks rows table decode
      (p.start + 1) p.publishAt p.endAt =
      some ((p.finish catalog prior checks).value.roots p.id.through) := by
  simp [Plan.readback, files, publication, coverage]

/-- Successful quiet flush at a previously unoccupied slot.
The put names the full header and the installed evidence, independently
of the register's catalog projection. The decoder sees committed records.
Store observation and lease samples are environmental inputs. -/
structure Publication (line : Log.Logkeeper.Timeline H d0 key states) (src : Source B V A)
    (store : Store A D) (i : Nat) (p : Plan) (image : Image A) (ref : RootRef Nat D) where
  evidence : Evidence D
  installed : evidence.Installed H d0 (states i) p.id.through ref.chain
  frontier : Nat
  mapped : src.basis.version p.id.through = some frontier
  bounded : ref.lastMasking ≤ p.id.through
  emitted : ref = ⟨src.db, p.id.through, ref.chain,
    store.hash (header store image p.id.through frontier ref.lastMasking), ref.lastMasking⟩
  canonical : store.validHeader (header store image p.id.through frontier ref.lastMasking)
  encoded : store.validPages (writePages image)
  tag : D → Nat
  named : tag (store.digest (writePages image)) = p.id.digest
  checks : Checks
  accepted : checks.accepts = true
  ordered : p.id.through ≤ p.start
  tables : Reservation p.epoch p.start
  publish : Reservation p.epoch (p.publishAt - 1)
  quietChain : p.punctures = []
  ready : p.unrooted = none
  cover : Reservation p.epoch (p.endAt - 1)
  j : Nat
  later : i ≤ j
  segment : Nat
  hot : (states j).head = .hot segment
  committed : Committed (states j) segment p.endAt
  table : B → Option Nat
  files : (List.range' (p.start + 1) p.tables.length).mapM
    (fun n => table (history (states j) n)) = some p.tables
  decode : B → Option NativePublication.Positioned.Section
  publication : decode (history (states j) p.publishAt) = some (.publish p.id frontier)
  coverage : decode (history (states j) p.endAt) = some (.cover p.id p.publishAt)
  prior : Tagged D
  current : prior.value.epoch ≤ p.epoch
  free : (prior.value.roots p.id.through).winner = none
  observed : some (store.register src.db p.id.through) =
    p.readback frontier (store.digest (writePages image)) prior checks (history (states j))
      table decode tables.window.position publish.window.position cover.window.position

variable {line : Log.Logkeeper.Timeline H d0 key states} {src : Source B V A}
  {store : Store A D} {i : Nat} {image : Image A} {ref : RootRef Nat D}

/-- Count the two successful inventory edits at the same slot that
supplies the winner. The tag is local to this recording of the CASes. -/
theorem Publication.generation (x : Publication line src store i p image ref) :
    let book := p.finish (store.digest (writePages image)) x.prior x.checks
    book.tag = x.prior.tag + 2 ∧
    (book.value.roots p.id.through).winner = some (store.digest (writePages image)) := by
  intro book
  let d := store.digest (writePages image)
  have stagedTag : (p.pending d x.prior).tag = x.prior.tag + 1 := by
    simp [Plan.pending, write, cas, Nat.not_lt.mpr x.current]
  have epoch : (p.pending d x.prior).value.epoch = p.epoch := by
    simp [Plan.pending, write, cas, Nat.not_lt.mpr x.current, NativePublication.Inventory.edit]
  have finished : book = p.registered d x.prior := by
    simp only [book, d, Plan.finish, x.accepted, ite_true]
  rw [finished]
  refine ⟨?_, winner x.current x.free x.ready x.ordered⟩
  simp [Plan.registered, write, cas, epoch, stagedTag]

/-- Neither a free-standing checkpoint nor a winner/protection premise.
The ghost record function is obtained from the installed segment alone. -/
def published (x : Publication line src store i p image ref) :
    Published line src store i p.id.through image ref := by
  let records := Classical.choose x.installed.witness
  have verified : (Checkpoint.mk p.id.through ref.chain records x.evidence).Verified H d0
      (states i) := Classical.choose_spec x.installed.witness
  have won : (store.register src.db p.id.through).winner =
      some (store.digest (writePages image)) := by
    have receipt := x.observed
    have pubPos : p.publishAt - 1 + 1 = p.publishAt := by unfold Plan.publishAt; omega
    have coverPos : p.endAt - 1 + 1 = p.endAt := by
      unfold Plan.endAt Plan.publishAt
      omega
    rw [x.tables.next, x.publish.next, x.cover.next, pubPos, coverPos,
      p.readback_exact x.frontier _ x.prior x.checks _ x.table x.decode
        x.files x.publication x.coverage] at receipt
    rw [Option.some.inj receipt, Plan.finish]
    simp only [x.accepted, ite_true]
    exact winner x.current x.free x.ready x.ordered
  exact {
    cp := ⟨p.id.through, ref.chain, records, x.evidence⟩
    verified := verified
    through := rfl
    frontier := x.frontier
    mapped := x.mapped
    mask := ref.lastMasking
    raised := Nat.le_refl _
    bounded := x.bounded
    park := fun h => False.elim ((Nat.lt_irrefl _) h)
    emitted := x.emitted
    canonical := x.canonical
    encoded := x.encoded
    registered := Or.inl won
    won := won }

/-- A later read needs independent custody and binding for the complete
reference. Only then can its catalog be identified with the winning slot. -/
theorem selected (x : Publication line src store i p image ref) (binding : Binding store)
    (read : Opened store ref) :
    (store.register src.db p.id.through).winner = some read.fetched.bytes.catalog ∧
    x.tag read.fetched.bytes.catalog = p.id.digest ∧
    read.pages = writePages image := by
  have pub := published x
  have selectedWinner := pub.winner binding read
  have same := Option.some.inj (selectedWinner.symm.trans pub.won)
  exact ⟨selectedWinner, (congrArg x.tag same).trans x.named,
    (pub.toProtected.selected binding read).2.1⟩

end

end RTDB.System.Multi.RootPublication
