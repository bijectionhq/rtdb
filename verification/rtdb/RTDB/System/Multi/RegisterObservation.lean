import RTDB.Log.RootObservation
import RTDB.System.Multi.PublishedSuccessor

set_option autoImplicit false

namespace RTDB.System.Multi.RegisterObservation

open _root_.Logkeeper.Composition _root_.Logkeeper.Composition.Published
open RTDB.Log.RootStore (Object RootPolicy RootRef Transfer receiveMany stopped syncWrites synced_transfer synced_value)
open RTDB.Log.RootObservation (Scope observe)
open PublishedSuccessor RootPublication
open NativePublication (Tagged Edit cas write)
open RecoveredImage (Header)

noncomputable section

set_option maxRecDepth 8192
set_option maxHeartbeats 500000

variable {R : Type} (x : Input R)

/-- One database, fixed Hot writer. Tags count edits, independently
of head version and writer epoch. No reply is used as a read. -/
def book := (single x.base.catalog).finish x.written.catalog x.prior x.later

def stagedBook := (single x.base.catalog).pending x.written.catalog x.prior

def promote (catalog : List R) : Edit (List R) :=
  .hot [0, 6, 11] (.covered (11, catalog)) none

private theorem first (h : Decoded x) :
    x.prior = (boundary x.old).registered (x.tag x.old)
      ⟨0, NativePublication.empty (List R)⟩ := by
  unfold Input.prior
  rw [Plan.finish, ite_eq_left h.early]

private theorem boundaryClosed (a : Nat) : (boundary a).closed = true :=
  (covered_iff (boundary a) (by decide : 6 ≤ 8)).2 rfl

private theorem pendingOnly (a b : Nat) (old current : List R)
    (prior pending : Tagged (List R))
    (start : prior = (boundary a).registered old ⟨0, NativePublication.empty (List R)⟩)
    (stage : pending = (single b).pending current prior) :
    (pending.value.roots 11).winner = none ∧ (pending.value.roots 11).protects current := by
  rw [stage, start, Plan.registered, boundaryClosed]
  exact ⟨rfl, .inr (.inl List.mem_cons_self)⟩

/-- A failed final check leaves the staged reference protected without
promoting it. This covers both lease expiry and a changed ledger. -/
theorem stagedSlot (checks : Checks) (result : Tagged (List R))
    (early : x.earlier.accepts = true) (ready : checks.canStage = true)
    (stopped : checks.accepts ≠ true)
    (made : result = (single x.base.catalog).finish x.written.catalog x.prior checks) :
    result = stagedBook x ∧ (result.value.roots 11).winner = none ∧
    (result.value.roots 11).protects x.written.catalog := by
  have start : x.prior = (boundary x.old).registered (x.tag x.old)
      ⟨0, NativePublication.empty (List R)⟩ := by
    rw [Input.prior, Plan.finish, ite_eq_left early]
  have pending : result = (single x.base.catalog).pending x.written.catalog x.prior := by
    rw [made, Plan.finish, ite_eq_right stopped, ite_eq_left ready]
  exact ⟨pending, pendingOnly x.old x.base.catalog (x.tag x.old) x.written.catalog
    x.prior result start pending⟩

private theorem singleClosed (a : Nat) : (single a).closed = true :=
  (covered_iff (single a) (by decide : 11 ≤ 12)).2 rfl

/- The register algebra depends only on the two catalogs and their guards.
Keep each actual stage as a parameter with its defining equation so that
the kernel never needs to evaluate the journal to compare register tags. -/
private theorem sendsFor (a b : Nat) (old current : List R) (u v : Checks)
    (early : u.accepts = true) (late : v.accepts = true)
    (prior pending done : Tagged (List R))
    (start : prior = (boundary a).finish old ⟨0, NativePublication.empty (List R)⟩ u)
    (stage : pending = (single b).pending current prior)
    (finish : done = (single b).finish current prior v) :
    cas prior 2 2 (.hot [0, 6, 11] .absent (some (11, current))) =
      (.applied, pending) ∧
    pending.tag = 3 ∧ (pending.value.roots 11).winner = none ∧
    cas pending 3 2 (promote current) = (.applied, done) := by
  rw [stage, finish, start]
  simp only [Plan.finish, early, late, Plan.registered, boundaryClosed, singleClosed, ite_true]
  exact ⟨rfl, rfl, rfl, rfl⟩

/-- Distinct matched predecessors. If the second send never reached the
register, the same missing caller response leaves only the pending edit. -/
theorem sends (h : Decoded x) :
    cas x.prior 2 2 (.hot [0, 6, 11] .absent (some (11, x.written.catalog))) =
      (.applied, stagedBook x) ∧
    (stagedBook x).tag = 3 ∧ ((stagedBook x).value.roots 11).winner = none ∧
    cas (stagedBook x) 3 2 (promote x.written.catalog) = (.applied, book x) := by
  exact sendsFor x.old x.base.catalog (x.tag x.old) x.written.catalog x.earlier x.later h.early h.late
    x.prior (stagedBook x) (book x) rfl rfl rfl

theorem transitionFor (a b : Nat) (old current : List R) (u v : Checks)
    (early : u.accepts = true) (late : v.accepts = true)
    (prior done : Tagged (List R))
    (start : prior = (boundary a).finish old ⟨0, NativePublication.empty (List R)⟩ u)
    (finish : done = (single b).finish current prior v) :
    (prior.value.roots 6).winner = some old ∧ prior.tag = 2 ∧
    done.tag = 4 ∧ done.value.latest = 11 ∧
    (done.value.roots 6).winner = some old ∧
    (done.value.roots 11).winner = some current := by
  rw [finish, start]
  simp only [Plan.finish, early, late, Plan.registered, boundaryClosed, singleClosed, ite_true]
  exact ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩

theorem transition (h : Decoded x) :
    (x.prior.value.roots 6).winner = some (x.tag x.old) ∧ x.prior.tag = 2 ∧
    (book x).tag = 4 ∧ (book x).value.latest = 11 ∧
    ((book x).value.roots 6).winner = some (x.tag x.old) ∧
    ((book x).value.roots 11).winner = some x.written.catalog := by
  exact transitionFor x.old x.base.catalog (x.tag x.old) x.written.catalog x.earlier x.later h.early h.late
    x.prior (book x) rfl rfl

/-- A table and both reserved control packets select the actual resulting
register, even when the caller uses a different representation of the plan. -/
theorem registeredSlot {B D : Type} (p : Plan) (frontier : Nat)
    (catalog : D) (prior : Tagged D) (checks : Checks)
    (rows : Nat → B) (table : B → Option Nat)
    (decode : B → Option NativePublication.Positioned.Section)
    (n : Nat) (done : Tagged D)
    (commit : done = p.finish catalog prior checks) (atSlot : p.id.through = n)
    (files : (List.range' (p.start + 1) p.tables.length).mapM
      (fun i => table (rows i)) = some p.tables)
    (publication : decode (rows p.publishAt) = some (.publish p.id frontier))
    (coverage : decode (rows p.endAt) = some (.cover p.id p.publishAt)) :
    p.readback frontier catalog prior checks rows table decode
      (p.start + 1) p.publishAt p.endAt = some (done.value.roots n) := by
  rw [commit, ← atSlot]
  exact p.readback_exact frontier catalog prior checks rows table decode files publication coverage

theorem readWinner {D : Type} {slot : Option (RecoveredImage.Register D)}
    {done : Tagged D} {n : Nat} {catalog : D}
    (read : slot = some (done.value.roots n)) (won : (done.value.roots n).winner = some catalog) :
    (slot.bind fun r => r.winner) = some catalog := by
  rw [read]
  exact won

/-- Recover the slot from a successful read independently of how the
catalog bytes and the read positions were computed. -/
private theorem presentSlot {B D : Type} (p : Plan) (frontier : Nat)
    (catalog : D) (prior : Tagged D) (checks : Checks)
    (rows : Nat → B) (table : B → Option Nat)
    (decode : B → Option NativePublication.Positioned.Section)
    (first publication coverage n : Nat)
    (done : Tagged D) (slot : Option (RecoveredImage.Register D))
    (commit : done = p.finish catalog prior checks)
    (read : slot = p.readback frontier catalog prior checks rows table decode first publication coverage)
    (atSlot : p.id.through = n)
    (present : (slot.bind fun r => r.winner) = some catalog) :
    some (done.value.roots n) = slot := by
  rw [commit, ← atSlot, read]
  rw [read] at present
  unfold Plan.readback at present ⊢
  split
  · rfl
  · rename_i missing
    rw [ite_eq_right missing] at present
    cases present

/-- The guarded decoder returns this entire slot, including pending and
pinned references. A winner equality alone would not give this equation. -/
theorem current (h : Decoded x) : some ((book x).value.roots 11) = x.current :=
  presentSlot (single x.base.catalog) 51 x.written.catalog x.prior x.later
    x.rows x.table x.sectionAt
    (x.reserve 12 (by decide) (by decide)).window.position
    (x.reserve 13 (by decide) (by decide)).window.position
    (x.reserve 14 (by decide) (by decide)).window.position
    11 (book x) x.current rfl rfl rfl (readback x h).2.2

theorem selected (h : Decoded x) (resolve : List R → Option (RootRef Nat (List R)))
    (bound : resolve x.written.catalog = some x.candidate.ref) :
    ((book x).value.roots 11).winner.bind resolve = some x.candidate.ref := by
  rw [(transition x h).2.2.2.2.2]
  exact bound

private theorem competitorFor (a b : Nat) (old current other : List R) (u : Checks)
    (early : u.accepts = true) (prior pending : Tagged (List R))
    (start : prior = (boundary a).finish old ⟨0, NativePublication.empty (List R)⟩ u)
    (stage : pending = (single b).pending current prior)
    (different : other ≠ current) :
    let raced := write pending 2 (promote other)
    let retry := write raced 2 (promote current)
    cas raced pending.tag 2 (promote current) = (.conflict, raced) ∧
    (retry.value.roots 6).winner = some old ∧
    (retry.value.roots 11).winner = some other ∧
    (retry.value.roots 11).winner ≠ some current := by
  rw [stage, start]
  simp only [Plan.finish, early, Plan.registered, boundaryClosed, ite_true]
  exact ⟨rfl, rfl, rfl, fun eq => different (Option.some.inj eq)⟩

/-- A competitor wins the same cut between our GET and PUT. Even after
refetch and successful recomputation our own catalog is not selected. -/
theorem competitor (h : Decoded x) (other : List R) (different : other ≠ x.written.catalog) :
    let raced := write (stagedBook x) 2 (promote other)
    let retry := write raced 2 (promote x.written.catalog)
    cas raced (stagedBook x).tag 2 (promote x.written.catalog) = (.conflict, raced) ∧
    (retry.value.roots 6).winner = some (x.tag x.old) ∧
    (retry.value.roots 11).winner = some other ∧
    (retry.value.roots 11).winner ≠ some x.written.catalog := by
  exact competitorFor x.old x.base.catalog (x.tag x.old) x.written.catalog other
    x.earlier h.early x.prior (stagedBook x) rfl rfl different

private theorem supersededFor (a b : Nat) (old current later : List R) (u v : Checks)
    (early : u.accepts = true) (late : v.accepts = true)
    (prior pending done : Tagged (List R))
    (start : prior = (boundary a).finish old ⟨0, NativePublication.empty (List R)⟩ u)
    (stage : pending = (single b).pending current prior)
    (finish : done = (single b).finish current prior v) :
    let next := write done 2 (.hot [0, 6, 16] (.covered (16, later)) none)
    cas pending 3 2 (promote current) = (.applied, done) ∧
    next.tag = 5 ∧ (next.value.roots 6).winner = some old ∧
    (next.value.roots 11).winner = none ∧ (next.value.roots 16).winner = some later := by
  rw [stage, finish, start]
  simp only [Plan.finish, early, late, Plan.registered, boundaryClosed, singleClosed, ite_true]
  exact ⟨rfl, rfl, rfl, rfl, rfl⟩

/-- A later Hot edit with a different required set. A delayed applied
reply is still genuine but no longer supplies the current selection.
The later covered proposal is conditional on its own authorization. -/
theorem superseded (h : Decoded x) (later : List R) :
    let next := write (book x) 2 (.hot [0, 6, 16] (.covered (16, later)) none)
    cas (stagedBook x) 3 2 (promote x.written.catalog) = (.applied, book x) ∧
    next.tag = 5 ∧ (next.value.roots 6).winner = some (x.tag x.old) ∧
    (next.value.roots 11).winner = none ∧ (next.value.roots 16).winner = some later := by
  exact supersededFor x.old x.base.catalog (x.tag x.old) x.written.catalog later
    x.earlier x.later h.early h.late x.prior (stagedBook x) (book x) rfl rfl rfl

/-- On this run the two register edits are bracketed by the same Hot
installation. Physical sampling and the absence of an intervening edit
at the read are external. The Ideal version here has no annex changes. -/
def scope : Scope Nat :=
  let s := SuccessorRun.through15 x.row x.first x.data x.suffix
  ⟨x.db, s.group, 2, s.ver, (book x).value.epoch, (book x).tag, (book x).value.latest⟩

theorem head (h : Decoded x) :
    let a := SuccessorRun.through11 x.row x.first x.data x.suffix
    let b := SuccessorRun.through15 x.row x.first x.data x.suffix
    a.head = .hot 2 ∧ b.head = a.head ∧ b.group = a.group ∧ b.ver = a.ver ∧
    scope x = ⟨x.db, a.group, 2, 2, 2, 4, 11⟩ := by
  refine ⟨rfl, rfl, rfl, rfl, ?_⟩
  unfold scope book
  rw [Plan.finish, ite_eq_left h.late, first x h]
  simp only [Plan.registered, boundaryClosed, singleClosed, ite_true] <;> rfl

/-- Project the actual register for this database into the maintained
store. Neither the old register nor another database supplies the slot.
The projection changes no object, decoder, validity or hash function. -/
def recorded {A : Type} (store : RecoveredImage.Store A (List R)) :=
  { store with register := fun db => if db = x.db then (book x).value.roots else store.register db }

theorem recorded_current {A : Type} (h : Decoded x) (store : RecoveredImage.Store A (List R)) :
    some ((recorded x store).register x.db 11) = x.current := by
  simpa [recorded] using current x h

/-- Eliminate the observed-slot input of PublishedSuccessor.installation
for the projected store. Real storage correspondence remains external. -/
def install {V A : Type} (h : Decoded x)
    (src : RecoveredImage.Source R V A) (store : RecoveredImage.Store A (List R))
    (xs : List (RecoveredImage.Chunk V A))
    (db : src.db = x.db) (basis : src.basis = HistoryA.basis)
    (pages : store.digest (RecoveredImage.writePages
      (CheckpointMaterial.image x.oldDigest x.file xs)) = x.written.catalog)
    (hash : store.hash x.written = x.digest x.written)
    (canonical : store.validHeader x.written)
    (encoded : store.validPages (RecoveredImage.writePages
      (CheckpointMaterial.image x.oldDigest x.file xs))) :
    RecoveredImage.Published (SuccessorRun.line x.row x.first x.data x.suffix)
      src (recorded x store) 5 11 (CheckpointMaterial.image x.oldDigest x.file xs)
      x.candidate.ref :=
  installation x h src (recorded x store) xs db basis pages hash canonical encoded
    (recorded_current x h store)

variable [DecidableEq R]

/-- PublishedCheckpoint::published_cut in
`fold-persisted/src/durable_roots/publication/published.rs`.
The optional sealed-object identity is a separate register projection,
absent from NativePublication.Inventory. It must come from the same read.
The cut is taken from the carried object, never the request. -/
def carried (obj : Object Nat (List R) (Header (List R))) (pin : Option (List R))
    (catalog : List R) : Option (RootRef Nat (List R)) :=
  if obj.bytes.catalog = catalog ∧ (pin = none ∨ pin = some obj.witness.ref.root)
  then some obj.witness.ref else none

/-- Both reads on the selected schedule, with an independently carried
boundary object. No pin in either Hot slot on this branch. Retention
of the predecessor slot does not give it the later generation. -/
theorem two_reads (h : Decoded x)
    (old : Object Nat (List R) (Header (List R)))
    (db : old.witness.ref.db = x.db) (cut : old.witness.ref.through = 6)
    (catalog : old.bytes.catalog = x.tag x.old) :
    let a := SuccessorRun.through11 x.row x.first x.data x.suffix
    let initial : Scope Nat := ⟨x.db, a.group, 2, a.ver, x.prior.value.epoch,
      x.prior.tag, x.prior.value.latest⟩
    observe ⟨x.db, a.group, 2, 2, 2, 2, 6⟩ initial (x.prior.value.roots 6).winner
      (fun _ => carried old none) old.witness.ref = some old.witness.ref ∧
    observe ⟨x.db, a.group, 2, 2, 2, 4, 11⟩ (scope x) ((book x).value.roots 11).winner
      (fun _ => carried x.object none) x.candidate.ref = some x.candidate.ref := by
  intro a initial
  have prior : initial = ⟨x.db, a.group, 2, 2, 2, 2, 6⟩ := by
    unfold initial
    rw [first x h]
    simp only [Plan.registered, boundaryClosed, ite_true] <;> rfl
  constructor
  · apply RTDB.Log.RootObservation.exact_read.mpr
    rw [prior, (transition x h).1]
    exact ⟨rfl, db, cut, by simp [carried, catalog]⟩
  · apply RTDB.Log.RootObservation.exact_read.mpr
    rw [(head x h).2.2.2.2]
    exact ⟨rfl, rfl, rfl, selected x h (carried x.object none) (by
      simp [carried, Input.object])⟩

/-- For the actual uploaded object eliminate the free resolver. A receiver
still needs the durable bytes and the exact requested name. The pin and
sample are supplied by the caller's coherent reread, independently of
whether the previous response was delivered. -/
theorem refetch (h : Decoded x) (sample : Scope Nat) (pin : Option (List R))
    (policy : RootPolicy Nat (List R)) (noRoot : List R)
    (admits : policy.admits x.db x.candidate.evidence 11 x.seal.chain)
    (named : x.digest x.written ≠ noRoot)
    (store : RootRef Nat (List R) → Option (Object Nat (List R) (Header (List R))))
    (before after pending : List (RootRef Nat (List R) × Object Nat (List R) (Header (List R))))
    (kept : ∀ e ∈ after, e.1 ≠ x.candidate.ref) (keys : List (RootRef Nat (List R))) :
    let writes := before ++ [(x.candidate.ref, x.object)] ++ after
    let durable := syncWrites store (writes ++ pending) writes.length
    let pointer := observe (scope x) sample ((book x).value.roots 11).winner
      (fun _ => carried x.object pin) x.candidate.ref
    Transfer (pointer, receiveMany durable keys) policy x.digest noRoot x.candidate x.object ↔
      sample = scope x ∧ (pin = none ∨ pin = some x.candidate.ref.root) ∧
        x.candidate.ref ∈ keys := by
  intro writes durable pointer
  have checked : x.candidate.Checked policy :=
    ⟨h.mask, Nat.min_le_right x.mark 11, admits⟩
  have written := synced_transfer (obj := x.object) (candidate := x.candidate)
    (hash := x.digest) store before after pending kept checked named checked
    (show policy.ValidLoss none from trivial) rfl rfl
  have held : durable x.candidate.ref = some x.object :=
    synced_value store x.candidate.ref x.object before after pending kept
  unfold pointer
  rw [RTDB.Log.RootObservation.transfer_iff _ _ _ _ keys durable held written.completed,
    (transition x h).2.2.2.2.2]
  have resolved : carried x.object pin x.written.catalog = some x.candidate.ref ↔
      pin = none ∨ pin = some x.candidate.ref.root := by
    change (if x.written.catalog = x.written.catalog ∧
      (pin = none ∨ pin = some x.candidate.ref.root) then some x.candidate.ref else none) = _ ↔ _
    constructor
    · split
      · rename_i ok
        exact fun _ => ok.2
      · intro impossible
        cases impossible
    · intro ok
      exact ite_eq_left ⟨rfl, ok⟩
  constructor
  · rintro ⟨⟨same, _, _, found⟩, delivered⟩
    exact ⟨same, resolved.mp found, delivered⟩
  · rintro ⟨rfl, allowed, delivered⟩
    rw [(head x h).2.2.2.2]
    exact ⟨⟨rfl, rfl, rfl, resolved.mpr allowed⟩, delivered⟩

/-- Index the put-time sample by the pending edit, before publication.
The through coordinate names the requested cut, not the latest winner.
The native source is fresh_head().committed() on this held segment
(writer/src/pipeline/flush.rs, last_masking and put_root_object_leased).
Fenced and uncommitted reads supply no sample. This is separate from
the erase-ledger comparison in Checks. -/
def putScope : Scope Nat :=
  let s := SuccessorRun.through11 x.row x.first x.data x.suffix
  ⟨x.db, s.group, 2, s.ver, (stagedBook x).value.epoch, (stagedBook x).tag, 11⟩

/-- Resolver for UploadedSuccessor.transfer_iff. The pending sample and
the later register read have different generation coordinates. -/
def resolveAt (sample : Scope Nat) (pin : Option (List R)) (catalog : List R) :=
  observe (scope x) sample (some catalog) (fun _ => carried x.object pin) x.candidate.ref

private theorem stagedGeneration {D : Type} (sample : Scope Nat) (db pool version : Nat)
    (stage : Tagged D)
    (recorded : sample = ⟨db, pool, 2, version, stage.value.epoch, stage.tag, 11⟩)
    (tag : stage.tag = 3) : sample.generation = 3 := by
  rw [recorded, tag]

theorem sampled (h : Decoded x) (freshHead : Scope Nat → Option Nat)
    (held : freshHead (putScope x) = some x.mark)
    (sample : Scope Nat) (same : sample = scope x)
    (pin : Option (List R)) (allowed : pin = none ∨ pin = some x.candidate.ref.root) :
    (putScope x).generation = 3 ∧ sample.generation = 4 ∧
    (freshHead (putScope x)).map (fun n => min n 11) = some x.object.bytes.mask ∧
    x.object.bytes.mask = x.candidate.ref.lastMasking ∧
    resolveAt x sample pin x.written.catalog = some x.candidate.ref := by
  refine ⟨?_, ?_, ?_, rfl, ?_⟩
  · let state := SuccessorRun.through11 x.row x.first x.data x.suffix
    exact stagedGeneration (putScope x) x.db state.group state.ver (stagedBook x) rfl (sends x h).2.1
  · rw [same, (head x h).2.2.2.2]
  · rw [held] <;> rfl
  · unfold resolveAt
    apply RTDB.Log.RootObservation.exact_read.mpr
    rw [same, (head x h).2.2.2.2]
    refine ⟨rfl, rfl, rfl, ?_⟩
    change carried x.object pin x.written.catalog = some x.candidate.ref
    unfold carried
    exact ite_eq_left ⟨rfl, allowed⟩

omit [DecidableEq R] in
/-- Neither the catalog projection nor the committed chain determines
the marker. Even a digest collision would leave different references.
Native standalone Entry framing and equality of all RootPublish fields
(including reader_lease_floor) at tx/src/replay.rs are external. -/
theorem mask_pair :
    let a := { x with mark := 7, maskingBase := 0 }
    let b := { x with mark := 8, maskingBase := 0 }
    a.written.catalog = b.written.catalog ∧ a.written.frontier = b.written.frontier ∧
    a.candidate.ref.chain = b.candidate.ref.chain ∧
    a.candidate.ref.lastMasking = 7 ∧ b.candidate.ref.lastMasking = 8 ∧
    a.candidate.ref ≠ b.candidate.ref := by
  refine ⟨rfl, rfl, rfl, rfl, rfl, ?_⟩
  intro same
  exact (by decide : (7 : Nat) ≠ 8)
    (congrArg (fun ref : RootRef Nat (List R) => ref.lastMasking) same)

end

end RTDB.System.Multi.RegisterObservation
