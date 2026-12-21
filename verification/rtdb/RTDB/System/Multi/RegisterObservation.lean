import Logkeeper.RegisterObservation
import RTDB.System.Multi.PublishedSuccessor

set_option autoImplicit false

namespace RTDB.System.Multi.RegisterObservation

open _root_.Logkeeper.Composition _root_.Logkeeper.Composition.Published
open _root_.Logkeeper.RegisterObservation (Scope observe)
open PublishedSuccessor RootPublication
open NativePublication (Tagged Edit cas write)
open RecoveredImage (Header)

noncomputable section

set_option maxRecDepth 8192
set_option maxHeartbeats 8000000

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

private theorem singleClosed (a : Nat) : (single a).closed = true :=
  (covered_iff (single a) (by decide : 11 ≤ 12)).2 rfl

/-- Distinct matched predecessors. If the second send never reached the
register, the same missing caller response leaves only the pending edit. -/
theorem sends (h : Decoded x) :
    cas x.prior 2 2 (.hot [0, 6, 11] .absent (some (11, x.written.catalog))) =
      (.applied, stagedBook x) ∧
    (stagedBook x).tag = 3 ∧ ((stagedBook x).value.roots 11).winner = none ∧
    cas (stagedBook x) 3 2 (promote x.written.catalog) = (.applied, book x) := by
  unfold book stagedBook
  rw [Plan.finish, ite_eq_left h.late, first x h]
  simp only [Plan.registered, boundaryClosed, singleClosed, ite_true]
  exact ⟨rfl, rfl, rfl, rfl⟩

theorem transition (h : Decoded x) :
    (x.prior.value.roots 6).winner = some (x.tag x.old) ∧ x.prior.tag = 2 ∧
    (book x).tag = 4 ∧ (book x).value.latest = 11 ∧
    ((book x).value.roots 6).winner = some (x.tag x.old) ∧
    ((book x).value.roots 11).winner = some x.written.catalog := by
  unfold book
  rw [Plan.finish, ite_eq_left h.late, first x h]
  simp only [Plan.registered, boundaryClosed, singleClosed, ite_true]
  exact ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩

/-- The guarded decoder returns this entire slot, including pending and
pinned references. A winner equality alone would not give this equation. -/
theorem current (h : Decoded x) : some ((book x).value.roots 11) = x.current := by
  have present := (readback x h).2.2
  unfold Input.current Plan.readback at present ⊢
  split
  · rfl
  · rename_i missing
    rw [ite_eq_right missing] at present
    cases present

theorem selected (h : Decoded x) (resolve : List R → Option (RootRef Nat (List R)))
    (bound : resolve x.written.catalog = some x.candidate.ref) :
    ((book x).value.roots 11).winner.bind resolve = some x.candidate.ref := by
  rw [(transition x h).2.2.2.2.2]
  exact bound

/-- A competitor wins the same cut between our GET and PUT. Even after
refetch and successful recomputation our own catalog is not selected. -/
theorem competitor (h : Decoded x) (other : List R) (different : other ≠ x.written.catalog) :
    let raced := write (stagedBook x) 2 (promote other)
    let retry := write raced 2 (promote x.written.catalog)
    cas raced (stagedBook x).tag 2 (promote x.written.catalog) = (.conflict, raced) ∧
    (retry.value.roots 6).winner = some (x.tag x.old) ∧
    (retry.value.roots 11).winner = some other ∧
    (retry.value.roots 11).winner ≠ some x.written.catalog := by
  unfold stagedBook
  rw [first x h]
  simp only [Plan.registered, boundaryClosed, ite_true]
  exact ⟨rfl, rfl, rfl, fun eq => different (Option.some.inj eq)⟩

/-- A later Hot edit with a different required set. A delayed applied
reply is still genuine but no longer supplies the current selection.
The later covered proposal is conditional on its own authorization. -/
theorem superseded (h : Decoded x) (later : List R) :
    let next := write (book x) 2 (.hot [0, 6, 16] (.covered (16, later)) none)
    cas (stagedBook x) 3 2 (promote x.written.catalog) = (.applied, book x) ∧
    next.tag = 5 ∧ (next.value.roots 6).winner = some (x.tag x.old) ∧
    (next.value.roots 11).winner = none ∧ (next.value.roots 16).winner = some later := by
  refine ⟨(sends x h).2.2.2, ?_⟩
  unfold book
  rw [Plan.finish, ite_eq_left h.late, first x h]
  simp only [Plan.registered, boundaryClosed, singleClosed, ite_true]
  exact ⟨rfl, rfl, rfl, rfl⟩

/-- On this run the two register edits are bracketed by the same Hot
installation. Physical sampling and the absence of an intervening edit
at the read are external. The Ideal version here has no annex changes. -/
def scope : Scope Nat :=
  let s := SuccessorRun.through15 x.row x.first x.data x.suffix
  ⟨x.db, s.pool, 2, s.ver, (book x).value.epoch, (book x).tag, (book x).value.latest⟩

theorem head (h : Decoded x) :
    let a := SuccessorRun.through11 x.row x.first x.data x.suffix
    let b := SuccessorRun.through15 x.row x.first x.data x.suffix
    a.head = .hot 2 ∧ b.head = a.head ∧ b.pool = a.pool ∧ b.ver = a.ver ∧
    scope x = ⟨x.db, a.pool, 2, 2, 2, 4, 11⟩ := by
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

/-- PublishedCheckpoint::published_reference in durable_roots/publication.rs.
The optional sealed-object identity is a separate register projection,
absent from NativePublication.Inventory. It must come from the same read.
The reference is taken from the carried object, never the request. -/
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
    let initial : Scope Nat := ⟨x.db, a.pool, 2, a.ver, x.prior.value.epoch,
      x.prior.tag, x.prior.value.latest⟩
    observe ⟨x.db, a.pool, 2, 2, 2, 2, 6⟩ initial (x.prior.value.roots 6).winner
      (fun _ => carried old none) old.witness.ref = some old.witness.ref ∧
    observe ⟨x.db, a.pool, 2, 2, 2, 4, 11⟩ (scope x) ((book x).value.roots 11).winner
      (fun _ => carried x.object none) x.candidate.ref = some x.candidate.ref := by
  intro a initial
  have prior : initial = ⟨x.db, a.pool, 2, 2, 2, 2, 6⟩ := by
    unfold initial
    rw [first x h]
    simp only [Plan.registered, boundaryClosed, ite_true] <;> rfl
  constructor
  · apply _root_.Logkeeper.RegisterObservation.exact_read.mpr
    rw [prior, (transition x h).1]
    exact ⟨rfl, db, cut, by simp [carried, catalog]⟩
  · apply _root_.Logkeeper.RegisterObservation.exact_read.mpr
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
  rw [_root_.Logkeeper.RegisterObservation.transfer_iff _ _ _ _ keys durable held written.completed,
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
    exact ⟨⟨rfl, rfl, (transition x h).2.2.2.1.symm, resolved.mpr allowed⟩, delivered⟩

/-- Index the put-time sample by the pending edit, before publication.
The through coordinate names the requested cut, not the latest winner.
The native source is fresh_head().committed() on this held segment
(writer/src/pipeline/flush.rs, last_masking and put_root_object_leased).
Fenced and uncommitted reads supply no sample. This is separate from
the erase-ledger comparison in Checks. -/
def putScope : Scope Nat :=
  let s := SuccessorRun.through11 x.row x.first x.data x.suffix
  ⟨x.db, s.pool, 2, s.ver, (stagedBook x).value.epoch, (stagedBook x).tag, 11⟩

/-- Resolver for UploadedSuccessor.transfer_iff. The pending sample and
the later register read have different generation coordinates. -/
def resolveAt (sample : Scope Nat) (pin : Option (List R)) (catalog : List R) :=
  observe (scope x) sample (some catalog) (fun _ => carried x.object pin) x.candidate.ref

theorem sampled (h : Decoded x) (freshHead : Scope Nat → Option Nat)
    (held : freshHead (putScope x) = some x.mark)
    (sample : Scope Nat) (same : sample = scope x)
    (pin : Option (List R)) (allowed : pin = none ∨ pin = some x.candidate.ref.root) :
    (putScope x).generation = 3 ∧ sample.generation = 4 ∧
    (freshHead (putScope x)).map (fun n => min n 11) = some x.object.bytes.mask ∧
    x.object.bytes.mask = x.candidate.ref.lastMasking ∧
    resolveAt x sample pin x.written.catalog = some x.candidate.ref := by
  refine ⟨(sends x h).2.1, ?_, ?_, rfl, ?_⟩
  · rw [same]
    exact (transition x h).2.2.1
  · rw [held] <;> rfl
  · unfold resolveAt
    apply _root_.Logkeeper.RegisterObservation.exact_read.mpr
    rw [same]
    refine ⟨rfl, rfl, (transition x h).2.2.2.1.symm, ?_⟩
    change carried x.object pin x.written.catalog = some x.candidate.ref
    unfold carried
    exact ite_eq_left ⟨rfl, allowed⟩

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
