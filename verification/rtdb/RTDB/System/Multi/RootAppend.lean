import RTDB.System.Multi.RootPublication
import RTDB.System.Multi.CheckpointMaterial

set_option autoImplicit false

namespace RTDB.System.Multi.RootAppend

open RootPublication CheckpointMaterial
open NativePublication (Tagged Job covered)
open NativePublication.Positioned (Section)

noncomputable section

/-- Singleton table projection at epoch two.
The physical cut and the last pre-table reservation are distinct coordinates. -/
structure Request where
  db : Nat
  through : Nat
  start : Nat
  mark : Nat
  file : Repr.Catalog.File
  hash : Repr.Catalog.Pages.Bytes → Nat
  enc : Encoding

variable (q : Request)

def Request.pages := tree q.db q.through 1 q.file
def Request.header := frozen q.hash q.enc q.pages q.mark
def Request.id := identity q.hash q.enc q.pages
def Request.plan : Plan := ⟨q.id, 2, q.start, [1], [], none⟩
def Request.publish : Section := .publish q.id q.header.frontier
def Request.cover : Section := .cover q.id q.plan.publishAt

/-- The selected direct flush has no newly stale sketches.
Equal marks suffice here. The native direct call passes no planned mark,
whereas the prepared-cut path also compares the mark. -/
structure Fences (c : Checks) : Prop where
  table : margin c.tableIssued c.tableCheck = true
  bounded : c.rootIssued + 900000000 < 2 ^ 63
  put : c.beforePut + 300000000 < c.rootIssued + 900000000
  append : c.beforeAppend + 300000000 < c.rootIssued + 900000000
  current : c.planned = c.refreshed
  clean : c.sketchDrops = []

theorem Fences.stage {c : Checks} (f : Fences c) : c.canStage = true := by
  simp only [Checks.canStage, Bool.and_eq_true]
  exact ⟨f.table, decide_eq_true (by have := f.bounded; have := f.put; omega)⟩

theorem Fences.accepts {c : Checks} (f : Fences c) : c.accepts = true := by
  simp only [Checks.accepts, Bool.and_eq_true]
  exact ⟨⟨f.stage, decide_eq_true (by have := f.bounded; have := f.append; omega)⟩, decide_eq_true ⟨f.current, f.clean⟩⟩

variable {D : Type} (tag : Nat → D) (prior : Tagged D) (c : Checks)

def Request.register := q.plan.finish (tag q.id.digest) prior c

theorem registered (f : Fences c) (fresh : prior.value.epoch ≤ 2)
    (free : (prior.value.roots q.through).winner = none) (ordered : q.through ≤ q.start) :
    ((q.register tag prior c).value.roots q.through).winner = some (tag q.id.digest) := by
  rw [Request.register, Plan.finish, ite_eq_left f.accepts]
  exact winner (p := q.plan) (prior := prior) (catalog := tag q.id.digest) fresh free rfl ordered

/-- The walk records every issuer, including an unarmed failure.
Punctures consume positions but never change the publication reference. -/
def Request.walk (punctures : List Nat) (debt : Nat) (jobs : List Job) : Plan :=
  ({ q.plan with punctures := punctures } : Plan).afterPass debt jobs

/-- Projection of the root sections only, after the table group.
A failed post-put check leaves no section, a retained mark leaves just one. -/
def Request.sections (punctures : List Nat) (debt : Nat) (jobs : List Job) :
    List (Nat × Section) :=
  let p := q.walk punctures debt jobs
  if c.accepts then
    (p.publishAt, q.publish) :: (if p.unrooted.isNone then [(p.endAt, q.cover)] else [])
  else []

def Request.edit (punctures : List Nat) (debt : Nat) (jobs : List Job) :=
  (q.walk punctures debt jobs).finish (tag q.id.digest) prior c

theorem disposition (f : Fences c) (fresh : prior.value.epoch ≤ 2)
    (free : (prior.value.roots q.through).winner = none) (ordered : q.through ≤ q.start)
    (punctures : List Nat) (debt : Nat) (jobs : List Job) :
    q.sections c punctures debt jobs =
      (q.plan.publishAt, q.publish) :: (if covered jobs then
        [(q.plan.publishAt + punctures.length + 1, q.cover)] else []) ∧
    ((q.edit tag prior c punctures debt jobs).value.roots q.through).winner =
      (if covered jobs then some (tag q.id.digest) else none) := by
  constructor
  · cases h : covered jobs <;>
      simp [Request.sections, f.accepts, Request.walk, Plan.afterPass, h, Plan.endAt,
        Plan.publishAt, Request.plan]
  · rw [Request.edit, Plan.finish, ite_eq_left f.accepts]
    exact (pass_result (p := { q.plan with punctures := punctures }) (prior := prior)
      (catalog := tag q.id.digest) debt jobs fresh free ordered).2

/-- Each singleton group reacquires the settled prefix.
No physical slot is assigned to the register edit. -/
theorem quiet (f : Fences c) (debt : Nat) (jobs : List Job) (done : covered jobs = true)
    (pub : Reservation 2 (q.start + 1)) (cov : Reservation 2 (q.start + 2)) :
    q.sections c [] debt jobs =
      [(pub.window.position, q.publish), (cov.window.position, .cover q.id pub.window.position)] ∧
    q.edit tag prior c [] debt jobs = q.register tag prior c := by
  rw [pub.next, cov.next]
  simp only [Request.sections, f.accepts, ite_true, Request.edit, Request.walk, Plan.afterPass,
    done, Request.register]
  exact ⟨rfl, rfl⟩

/-- Even on identical stored pages an outstanding sketch drop at refresh
stops publication. A lost response after the successful edit leaves a
different durable slot. Neither caller needs to observe a reply. -/
theorem sketch_or_lost_reply (f : Fences c) (fresh : prior.value.epoch ≤ 2)
    (free : (prior.value.roots q.through).winner = none) (ordered : q.through ≤ q.start)
    (table debt : Nat) :
    let stale := { c with sketchDrops := [table] }
    let slot := (q.edit tag prior stale [] debt [.armed]).value.roots q.through
    q.sections stale [] debt [.armed] = [] ∧ slot.protects (tag q.id.digest) ∧
      slot.winner = none ∧ ((q.edit tag prior c [] debt [.armed]).value.roots q.through).winner =
        some (tag q.id.digest) := by
  intro stale slot
  have stop : stale.accepts = false := by simp [stale, Checks.accepts]
  have put : stale.canStage = true := f.stage
  have pending := staged (p := q.walk [] debt [.armed]) (prior := prior)
    (catalog := tag q.id.digest) fresh
  have same : slot = ((q.walk [] debt [.armed]).pending (tag q.id.digest) prior).value.roots
      q.through := by simp [slot, Request.edit, Plan.finish, stop, put]
  rw [same]
  exact ⟨by simp [Request.sections, stop], pending.1, pending.2.trans free,
    (disposition q tag prior c f fresh free ordered [] debt [.armed]).2⟩

end

end RTDB.System.Multi.RootAppend
