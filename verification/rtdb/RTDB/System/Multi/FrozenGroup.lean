import RTDB.System.Multi.TableCommit

set_option autoImplicit false

namespace RTDB.System.Multi.FrozenGroup

open TableCommit CheckpointMaterial
open RTDB.Repr.Catalog (File TableCat)

noncomputable section
set_option maxRecDepth 8192
set_option maxHeartbeats 2000000

/- Original upload branch of `flush_cut` in writer/src/flush_cut/mod.rs.
   Link area `table_commit` proves `commit` equal to the step that `commit_tables` takes (pipeline/flush/commit_step.rs).
   Rank represents TableRef order, independently of the resolved oid.
   The caller supplies the finite map enumeration, allocation and frozen section identities.
   A row token distinguishes effects at the same transaction, including receipt rows. -/
structure Section where
  identity : Nat
  generation : Nat
  object : Nat
  digest : Nat
  deriving DecidableEq

structure Target where
  oid : Nat
  flushed : Nat
  name : Nat
  digest : Nat
  descriptor : Nat
  sections : List Section
  deriving DecidableEq

inductive Row where
  | batch (stream position : Nat) (time : Core.Time) (labels : List Nat)
  | data (position ordinal token : Nat)
  deriving DecidableEq

def Row.position : Row → Nat
  | .batch _ p _ _ | .data p _ _ => p

structure DataTable where
  rank : Nat
  target : Target
  rows : List (Nat × Nat × Nat)

structure Frozen where
  stream : Nat
  hi : Nat
  batches : List (Nat × Core.Time × List Nat)
  clock : Target
  tables : List DataTable

/-- Preserve the actual effects alongside the coarser catalog descriptor. -/
structure Run where
  target : Target
  rows : List Row
  first : Nat
  last : Nat
  deriving DecidableEq

def Run.file (r : Run) : File :=
  ⟨r.target.name, r.target.digest, r.target.descriptor, r.first, r.last, true⟩

def Run.entry (hi : Nat) (r : Run) : Entry :=
  (r.target.oid, ⟨hi, [], some ⟨r.target.flushed, hi⟩, [r.file], none, none⟩)

theorem retained (hi pos : Nat) (r : Run) (c : TableCat)
    (accepted : Repr.Catalog.decide c pos (r.entry hi).2 = .applied) :
    (Repr.Catalog.publish c pos (r.entry hi).2).1.live = c.live ++ [r.file] := by
  unfold Repr.Catalog.publish
  rw [accepted]
  simp [Repr.Catalog.applyPublication, Run.entry]

/-- Min and max are measured on rows, independently of trie traversal order.
The frozen view owes the interval invariant. Never silently trim a malformed view. -/
def measure (hi : Nat) (input : Target × List Row) : Option Run := do
  let ps := input.2.map Row.position
  let lo ← ps.min?
  let top ← ps.max?
  guard (input.1.flushed < lo ∧ top ≤ hi)
  return ⟨input.1, input.2, lo, top⟩

def inputs (f : Frozen) : List (Target × List Row) :=
  let clock := f.batches.map fun b => Row.batch f.stream b.1 b.2.1 b.2.2
  let data := f.tables.mergeSort (fun a b => decide (a.rank ≤ b.rank))
  (f.clock, clock) :: data.map fun t =>
    (t.target, t.rows.map fun p => Row.data p.1 p.2.1 p.2.2)

/-- The clock oid is reserved even if the clock itself is skipped.
An empty table is absent before the ahead-of-cut test. -/
def plan (through : Nat) (f : Frozen) : Option (List Run) := do
  guard (f.hi = through)
  guard (f.tables.all fun t => t.rows.isEmpty || t.target.oid != f.clock.oid)
  let active := (inputs f).filter fun p => !p.2.isEmpty && p.1.flushed != through
  active.mapM (measure through)

def entries (through : Nat) (f : Frozen) :=
  (plan through f).map (List.map (Run.entry through))

/-- The order of completed file writes can vary.
Keyring recording is a separate ordered phase after collection. -/
structure Ready where
  scope : Scope
  through : Nat
  run : Run
  deriving DecidableEq

def ready (s : Scope) (through : Nat) (rs : List Run) : List Ready :=
  rs.map fun r => ⟨s, through, r⟩

/-- Remove exactly one matching completion, preserving all other slots. -/
def takeOne (x : Ready) : List Ready → Option (List Ready)
  | [] => none
  | y :: ys => if x = y then some ys else (takeOne x ys).map (y :: ·)

theorem takeOne_perm (x : Ready) (ys : List Ready) (mem : x ∈ ys) :
    ∃ zs, takeOne x ys = some zs ∧ ys.Perm (x :: zs) := by
  induction ys with
  | nil => simp at mem
  | cons y ys ih =>
    by_cases h : x = y
    · subst y
      exact ⟨ys, by simp [takeOne], List.Perm.refl _⟩
    · obtain ⟨zs, got, perm⟩ := ih ((List.mem_cons.mp mem).resolve_left h)
      exact ⟨y :: zs, by simp [takeOne, h, got],
        (perm.cons y).trans (List.Perm.swap x y zs)⟩

def collect : List Ready → List Ready → Option (List Run)
  | [], done => if done.isEmpty then some [] else none
  | x :: xs, done => do
    let rest ← takeOne x done
    let runs ← collect xs rest
    return x.run :: runs

theorem ordered (slots done : List Ready) (complete : done.Perm slots) :
    collect slots done = some (slots.map Ready.run) := by
  induction slots generalizing done with
  | nil =>
    have empty : done = [] := List.eq_nil_of_length_eq_zero complete.length_eq
    subst done
    rfl
  | cons x xs ih =>
    obtain ⟨zs, got, perm⟩ := takeOne_perm x done (complete.mem_iff.mpr (by simp))
    have rest : zs.Perm xs := (perm.symm.trans complete).cons_inv
    simp [collect, got, ih zs rest]

def receipts (s : Scope) (through : Nat) (rs : List Run) :=
  rs.flatMap fun r => effects s through r.file

/-- One append request, with no request for an already settled group.
The cut identity mismatch discards the work. A moved ledger or catalog requires retry. -/
inductive Disposition where
  | stale | retry | incomplete | settled
  | append (runs : List Run)
  deriving DecidableEq

def commit (s : Scope) (pending : Option Basis) (checked through : Nat)
    (rs : List Run) (done : List Ready) (recorded : List Receipt) : Disposition :=
  match pending with
  | none => .stale
  | some p =>
    if p.cutAt ≠ s.basis.cutAt ∨ p.tip ≠ s.basis.tip ∨ p.meta ≠ s.basis.meta then .stale
    else if p.catalog ≠ s.basis.catalog ∨ p.erase ≠ s.basis.erase then .retry
    else match collect (ready s through rs) done with
      | none => .incomplete
      | some runs =>
        if recorded ≠ receipts s through runs then .incomplete
        else if runs.isEmpty then .settled
        else if RootPublication.margin s.issued checked then .append runs else .retry

theorem atomic (s : Scope) (checked through : Nat) (rs : List Run) (done : List Ready)
    (complete : done.Perm (ready s through rs)) (recorded : List Receipt) :
    commit s (some s.basis) checked through rs done recorded =
      if recorded ≠ receipts s through rs then .incomplete
      else if rs.isEmpty then .settled
      else if RootPublication.margin s.issued checked then .append rs else .retry := by
  have drain := ordered _ _ complete
  have projection : (ready s through rs).map Ready.run = rs := by
    simp [ready, List.map_map, Function.comp_def]
  rw [projection] at drain
  simp [commit, drain]

theorem stale (s : Scope) (checked through : Nat) (rs : List Run) (done : List Ready)
    (recorded : List Receipt) :
    commit s (some { s.basis with tip := s.basis.tip + 1 }) checked through rs done recorded =
      .stale ∧
    commit s (some { s.basis with catalog := s.basis.catalog + 1 }) checked through rs done recorded =
      .retry := by
  simp [commit]

/-- The retained clock projection forgets labels and has no other eligible table. -/
def tail (old digest : Nat) : Frozen :=
  ⟨0, 48, (Repr.Flush.tailAfter FrozenPredecessor.six.head FrozenPredecessor.afterB.live).map
    (fun p => (p.1, p.2, [])), ⟨1, (before old).flushed, 2, digest, 2, []⟩, []⟩

theorem tail_group (old digest : Nat) :
    entries 48 (tail old digest) = some [(1, tailRecord digest)] := by
  simp only [entries, plan, inputs, tail, List.mergeSort_nil]
  rfl

theorem tail_live (old digest : Nat) :
    ((entries 48 (tail old digest)).bind List.head?).map (fun e =>
      (Repr.Catalog.publish (before old) 53 e.2).1.live) =
      some [predecessor old, tailFile digest] := by
  rw [tail_group]
  rfl

theorem tail_commit (old digest : Nat) (w : Work 11 (tailFile digest))
    (r : RootPublication.Reservation 2 12) :
    w.commit r (before old) ((entries 48 (tail old digest)).bind List.head?) =
      some (1, tailRecord digest) := by
  rw [Work.prepared, tail_group]
  change (if effects w.scope 11 (tailFile digest) = effects w.scope 11 (tailFile digest)
    then some (1, tailRecord digest) else none) = _
  exact ite_eq_left rfl

/- A different frozen history, with two batches and two eligible data tables.
The first data table has two effects at 47 and no row at 48.
The other two candidates exercise both skip rules. -/
def clockTarget : Target := ⟨1, 46, 2, 102, 2, []⟩
def indexed : Target := ⟨9, 45, 3, 103, 3, [⟨70, 2, 30, 301⟩, ⟨70, 3, 31, 302⟩]⟩
def other : Target := ⟨4, 46, 4, 104, 4, []⟩

def sample : Frozen :=
  ⟨7, 48, [(47, 219, [8]), (48, 222, [])], clockTarget,
    [⟨5, other, [(48, 0, 60)]⟩,
     ⟨3, ⟨6, 48, 5, 105, 5, []⟩, [(48, 1, 61)]⟩,
     ⟨1, ⟨8, 49, 6, 106, 6, []⟩, []⟩,
     ⟨2, indexed, [(47, 0, 50), (47, 1, 51)]⟩]⟩

def clockRun : Run := ⟨clockTarget, [.batch 7 47 219 [8], .batch 7 48 222 []], 47, 48⟩
def tied : Run := ⟨indexed, [.data 47 0 50, .data 47 1 51], 47, 47⟩
def lastRun : Run := ⟨other, [.data 48 0 60], 48, 48⟩
def runs := [clockRun, tied, lastRun]

private theorem sortFour {α : Type} (a b c d : α) (le : α → α → Bool)
    (ab : le a b = false) (cd : le c d = true)
    (bc : le b c = false) (bd : le b d = false) :
    [a, b, c, d].mergeSort le = [c, d, b, a] := by
  change ([a, b] ++ [c, d]).mergeSort le = _
  rw [List.mergeSort_append [a, b] [c, d] (Nat.le_refl 2) (Nat.le_succ 2)]
  simp [List.mergeSort_pair, ab, cd, bc, bd]

theorem multi_group :
    plan 48 sample = some runs ∧
    entries 48 sample = some
      [(1, ⟨48, [], some ⟨46, 48⟩, [⟨2, 102, 2, 47, 48, true⟩], none, none⟩),
       (9, ⟨48, [], some ⟨45, 48⟩, [⟨3, 103, 3, 47, 47, true⟩], none, none⟩),
       (4, ⟨48, [], some ⟨46, 48⟩, [⟨4, 104, 4, 48, 48, true⟩], none, none⟩)] :=
  by
    have result : plan 48 sample = some runs := by
      simp (disch := decide) only [plan, inputs, sample, sortFour]
      rfl
    exact ⟨result, by rw [entries, result]; rfl⟩

theorem skip_controls :
    plan 47 sample = none ∧
    plan 48 { sample with tables := [⟨1, clockTarget, [(48, 0, 1)]⟩] } = none ∧
    plan 48 { sample with clock := { clockTarget with flushed := 49 } } = none ∧
    plan 48 { sample with clock := { clockTarget with flushed := 48 } } =
      some [tied, lastRun] ∧
    plan 48 { sample with batches := [], tables := [] } = some [] :=
  by
    simp (disch := decide) only [plan, inputs, sample, sortFour,
        List.mergeSort_nil, List.mergeSort_singleton]
    exact ⟨rfl, rfl, rfl, rfl, rfl⟩

/-- Through is the physical tip in custody receipts, distinct from the version in the file.
The worker hands the actor a whole vector before any reservation is consumed. -/
def submit (s : Scope) (pending : Option Basis) (checked hi : Nat) (f : Frozen)
    (done : List Ready) (recorded : List Receipt) : Disposition :=
  match plan hi f with
  | none => .incomplete
  | some rs => commit s pending checked (s.basis.cutAt - 1) rs done recorded

theorem interleaving (s : Scope) (checked : Nat)
    (timely : RootPublication.margin s.issued checked = true) :
    let tip := s.basis.cutAt - 1
    let done := ready s tip [tied, clockRun, lastRun]
    submit s (some s.basis) checked 48 sample done (receipts s tip runs) = .append runs ∧
    submit s (some s.basis) checked 48 sample done [] = .incomplete := by
  intro tip done
  have perm : done.Perm (ready s tip runs) :=
    List.Perm.swap (α := Ready) ⟨s, tip, clockRun⟩ ⟨s, tip, tied⟩ [⟨s, tip, lastRun⟩]
  have result := atomic s checked tip runs done perm
  unfold submit
  rw [multi_group.1]
  change commit s (some s.basis) checked tip runs done (receipts s tip runs) = _ ∧
    commit s (some s.basis) checked tip runs done [] = _
  rw [result, result]
  simp [timely, runs, receipts, effects]

def missingRow : Run := { tied with rows := [.data 47 0 50] }
def missingSection : Run := { tied with target := { indexed with sections := indexed.sections.take 1 } }

/-- Descriptor equality alone cannot supply either the second ordinal or the second section. -/
theorem omissions :
    missingRow.entry 48 = tied.entry 48 ∧ missingSection.entry 48 = tied.entry 48 ∧
    missingRow.rows ≠ tied.rows ∧ missingSection.target.sections ≠ tied.target.sections :=
  ⟨rfl, rfl, by decide, by decide⟩

theorem omitted_completion (s : Scope) (tip : Nat) (bad : Run) (different : bad ≠ tied) :
    collect (ready s tip [tied]) (ready s tip [bad]) = none := by
  have mismatch : (⟨s, tip, tied⟩ : Ready) ≠ ⟨s, tip, bad⟩ :=
    fun h => different (congrArg Ready.run h.symm)
  simp [ready, collect, takeOne, mismatch]

theorem omission_refused (s : Scope) (tip : Nat) :
    collect (ready s tip [tied]) (ready s tip [missingRow]) = none ∧
    collect (ready s tip [tied]) (ready s tip [missingSection]) = none :=
  ⟨omitted_completion s tip _ (fun h => omissions.2.2.1 (congrArg Run.rows h)),
   omitted_completion s tip _ (fun h => omissions.2.2.2 (congrArg (fun r : Run => r.target.sections) h))⟩

/-- One position per publication, even for one append request.
The catalog is sampled independently of the frozen rows. -/
def admitted (catalog : Nat → TableCat) (hi start : Nat) (d : Disposition) :=
  match d with
  | .append rs => rs.zipIdx.map fun pair : Run × Nat =>
    let e := pair.1.entry hi
    let pos := start + pair.2
    let result := Repr.Catalog.publish (catalog e.1) pos e.2
    (pos, e.1, result.2, result.1.live, pair.1.rows, pair.1.target.sections)
  | .stale | .retry | .incomplete | .settled => []

def sampleCatalog (old oid : Nat) : TableCat :=
  if oid = 1 then before old else if oid = 9 then { flushed := 45 } else { flushed := 46 }

theorem multi_admitted (old : Nat) (s : Scope) (checked : Nat)
    (timely : RootPublication.margin s.issued checked = true) :
    let tip := s.basis.cutAt - 1
    let done := ready s tip [tied, clockRun, lastRun]
    admitted (sampleCatalog old) 48 53
      (submit s (some s.basis) checked 48 sample done (receipts s tip runs)) =
      [(53, 1, .applied, [predecessor old, clockRun.file], clockRun.rows, []),
       (54, 9, .applied, [tied.file], [.data 47 0 50, .data 47 1 51], indexed.sections),
       (55, 4, .applied, [lastRun.file], lastRun.rows, [])] := by
  intro tip done
  rw [(interleaving s checked timely).1]
  rfl

/-- Keep the same batch clock and vary only the presence of a data row.
The next control after a group beginning at 13 moves from 14 to 15. -/
theorem extra_table (old digest : Nat) :
    let f := tail old digest
    let withData := { f with tables := [⟨5, other, [(48, 0, 60)]⟩] }
    entries 48 withData = some [(1, tailRecord digest), lastRun.entry 48] ∧
    (entries 48 f).map (fun es => 13 + es.length) = some 14 ∧
    (entries 48 withData).map (fun es => 13 + es.length) = some 15 :=
  by
    intro f withData
    simp only [entries, plan, inputs, f, withData, tail, List.mergeSort_nil, List.mergeSort_singleton]
    exact ⟨rfl, rfl, rfl⟩

end

end RTDB.System.Multi.FrozenGroup
