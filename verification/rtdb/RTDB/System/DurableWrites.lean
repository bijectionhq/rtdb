import RTDB.System.OneRun

set_option autoImplicit false

/-!
# The durable writes of a database, each at its own instant

`RecoveredState.Stored` is what the recovery law takes for the disk. It speaks of the final history: each stored
record is the one that this history holds, and each root was made by folds of it. No writer can check that when it
writes. `Writes` asks only what a write had checked at its own instant, and `Writes.stored` derives `Stored` at each
later instant at which the database is open. `recovered_from_writes` is then recovery after any crash with no
statement about the final history among the premises of the writes.

| Write | What it checked | Source |
| --- | --- | --- |
| `append` | A quorum of the segment that the head named admitted the next position. | `VerifiedAppend`, from the seat or from a restore. `Writes.acknowledged` takes it from `Acknowledged`. An append whose reply was lost can have been admitted too. |
| `put` | The register holds the root as pending. The folds behind it each ended on the digest that a checked certificate names. Its cut is at or below the records that were stored. | `put_root`, called by the flush and by `writerless_boundary`. It takes the first two as values, `StagedRoot` and `CertifiedRoot`. `put_cold`, called by a park, a restore and a wake. |
| `other` | The guard of `CrashRecovery.Step` for a register edit, a deletion or a trim. It stores no record and lists no root. | `RootRegister::edited`, `reclaim::removal_step`, `TrimCut` |

`put` takes the state of the root to be the fold of its records, so it says nothing of what a snapshot lists.

## Not proved here

* That the Rust code makes only these writes, in the order of the instants. The source rule `durable-writes` lists the
  functions that append a record, that put a root object and that hand a record to a state, and refuses any other. It
  reads the text of the code, and it does not list the deletions and the trims.
* `cut_low` of `put`. The rule binds the checks behind it. The writer cuts and puts a root only when it has applied
  exactly what the log acknowledged (`acknowledged::settled`, which has a Verus contract) and the checkpoint names the
  packet that it consumed. A park puts its root after the seal, whose fence ended at the cut. A restore applies its one
  record before it sends it, because a record that the head refuses must not commit. It cuts the root only after a fence
  found that record. The boundary without a writer is the end of a sealed segment, which its reader reached.
* That one object is one root `r`. In the store, two objects can hold one root, and one of them can be damaged. A wake
  that finds the object of its head damaged stores the root again beside it.

Lean was not run on this file.
-/

namespace RTDB.System.DurableWrites

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.NativeRun (Built Ledger)
open _root_.Logkeeper.NativeMoves (Backed At.here runCalls)
open _root_.Logkeeper.ReplacedWriter (CallsAt Grounds Vote inRun)
open Compose.CrashRecovery (Image Disk Base)
open CommitStep (Acknowledged durable_in_run)
open LogCalls (Operation)
open OneRun (Grown Holds InOrder built_to open_is_unlost)
open RecoveredState (Stored FromLog Recovered)
open WriterReplacement (Execution)

variable {W R D X St K : Type}

/-- The durable writes of one database up to instant `n`, and the disk that they leave. -/
inductive Writes (H : ChainHash D R) (d0 : D) (t : Execution W R X) (c : CallsAt Nat Nat W R D X)
    (step : St → R → St) (origin : Nat) (init : St) (image : Image St K) (b : K) : Nat → Disk R K → Prop
  | born : Writes H d0 t c step origin init image b 0 (Compose.CrashRecovery.birth R b)
  /-- Time passes. -/
  | later {j n : Nat} {d : Disk R K} (before : Writes H d0 t c step origin init image b j d) (order : j ≤ n) :
      Writes H d0 t c step origin init image b n d
  /-- A quorum admitted the next record. -/
  | append {n S : Nat} {d : Disk R K} {r : R} (before : Writes H d0 t c step origin init image b n d)
      (won : c.elected n S) (admitted : Committed (t.state n) S (origin + d.acked.length + 1))
      (record : (t.state n).log S (origin + d.acked.length + 1) = r) :
      Writes H d0 t c step origin init image b n { d with acked := d.acked ++ [r] }
  /-- A root object lands. -/
  | put {n : Nat} {d : Disk R K} {r : K} {p : Checkpoint D R}
      (before : Writes H d0 t c step origin init image b n d) (staged : d.pending r)
      (cut : origin + image.cut r = p.through) (grown : Grown H d0 t c step origin init n p (image.state r))
      (cut_low : image.cut r ≤ d.acked.length) :
      Writes H d0 t c step origin init image b n
        { d with listed := fun x => d.listed x ∨ x = r, whole := fun x => d.whole x ∨ x = r }
  /-- A register edit, a deletion or a trim. -/
  | other {n : Nat} {d e : Disk R K} (before : Writes H d0 t c step origin init image b n d)
      (one : Compose.CrashRecovery.Step True image step init d e) (same : e.acked = d.acked)
      (fewer : ∀ x, e.listed x → d.listed x) : Writes H d0 t c step origin init image b n e

/-- The root `r` was written with `p` by instant `m`. -/
abbrev PutBy (H : ChainHash D R) (d0 : D) (t : Execution W R X) (c : CallsAt Nat Nat W R D X) (step : St → R → St)
    (origin : Nat) (init : St) (image : Image St K) (m : Nat) (r : K) (p : Checkpoint D R) : Prop :=
  origin + image.cut r = p.through ∧ ∃ j, j ≤ m ∧ Grown H d0 t c step origin init j p (image.state r)

section
variable {H : ChainHash D R} {d0 : D} {t : Execution W R X} {c : CallsAt Nat Nat W R D X} {G : Nat → Ledger Nat R X}
  {step : St → R → St} {origin : Nat} {init : St} {image : Image St K} {b : K}
  {policy : _root_.Logkeeper.QuorumMeet.Policy}

/-- The record of an acknowledged packet is such an append. -/
theorem Writes.acknowledged {n m S last : Nat} {d : Disk R K} {g : Genesis Nat W} {votes : List (Vote Nat)}
    (before : Writes H d0 t c step origin init image b n d) (back : Backed H d0 t c)
    (ground : Grounds H d0 (runCalls t G m c)) (later : n ≤ m) (ack : Acknowledged policy c n S g votes last)
    (next : origin + d.acked.length + 1 ≤ last) :
    Writes H d0 t c step origin init image b n
      { d with acked := d.acked ++ [(t.state n).log S (origin + d.acked.length + 1)] } :=
  .append before ack.won (ack.committed back ground later next).1 rfl

/-- **What each write checked at its own instant is enough.** At a later instant at which the database is open, the
stored records are the history's and each root was made from it. -/
theorem Writes.stored {n m T : Nat} {d : Disk R K} (writes : Writes H d0 t c step origin init image b n d)
    (back : Backed H d0 t c) (built : Built H d0 t m G) (ground : Grounds H d0 (runCalls t G m c))
    (hot : (t.state m).head = .hot T) : n ≤ m →
      Stored (inRun t G m) origin image step init b (PutBy H d0 t c step origin init image m) d := by
  induction writes with
  | born =>
    intro _
    exact .born
  | later _ order ih =>
    intro low
    exact ih (Nat.le_trans order low)
  | @append n S d r _ won admitted record ih =>
    intro low
    obtain ⟨_, installed⟩ := ground.installed (s := inRun t G n) (At.here low won)
    have durable := durable_in_run back.hash built low installed (by omega) admitted
      fun L lost => (open_is_unlost back.hash built (Nat.le_refl m) hot S L lost).elim
    exact .append (ih low) (durable.record.trans record) durable.covered
  | @put n d r p _ staged cut grown cut_low ih =>
    intro low
    exact .put (c := p) (ih low) staged ⟨cut, n, low, grown⟩ (by omega)
  | other _ one same _ ih =>
    intro low
    exact .other (ih low) one same

/-- **Recovery after any crash, from the writes.** The writer stopped after any of its durable writes, at an instant
`n`. A new writer ends its recovery at `m`. It finds a root to open, and what it stands on is the fold of the history,
which holds each durable record. -/
theorem recovered_from_writes {A Y : Type} {Produces : Operation → Nat → Prop} {shown : Nat → Checkpoint D R → Prop}
    {key : W → Nat} {epoch : Nat → Nat} {decides : R → Option A} {asked : A → Y} {horizon : Y → Option Int}
    (o : InOrder policy H d0 t c Produces step origin init shown) (built : Built H d0 t t.length G)
    (holds : Holds policy H d0 t c key epoch decides asked horizon step origin init G) (P : Type) {n m T : Nat}
    (inside : m ≤ t.length) (first : image.cut b = 0) (empty : image.state b = init) {d : Disk R K}
    (writes : Writes H d0 t c step origin init image b n d) (order : n ≤ m) (hot : (t.state m).head = .hot T)
    (unused : ∀ g, (t.state m).gen T = some g → (t.state m).wlen T + 1 = g.base) :
    (∃ r, Base image d r) ∧ ∀ r later, Base image d r →
      (∀ i x, later[i]? = some x → FromLog D P (inRun t G) m (origin + image.cut r + i + 1) x) →
      origin + image.cut r + later.length = (t.state m).frontier →
      Recovered (inRun t G m) origin image step init d r later := by
  have upto := built_to built inside
  have ground := o.backed.grounds o.native upto inside
  exact holds.recovered P K inside (root := PutBy H d0 t c step origin init image m) first empty
    (fun _ _ rooted => rooted) (writes.stored o.backed upto ground hot order) hot unused

end

#print axioms Writes.acknowledged
#print axioms Writes.stored
#print axioms recovered_from_writes

end RTDB.System.DurableWrites
