import RTDB.System.DurableWrites

set_option autoImplicit false

/-!
# Recovery from an older root

`RecoveredState.recovered_state` opens the newest root that the register supplies. The code can open another one.
Where the object of the newest root does not decode, `select_listed` passes it over and takes an older root that the
register still holds, and the walk replays the longer log above it. `recovered_from_held` says that such a recovery
ends on the same state: the fold of the whole history, which holds each durable record.

Two things are weaker than for the newest root.

* **The files.** `CrashRecovery` keeps the files of the newest published root and of every held root at or above it.
  For an older one more is needed: no edit of the register takes back a root that it had released (`Fresh`).
  `held_is_whole` is the invariant, and `Control.a_revived_root_is_broken` is the run without it.
* **The log.** A trim goes up to a published cut, so the log above an older root may be gone. Nothing here says that it
  is there. The walk reads it, and `read` with `ends` is that it read all of it. If it cannot, it opens nothing.

A recovery from an older root can fold more records than were settled after the newest checkpoint. So a bound on the
replay by that checkpoint holds only for `Opens.newest`.

| Premise | What supplies it |
| --- | --- |
| `Opens.newest` | `newest_replay_base` ranks the listed roots that `RootRegister::supplies` admits (Verus `segment_collection`). |
| `Opens.held` | `RootSearch::opens` (Verus `root_choice`) opens below a damaged object only what `RootRegister::holds` admits (Verus `segment_collection`). `Step::ReadParked` opens the root that a wake continued. `register_woken_root` says that a park or a wake that stopped before its register write left it pending. |
| `Opens.files` | A birth root. `select_listed` takes one below a damaged root while the register publishes none, or where the birth was empty and names no file (Verus `root_choice` `RootSearch::needs_empty_birth`). |
| `Kept`, field `fresh`, a root that becomes pending | For the root that a writer opened, `RootRegister::edited` asks `holds` and refuses a released one (Verus `segment_collection`, control `edit_holds_superseded`). That a flush stages only a root that is new or still held is read from the source. |
| `Kept`, field `fresh`, a root that becomes published | `RootRegister::edited` (Verus): each entry was covered before, is the offered seal or is a winner of the replay. That a winner of the replay below the newest cut was still held is read: a position is asked for only while something still reads it, and `required` never takes back a position that it gave up. |
| `read`, `ends` | As `RecoveredState` says. Verus `recovery_tail`: each position above the root and below the writer's segment is in exactly one segment of the tail. |

Lean was not run on this file.
-/

namespace RTDB.System.HeldRoot

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.NativeRun (Built Ledger)
open _root_.Logkeeper.ReplacedWriter (CallsAt inRun)
open Compose.CrashRecovery (Image Disk Base Supplied Reach reach_inv birth)
open DurableWrites (PutBy Writes)
open LogCalls (Operation)
open OneRun (InOrder built_to open_is_unlost)
open RecoveredState (FromLog Rooted Stands stands_of_faithful)
open WriterReplacement (Execution)

/-! ## A held root keeps its files -/

section
variable {E S K : Type}

/-- The register holds the root, pending or published. -/
def Held (d : Disk E K) (r : K) : Prop := d.pending r ∨ d.published r

/-- A write takes back no root that the register released: what it holds was held before, or is at or above every
published cut. -/
def Fresh (image : Image S K) (d e : Disk E K) : Prop :=
  ∀ r, Held e r → Held d r ∨ ∀ x, d.published x → image.cut x ≤ image.cut r

/-- The durable writes of `CrashRecovery`, none of which takes back a released root. -/
inductive Kept (image : Image S K) (step : S → E → S) (init : S) (b : K) : Disk E K → Prop
  | born : Kept image step init b (birth E b)
  | write {d e : Disk E K} (before : Kept image step init b d)
      (one : Compose.CrashRecovery.Step True image step init d e) (fresh : Fresh image d e) :
      Kept image step init b e

variable {image : Image S K} {step : S → E → S} {init : S} {b : K} {d : Disk E K}

theorem Kept.reach (kept : Kept image step init b d) : Reach True image step init b d := by
  induction kept with
  | born => exact .born
  | write _ one _ ih => exact .write ih one

/-- **A listed root that the register holds has all its files**, however old it is. -/
theorem held_is_whole (first : image.cut b = 0) (empty : image.state b = init) (kept : Kept image step init b d) :
    ∀ r, d.listed r → Held d r → d.whole r := by
  induction kept with
  | born => exact fun _ listed _ => listed
  | @write d e before one fresh ih =>
    have inv := reach_inv first empty before.reach
    cases one with
    | append _ => exact fun r listed held => ih r listed held
    | put _ _ _ =>
      intro x listed held
      rcases listed with old | new
      · exact Or.inl (ih x old held)
      · exact Or.inr new
    | edit _ _ _ _ _ =>
      intro r listed held
      rcases fresh r held with old | above
      · exact ih r listed old
      · obtain ⟨t, top⟩ := inv.top
        have high : image.cut t ≤ image.cut r := above t top.published
        by_cases supplied : Supplied image d r
        · exact top.complete inv.single listed supplied high
        · exact inv.released r listed supplied
    | damage _ free unpublished _ =>
      intro r listed held
      refine ⟨ih r listed held, fun named => ?_⟩
      rcases held with staged | covered
      · exact free r named staged
      · exact unpublished r named covered
    | remove _ _ _ => exact fun r listed held => ih r listed.1 held
    | trim _ _ _ _ => exact fun r listed held => ih r listed held

/-- The roots that a recovery may open. -/
inductive Opens (image : Image S K) (d : Disk E K) (r : K) : Prop
  /-- The newest root that the register supplies. -/
  | newest (base : Base image d r)
  /-- Any root that the register holds. -/
  | held (listed : d.listed r) (holds : Held d r)
  /-- A root whose files are all there for another reason. -/
  | files (listed : d.listed r) (whole : d.whole r)

theorem Opens.whole {r : K} (opens : Opens image d r) (first : image.cut b = 0) (empty : image.state b = init)
    (kept : Kept image step init b d) : d.listed r ∧ d.whole r := by
  cases opens with
  | newest base =>
    exact ⟨base.listed, (Compose.CrashRecovery.recovers (reach_inv first empty kept.reach) base).1⟩
  | held listed holds => exact ⟨listed, held_is_whole first empty kept r listed holds⟩
  | files listed whole => exact ⟨listed, whole⟩

end

/-! ## The recovery -/

section
variable {W R D X St K : Type} {H : ChainHash D R} {d0 : D} {t : Execution W R X} {c : CallsAt Nat Nat W R D X}
  {G : Nat → Ledger Nat R X} {step : St → R → St} {origin : Nat} {init : St} {image : Image St K} {b : K}
  {policy : _root_.Logkeeper.QuorumMeet.Policy}

/-- **Recovery from any root that the code may open.** The writer stopped after any of its durable writes, at an
instant `n`. A new writer opened `r`, read every record from there to its own segment, and ended at `m`. No file of `r`
is missing, and the new writer stands on the fold of the history, which holds each durable record. -/
theorem recovered_from_held {Produces : Operation → Nat → Prop} {shown : Nat → Checkpoint D R → Prop}
    (o : InOrder policy H d0 t c Produces step origin init shown) (built : Built H d0 t t.length G) (P : Type)
    {n m T : Nat} (inside : m ≤ t.length) (first : image.cut b = 0) (empty : image.state b = init) {d : Disk R K}
    (writes : Writes H d0 t c step origin init image b n d) (order : n ≤ m) (kept : Kept image step init b d)
    (hot : (t.state m).head = .hot T)
    (unused : ∀ g, (t.state m).gen T = some g → (t.state m).wlen T + 1 = g.base)
    {r : K} {later : List R} (opens : Opens image d r)
    (read : ∀ i x, later[i]? = some x → FromLog D P (inRun t G) m (origin + image.cut r + i + 1) x)
    (ends : origin + image.cut r + later.length = (t.state m).frontier) :
    d.whole r ∧ Stands (inRun t G m) origin image step init d r later := by
  have hash := o.held.hash
  have upto := built_to built inside
  have ground := o.backed.grounds o.native upto inside
  have rooted : ∀ x p, PutBy H d0 t c step origin init image m x p →
      Rooted H d0 (inRun t G m) origin image step init x p := by
    intro x p there
    obtain ⟨cut, j, early, grown⟩ := there
    exact ⟨cut, grown.made (o.held.to _) o.native upto inside early fun S L lost =>
      (open_is_unlost hash upto (Nat.le_refl m) hot S L lost).elim⟩
  obtain ⟨_, acked, covered⟩ := (writes.stored o.backed upto ground hot order).reach hash rooted
  obtain ⟨listed, whole⟩ := opens.whole first empty kept
  exact ⟨whole, stands_of_faithful hash upto P acked covered hot unused
    ((reach_inv first empty kept.reach).faithful r listed) read ends⟩

end

/-! ## `Fresh` is needed -/

namespace Control

open Compose.CrashRecovery.Control (image count acknowledged staged stored birth_only)

theorem below_new (x : Bool) : image.cut x ≤ image.cut true := by
  cases x
  · exact Nat.zero_le 1
  · exact Nat.le_refl 1

/-- The register publishes the root at cut 1 and releases the birth root. -/
def covered : Disk Unit Bool := { stored with pending := fun _ => False, published := fun x => x = true }

/-- Collection deletes a file of the birth root. -/
def collected : Disk Unit Bool := { covered with whole := fun x => covered.whole x ∧ ¬ x = false }

/-- An edit publishes the birth root again. -/
def revived : Disk Unit Bool := { collected with pending := fun _ => False, published := fun _ => True }

theorem reached : Reach True image count 0 false revived := by
  have one : Reach True image count 0 false acknowledged := .write .born (.append ())
  have two : Reach True image count 0 false staged := by
    refine .write one (.edit (fun x => x = true) (fun x => x = false) ?_ ?_ ?_)
    · exact fun _ _ first second _ => Eq.trans first (Eq.symm second)
    · exact fun r named => ⟨r, named, Nat.le_refl _⟩
    · exact ⟨false, rfl, birth_only, Or.inl rfl⟩
  have three : Reach True image count 0 false stored :=
    .write two (.put true rfl ⟨Nat.le_refl 1, rfl⟩)
  have four : Reach True image count 0 false covered := by
    refine .write three (.edit (fun _ => False) (fun x => x = true) ?_ ?_ ?_)
    · exact fun _ _ first second _ => Eq.trans first (Eq.symm second)
    · exact fun r _ => ⟨true, rfl, below_new r⟩
    · exact ⟨true, rfl, fun x _ => below_new x, Or.inr ⟨rfl, Or.inr rfl⟩⟩
  have five : Reach True image count 0 false collected := by
    refine .write four (.damage (fun x => x = false) (fun _ _ no => no) (fun r named published => ?_)
      (fun _ r named _ => ?_))
    · have lost : r = false := named
      have held : r = true := published
      exact absurd (lost.symm.trans held) (by decide)
    · have lost : r = false := named
      rw [lost]
      exact Or.inr (Or.inr ⟨true, rfl, Nat.zero_lt_one⟩)
  refine .write five (.edit (fun _ => False) (fun _ => True) ?_ ?_ ?_)
  · intro x y _ _ same
    cases x <;> cases y
    · rfl
    · exact absurd same (by decide)
    · exact absurd same (by decide)
    · rfl
  · exact fun r _ => ⟨r, trivial, Nat.le_refl _⟩
  · exact ⟨true, trivial, fun x _ => below_new x, Or.inl rfl⟩

/-- Every write follows its own rule, and the register holds a root that has lost a file. Only `Fresh` refuses the
last edit. -/
theorem a_revived_root_is_broken :
    Reach True image count 0 false revived ∧ revived.listed false ∧ Held revived false ∧ ¬ revived.whole false ∧
      ¬ Fresh image collected revived := by
  refine ⟨reached, Or.inl rfl, Or.inr trivial, fun whole => whole.2 rfl, fun fresh => ?_⟩
  rcases fresh false (Or.inr trivial) with (no | old) | above
  · exact no
  · have old : false = true := old
    cases old
  · exact absurd (above true rfl) (by decide)

end Control

#print axioms held_is_whole
#print axioms recovered_from_held
#print axioms Control.a_revived_root_is_broken

end RTDB.System.HeldRoot
