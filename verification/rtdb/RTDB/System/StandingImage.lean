import Logkeeper.DropCalls
import RTDB.System.LogCalls
import RTDB.System.RecoveredState

set_option autoImplicit false

/-!
# The image that stands in for reclaimed records, and the image that a child is born on

Logkeeper lets the key of a segment go on a checkpoint. It checks the certificate and never sees the image. Its model
builds the checkpoint from the log, so `Ideal.CheckpointCovers` holds of every sealed segment, whether or not anybody
stored an image. It says nothing of durability. That the image exists, is the right one and stays is RTDB's duty, and
this file states it.

* `a_key_goes_on_an_image_that_stands`: the image folds to its certificate. It was published and whole before the delete
  left. At every later instant some published root has all its files, reaches at least as far, and its state is the fold of
  the history with each record of the segment in it.
* `a_needed_root_is_whole`: how long the first image itself stays. Its files are whole while the register supplies it and no
  newer root is published. After that the newer root answers.
* `a_birth_continues_its_parent`: a database born on a checkpoint of its parent begins in a state that the model reaches,
  over the parent's own records. Each later history of the child has them.

`Logkeeper.AcknowledgedRecord` is newer than the pinned revision. The case `Stored.image` of its closing theorem holds an
`Admitted`, which is the premise here. So at a pin that has it, this file says that the image of that case is stored.

`PublishedPoint.published_point` says the same of the register's side, over the edits that `RootRegister::edited` admits:
a covered root is never released. It says nothing of what a root holds. Here the disk of `Compose.CrashRecovery` carries
the files and the state.

## The premises

| Premise | What supplies it |
| --- | --- |
| `Presents`, field `names`: the checkpoint is the one of a root that the register published | `RootRegister::select` (Verus): the register covers the root that the evidence names. `TrimBasis` has one maker, and each call that lets records go takes it. |
| `Presents`, field `names`: its files are there | `CrashRecovery.reach_inv` gives it for the newest published root. For the root object itself, `put_root_leased` decodes the bytes that it stores and `CollectionRecords::trim_basis` opens the stored object and compares its cut (`TrimCut::held`, Verus). That each data file landed before its root is read in the source. |
| `Presents`, field `runs` | As `Stored`, for the disk between two instants. It fails after the host gave up the database, so nothing is said then. |
| `Stored`, `Rooted` | As `RecoveredState` says. |
| `Named` | `RecoveredState.Certified.in_run`. |
| `Performed`, `Backed` | As `LogCalls` says. |
| `start` of `a_child_carries_its_parent` | `ColdImage::cut` refuses a fork whose parent or cap differ from the parent's checkpoint, and takes the cut and the chain from Logkeeper's `fork_child`. That `Heads::birth` writes that image and nothing else is Logkeeper's. Both are read in the source. |

`Backed.images` says that a presented checkpoint folds to its digest. Here that is a conclusion, but `Admitted.kept` takes
`Backed` whole. As `RecoveredState` says, the two do not support each other, because a deletion rests on a root that was
certified before it. That order is not stated as an induction over the execution.

A filtered fork is born on records of its own, so `Made` over the parent's history does not hold for it, and
`a_start_alone_names_no_parent` shows what is left: any records are a start.

Lean was not run on this file.
-/

namespace RTDB.System.StandingImage

open _root_.Logkeeper.Ideal hiding Image
open _root_.Logkeeper.NativeRun (Built Begins ledgerOf one_ideal_run)
open _root_.Logkeeper.NativeMoves (Backed)
open _root_.Logkeeper.ReplacedWriter (CallsAt ImageFolds inRun)
open _root_.Logkeeper.DropCalls (Admitted)
open Compose.CrashRecovery (Image Disk Supplied reach_inv)
open LogCalls (Performed)
open RecoveredState (Made Named Rooted Stored span span_take span_holds)
open WriterReplacement (Execution)

/-! ## A published root is replaced, never lost -/

section
variable {R S K : Type}

/-- The writes of the disk from `a` on. -/
inductive Writes (image : Image S K) (step : S → R → S) (init : S) (a : Disk R K) : Disk R K → Prop
  | refl : Writes image step init a a
  | next {d e : Disk R K} (before : Writes image step init a d)
      (one : Compose.CrashRecovery.Step True image step init d e) : Writes image step init a e

/-- A published root stays published, or a newer one is. -/
theorem Writes.published {image : Image S K} {step : S → R → S} {init : S} {a d : Disk R K}
    (run : Writes image step init a d) {r : K} (there : a.published r) :
    ∃ t, d.published t ∧ image.cut r ≤ image.cut t := by
  induction run with
  | refl => exact ⟨r, there, Nat.le_refl _⟩
  | next _ one ih =>
    obtain ⟨t, held, high⟩ := ih
    cases one with
    | edit _ _ _ kept _ =>
      obtain ⟨u, named, higher⟩ := kept t held
      exact ⟨u, named, Nat.le_trans high higher⟩
    | _ => exact ⟨t, held, high⟩

/-- The files of a listed root are whole while the register supplies it and no newer root is published. -/
theorem a_needed_root_is_whole {image : Image S K} {step : S → R → S} {init : S} {d : Disk R K}
    (inv : Compose.CrashRecovery.Inv image step init d) {r : K} (listed : d.listed r) (supplied : Supplied image d r)
    (newest : ∀ x, d.published x → image.cut x ≤ image.cut r) : d.whole r := by
  obtain ⟨t, top⟩ := inv.top
  exact top.complete inv.single listed supplied (newest t top.published)

end

/-! ## What stands in for the records -/

section
variable {W R D X S K : Type} {H : ChainHash D R} {d0 : D}

/-- The published root `t` of the disk `d` answers for the checkpoint `q`. -/
structure Stands (s : Sys Nat W R X) (origin : Nat) (image : Image S K) (step : S → R → S) (init : S) (d : Disk R K)
    (q : Checkpoint D R) (t : K) : Prop where
  published : d.published t
  listed : d.listed t
  /-- Every file of the root is there. -/
  whole : d.whole t
  /-- The log still has each record above the root. -/
  floor : d.floor ≤ image.cut t
  reaches : q.through ≤ origin + image.cut t
  state : image.state t = (span (history s) origin (image.cut t)).foldl step init
  /-- The records that it folded include those of the checkpoint, each at its position. -/
  holds : ∀ p, origin < p → p ≤ q.through →
    (span (history s) origin (image.cut t))[p - origin - 1]? = some (q.root p)

/-- **A presented checkpoint is answered for.** Its root was published on the disk `a`. On every later disk some published
root is whole and holds its records. -/
theorem presented_stands (hash : ChainInjective H) {s : Sys Nat W R X} {origin : Nat} {image : Image S K}
    {step : S → R → S} {init : S} {birthRoot : K} (first : image.cut birthRoot = 0)
    (empty : image.state birthRoot = init) {root : K → Checkpoint D R → Prop}
    (roots : ∀ r c, root r c → Rooted H d0 s origin image step init r c) {a d : Disk R K}
    (stored : Stored s origin image step init birthRoot root d) (run : Writes image step init a d) {r : K}
    {q : Checkpoint D R} (rooted : root r q) (there : a.published r) :
    ∃ t, Stands s origin image step init d q t := by
  obtain ⟨reach, acked, _⟩ := stored.reach hash roots
  have inv := reach_inv first empty reach
  obtain ⟨t, top⟩ := inv.top
  obtain ⟨u, named, high⟩ := run.published there
  have low := top.newest u named
  obtain ⟨cut, made⟩ := roots r q rooted
  obtain ⟨short, state⟩ := inv.faithful t top.listed
  obtain ⟨same, _, _⟩ := made.exact hash
  rw [acked, span_take (history s) (image.cut t) d.acked.length origin short] at state
  refine ⟨t, ⟨top.published, top.listed, top.whole, top.floor, by omega, state, ?_⟩⟩
  intro p above within
  have held := span_holds (history s) (image.cut t) origin (p - origin - 1) (by omega)
  rw [show origin + (p - origin - 1) + 1 = p by omega] at held
  rw [held, same p (by omega) within]

/-! ## The delete of a key -/

/-- What RTDB owes for each delete of a key that rests on a checkpoint, up to instant `n`. `disk i` is what is durable at
instant `i`. -/
structure Presents (policy : _root_.Logkeeper.QuorumMeet.Policy) (t : Execution W R X) (c : CallsAt Nat Nat W R D X)
    (image : Image S K) (step : S → R → S) (init : S) (root : K → Checkpoint D R → Prop) (disk : Nat → Disk R K)
    (n : Nat) : Prop where
  /-- The checkpoint belongs to a root that was published, with all its files, before the delete left. -/
  names : ∀ named read left T q, Admitted policy t c named read left T q → left ≤ n →
    ∃ r seen, seen ≤ left ∧ root r q ∧ (disk seen).published r ∧ (disk seen).whole r
  runs : ∀ i j, i ≤ j → j ≤ n → Writes image step init (disk i) (disk j)

/-- **A key goes only on an image that stands.** The delete of the key of `T` left at `left` under the checkpoint `q`. At any
later instant `m`, `p` is a position of `T` that a quorum had admitted. -/
theorem a_key_goes_on_an_image_that_stands {policy : _root_.Logkeeper.QuorumMeet.Policy} {t : Execution W R X}
    {c : CallsAt Nat Nat W R D X} {Produces : LogCalls.Operation → Nat → Prop}
    (performed : Performed policy H d0 t c Produces) (back : Backed H d0 t c) {m : Nat} (inside : m ≤ t.length)
    {origin : Nat} {image : Image S K} {step : S → R → S} {init : S} {birthRoot : K}
    (first : image.cut birthRoot = 0) (empty : image.state birthRoot = init) {root : K → Checkpoint D R → Prop}
    (roots : ∀ r c, root r c → Rooted H d0 (t.state m) origin image step init r c) {disk : Nat → Disk R K}
    (stored : Stored (t.state m) origin image step init birthRoot root (disk m))
    (presents : Presents policy t c image step init root disk m) {named read left T : Nat} {q : Checkpoint D R}
    (admitted : Admitted policy t c named read left T q) (order : left ≤ m)
    (certificate : Named H d0 (history (t.state m)) q)
    (installed : ∃ time, (t.state m).installed T = some time) {p : Nat} (positive : 0 < p)
    (committed : Committed (t.state m) T p) :
    ImageFolds H d0 q ∧
      (∃ r seen, seen ≤ left ∧ root r q ∧ (disk seen).published r ∧ (disk seen).whole r) ∧
      p ≤ q.through ∧ q.root p = (t.state m).log T p ∧
      ∃ k, Stands (t.state m) origin image step init (disk m) q k ∧
        (origin < p → (span (history (t.state m)) origin (image.cut k))[p - origin - 1]? =
          some ((t.state m).log T p)) := by
  obtain ⟨G, b⟩ := one_ideal_run (performed.native back) back.hash m inside
  obtain ⟨below, record⟩ := admitted.kept performed.performs back b inside order (Nat.le_refl m) installed positive
    committed
  obtain ⟨r, seen, early, rooted, there, whole⟩ := presents.names named read left T q admitted order
  obtain ⟨k, stands⟩ := presented_stands back.hash first empty roots stored
    (presents.runs seen m (Nat.le_trans early order) (Nat.le_refl m)) rooted there
  refine ⟨(roots r q rooted).made.folds back.hash certificate, ⟨r, seen, early, rooted, there, whole⟩, below, record, k,
    stands, fun above => ?_⟩
  rw [stands.holds p above below, record]

/-! ## The birth of a child -/

/-- **A birth continues its parent.** The parent's history is that of `s`, and `q` is a checkpoint whose image the parent's
folds made. A child that starts on `q` starts in a state that the model reaches. Its image is the fold of the parent's
history up to the cut, and each later history of the child has the parent's records there. -/
theorem a_birth_continues_its_parent (hash : ChainInjective H) {s : Sys Nat W R X} {step : S → R → S} {origin : Nat}
    {init state : S} {q : Checkpoint D R} (made : Made H d0 step (history s) origin init q state)
    (certificate : Named H d0 (history s) q) (ancestors member : Nat) (w : W) (x : X) (round : Nat) :
    ∃ born : Sys Nat W R X, _root_.Logkeeper.Ideal.Image H d0 born ancestors q.through q.root q.chain round ∧
      state = (span (history s) origin (q.through - origin)).foldl step init ∧
      ∀ u, Steps H d0 born u → Agree (history u) (history s) q.through := by
  obtain ⟨same, _, folded⟩ := made.exact hash
  obtain ⟨born, image⟩ := image_born (H := H) (d0 := d0) ancestors member w x q.through q.root q.chain
    (made.folds hash certificate) round
  exact ⟨born, image, folded, fun u run => (image.history hash run).trans same⟩

/-- What Logkeeper asks of a child's execution (`Performed.start`), and what its history then has. The execution starts in
the state of the birth, and asks no question under the number that the birth used. -/
theorem a_child_carries_its_parent (hash : ChainInjective H) {s born : Sys Nat W R X} {ancestors cap round : Nat}
    {records : Nat → R} {chain : D} (image : _root_.Logkeeper.Ideal.Image H d0 born ancestors cap records chain round)
    (same : Agree records (history s) cap) {child : Execution W R X}
    (start : child.state 0 = { born with resp := fun _ _ => none })
    (skips : ∀ i, child.event i ≠ .ask round) :
    Begins H d0 child (ledgerOf born) ∧
      ∀ {m : Nat} {G : Nat → _root_.Logkeeper.NativeRun.Ledger Nat R X}, Built H d0 child m G → G 0 = ledgerOf born →
        ∀ n, n ≤ m → Agree (history (inRun child G n)) (history s) cap := by
  refine ⟨.image image start skips, fun {m G} b from_ n low => ?_⟩
  have run := b.between (Nat.zero_le n) low
  rw [start, from_] at run
  exact (image.history hash run).trans same

/-- Control: that a start is reached says nothing of a parent. Any records are a start. -/
theorem a_start_alone_names_no_parent (ancestors member : Nat) (w : W) (x : X) (cap round : Nat) (records : Nat → R) :
    ∃ born : Sys Nat W R X, _root_.Logkeeper.Ideal.Image H d0 born ancestors cap records (chainTo H d0 records cap) round :=
  image_born ancestors member w x cap records _ rfl round

end

/-- Control: a disk that lost the files of its published root has nothing that stands. -/
theorem a_lost_file_ends_it (root : Bool) :
    let d : Disk Unit Bool := { Compose.CrashRecovery.birth Unit root with whole := fun _ => False }
    d.published root ∧ ∀ t, ¬ d.whole t :=
  ⟨rfl, fun _ held => held⟩

#print axioms Writes.published
#print axioms a_needed_root_is_whole
#print axioms presented_stands
#print axioms a_key_goes_on_an_image_that_stands
#print axioms a_birth_continues_its_parent
#print axioms a_child_carries_its_parent

end RTDB.System.StandingImage
