import RTDB.Log.Contract
import Logkeeper.ReadCalls
import RTDB.Recovery.Tail
import RTDB.System.CommitStep
import RTDB.System.Compose.CrashRecovery
import RTDB.System.PresentedImage

set_option autoImplicit false

/-!
# Recovery after any crash

`recovered_state` is the law, over the native execution that `LogCalls` describes. The writer stopped between any
two durable writes. A new writer took the head, opened the newest root that the register supplies, and folded the
records that it read from there to the start of its own segment. Then:

* a root is there to open, no file of it is missing, and no record above its cut was trimmed;
* the records that it folded are exactly the ones of the history above the cut, in order;
* its state is the fold of the whole history from the birth image (`Recovered.state`);
* that history holds each durable record at its position, so each acknowledged write is in the state
  (`Recovered.durable`; `CommitStep.durable_in_run` makes an acknowledged record `Durable`).

The history can also hold a record that a quorum stored and whose answer never reached its writer. Such a record
is recovered too. Its client learns of it by asking again (`OpenedHead.retry_after_opening`).

## How an image comes to hold the history

`Made` is the chain of folds behind a root: each one opened an earlier image and took records above it. A fold
compares one digest, the end of the last packet that it took, with the chain that its checkpoint names
(`ImageEnd::admits`). `opened_on` shows that this is enough. The run hashed each step of the fold and of the log,
so under `ChainInjective` two chains of one length that end on one digest opened on one digest and hold the same
records. The digest on which a fold opened is therefore the chain of the history at the cut of the earlier image,
and `PresentedImage.Folded.below` is no premise (`folded`). A fold that took no record keeps the image it opened.

The first packet after an opened root is not compared with the digest of that root when it is taken: `stand_on`
has no prior end then. The comparison at the end of the fold decides it. A wrong opening is refused at the next
certification, not when it happens.

The state is whatever the fold gives. Nothing here depends on what a snapshot lists.

## The premises

| Premise | Owner | What supplies it |
| --- | --- | --- |
| `Built`, `ChainInjective` | As `LogCalls` says | `one_ideal_run` gives `Built` from `Performed` and `Backed`. |
| `FromLog`, field `real` | Logkeeper | `from_page`, from `ReadCalls.page_read`: a page that a read took and checked. It rests on `Performs` and `Backed`, which `OneRun` has for the run, on HASHED-PAGE and the checked bound of `PageTaken`, on `Cipher.authentic` (what opens under a segment key was sealed by its holder) and on `lines` (one holder signs one line of batches). OWN-CHAIN and OPENING are derived. |
| `FromLog` is the only way | RTDB, recovery | Read from the source: a replay takes each record from `SegmentLog::page`, which calls `SegmentReads::read`. A wake of a parked database has no tail to replay. `read_sealed`, which reads a parked segment under its checkpoint, serves only the feed archive and one probe, so PUBLISHED is no premise here. |
| `Certified` | Logkeeper | The checkpoint's evidence, a signature of the writer or a recorded fence. `Certified.of_verified` takes it from a verified checkpoint. |
| `hashed` of `Certified.named` | Logkeeper | The writer hashed its log as it signed it. |
| `Made.fold`, field `consumed` | RTDB, recovery | `ImageChain.Consumed.packet` and `Consumed.acknowledged`, from `ConsumedTo`. The comparison is in `certify_root`, `writerless_boundary` and `park_cold`. |
| `Made.fold`, field `walked` | RTDB, recovery | A page verifies the chain of its records before it returns them, and the writer hashed its own packets. |
| `Made.fold`, field `kept` | None | It names the records below the cut. `root` is a ghost of the model. |
| `Made.born` | RTDB, forks | The image of an empty database is `init` at position 0. A fork child, a loss successor and an import start from the image that their birth stored, at position 0 of their own log. For a filtered fork `init` is the filtered image, so nothing here says what the filter left out. |
| `Stored` | RTDB, recovery | `DurableWrites.Writes.stored`, from what each write checked at its own instant. `CrashRecovery.Step`: `RootRegister::edited`, `reclaim::removal_step`, `TrimCut`. A root is put with a checkpoint that some fold made, at or below an acknowledged position (`reached`). |
| `Base` | RTDB, recovery | `newest_replay_base` ranks the listed roots that the register supplies. Where the newest one does not decode it takes an older one, and `HeldRoot.recovered_from_held` is the law. |
| `image.state` is what the files of the root decode to | RTDB, recovery | `Read.DatedFile`, `Read.FileReach` and Verus `compaction_step` (`fate_step`): a merge gives each read the answer that the files before it gave. |
| `hot`, `unused`, `ends` | RTDB, commit path and recovery | A writer replays before it appends, up to the end that the seal recorded, which is where its own segment starts. |
| `kept`, in `FromLog.page` and in `Certified.named` | Operator | A declared loss kept these positions. Without a loss they hold of themselves. |

`Backed.images` is a premise of the run and also a consequence of `Made` (`Made.folds`). The two do not support
each other: a deletion rests on a root that was certified before it, and `Made` looks only at earlier folds.
`OneRun.InOrder.up_to` states that order as an induction over the execution, and `OneRun.InOrder.backed` gives
`Backed.images` from it.

Lean was not run on this file. The link area `image_end` ties the comparison to the Rust code. Nothing ties
`Made` or `Stored` to it.
-/

namespace RTDB.System.RecoveredState

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.NativeRun (Built Ledger)
open _root_.Logkeeper.NativeMoves (Backed Performs runCalls verified_later)
open _root_.Logkeeper.ReadCalls (Cipher Signs page_read plainOf)
open _root_.Logkeeper.ReplacedWriter (Authentic Bounded CallsAt ImageFolds PageRead PageTaken inRun)
open RTDB.Log.Logkeeper (journalCovered journal journal_committed journal_head_iff)
open Compose.CrashRecovery (Image Disk Base Reach reach_inv crash_anywhere)
open Compose.ImageChain (chain Consumed)
open CommitStep (Durable)
open WriterReplacement (Execution)

/-! ## The records between two positions -/

section
variable {R : Type}

/-- The `n` records of `f` after position `start`. -/
def span (f : Nat → R) (start : Nat) : Nat → List R
  | 0 => []
  | n + 1 => f (start + 1) :: span f (start + 1) n

theorem span_append (f : Nat → R) : ∀ (a start b : Nat),
    span f start (a + b) = span f start a ++ span f (start + a) b
  | 0, start, b => by
    rw [Nat.zero_add]
    rfl
  | a + 1, start, b => by
    rw [show a + 1 + b = (a + b) + 1 by omega]
    show f (start + 1) :: span f (start + 1) (a + b) =
      f (start + 1) :: (span f (start + 1) a ++ span f (start + (a + 1)) b)
    rw [span_append f a (start + 1) b, show start + 1 + a = start + (a + 1) by omega]

theorem span_take (f : Nat → R) : ∀ (cut n start : Nat), cut ≤ n →
    (span f start n).take cut = span f start cut
  | 0, _, _, _ => rfl
  | cut + 1, 0, _, low => absurd low (by omega)
  | cut + 1, n + 1, start, low => by
    show f (start + 1) :: (span f (start + 1) n).take cut = f (start + 1) :: span f (start + 1) cut
    rw [span_take f cut n (start + 1) (by omega)]

theorem span_holds (f : Nat → R) : ∀ (n start i : Nat), i < n →
    (span f start n)[i]? = some (f (start + i + 1))
  | 0, _, _, low => absurd low (by omega)
  | n + 1, start, 0, _ => rfl
  | n + 1, start, i + 1, low => by
    show (span f (start + 1) n)[i]? = some (f (start + (i + 1) + 1))
    rw [span_holds f n (start + 1) i (by omega), show start + 1 + i + 1 = start + (i + 1) + 1 by omega]

/-- A list that holds the records of `f` after `start` is that span. -/
theorem span_of (f : Nat → R) : ∀ (rows : List R) (start : Nat),
    (∀ i r, rows[i]? = some r → f (start + i + 1) = r) → rows = span f start rows.length
  | [], _, _ => rfl
  | r :: rest, start, holds => by
    have first : f (start + 1) = r := holds 0 r (by simp)
    have more := span_of f rest (start + 1) (by
      intro i x there
      have next := holds (i + 1) x (by simpa using there)
      rw [show start + 1 + i + 1 = start + (i + 1) + 1 by omega]
      exact next)
    show r :: rest = f (start + 1) :: span f (start + 1) rest.length
    rw [first, ← more]

end

/-! ## The chain of folds behind an image -/

section
variable {R D S : Type} {H : ChainHash D R} {d0 : D}

/-- One hashed step before an extension is the extension from one position earlier. -/
theorem extend_shift (H : D → R → D) (d : D) (f : Nat → R) (p : Nat) :
    ∀ j, extend H (H d (f (p + 1))) f (p + 1) j = extend H d f p (j + 1)
  | 0 => rfl
  | j + 1 => by
    show H (extend H (H d (f (p + 1))) f (p + 1) j) (f (p + 1 + j + 1)) =
      H (extend H d f p (j + 1)) (f (p + (j + 1) + 1))
    rw [extend_shift H d f p j, show p + 1 + j + 1 = p + (j + 1) + 1 by omega]

/-- The chain over a list, from any digest, is the extension by the positions that hold it. -/
theorem chain_extend (H : D → R → D) (f : Nat → R) : ∀ (seen : List R) (start : Nat) (base : D),
    (∀ i r, seen[i]? = some r → f (start + i + 1) = r) →
    chain H base seen = extend H base f start seen.length
  | [], _, _, _ => rfl
  | r :: rest, start, base, holds => by
    have first : f (start + 1) = r := holds 0 r (by simp)
    have more := chain_extend H f rest (start + 1) (H base r) (by
      intro i x there
      have next := holds (i + 1) x (by simpa using there)
      rw [show start + 1 + i + 1 = start + (i + 1) + 1 by omega]
      exact next)
    show chain H (H base r) rest = extend H base f start (rest.length + 1)
    rw [more, ← first, extend_shift]

/-- The checkpoint names the chain of the history `f` at its cut, and the run hashed that chain. -/
structure Named (H : ChainHash D R) (d0 : D) (f : Nat → R) (c : Checkpoint D R) : Prop where
  digest : chainTo H d0 f c.through = c.chain
  hashed : Hashed H d0 f c.through

/-- The image `state` of `c`, and the folds that made it. The database was born with `init` at `origin`. -/
inductive Made (H : ChainHash D R) (d0 : D) (step : S → R → S) (f : Nat → R) (origin : Nat) (init : S) :
    Checkpoint D R → S → Prop
  | born (c : Checkpoint D R) (here : c.through = origin) (image : Agree c.root f origin) :
      Made H d0 step f origin init c init
  | fold {p c : Checkpoint D R} {parent state : S} {base : D} {seen : List R}
      (before : Made H d0 step f origin init p parent)
      (kept : Agree c.root p.root p.through)
      (above : ∀ i r, seen[i]? = some r → c.root (p.through + i + 1) = r)
      (consumed : Consumed H.step base step parent p.through seen state ⟨c.through, c.chain⟩)
      (walked : Walked H base c.root p.through seen.length)
      (named : Named H d0 f c) : Made H d0 step f origin init c state

/-- **One comparison is enough.** A fold that ends on the digest of the history opened on the digest of the
history, and took its records. -/
theorem opened_on (hash : ChainInjective H) {step : S → R → S} {f : Nat → R} {c : Checkpoint D R}
    {start : Nat} {base : D} {parent state : S} {seen : List R}
    (above : ∀ i r, seen[i]? = some r → c.root (start + i + 1) = r)
    (consumed : Consumed H.step base step parent start seen state ⟨c.through, c.chain⟩)
    (walked : Walked H base c.root start seen.length) (named : Named H d0 f c) :
    base = chainTo H d0 f start ∧ ∀ i, i < seen.length → c.root (start + i + 1) = f (start + i + 1) := by
  have position : start + seen.length = c.through := consumed.position
  have ends : chain H.step base seen = c.chain := consumed.digest
  have own := chain_extend H.step c.root seen start base above
  have logical := chainTo_eq_extend H.step d0 f start seen.length
  rw [position] at logical
  have logged : Walked H (chainTo H d0 f start) f start seen.length := by
    have whole := named.hashed.after start
    rw [show c.through - start = seen.length by omega] at whole
    exact whole
  have same : extend H base c.root start seen.length =
      extend H (chainTo H d0 f start) f start seen.length :=
    own.symm.trans (ends.trans (named.digest.symm.trans logical))
  exact extend_eq_records hash seen.length walked logged same

/-- **An image holds the history through its cut, and its state is the fold of it.** -/
theorem Made.exact (hash : ChainInjective H) {step : S → R → S} {f : Nat → R} {origin : Nat} {init state : S}
    {c : Checkpoint D R} (made : Made H d0 step f origin init c state) :
    Agree c.root f c.through ∧ origin ≤ c.through ∧
      state = (span f origin (c.through - origin)).foldl step init := by
  induction made with
  | born c here image =>
    refine ⟨?_, Nat.le_of_eq here.symm, ?_⟩
    · rw [here]
      exact image
    · rw [here, Nat.sub_self]
      rfl
  | @fold p c parent state base seen before kept above consumed walked named ih =>
    obtain ⟨below, started, folded⟩ := ih
    obtain ⟨_, records⟩ := opened_on hash above consumed walked named
    have position : p.through + seen.length = c.through := consumed.position
    have result : state = seen.foldl step parent := consumed.fold
    refine ⟨?_, by omega, ?_⟩
    · intro q positive low
      by_cases old : q ≤ p.through
      · exact (kept q positive old).trans (below q positive old)
      · have at_ := records (q - p.through - 1) (by omega)
        rw [show p.through + (q - p.through - 1) + 1 = q by omega] at at_
        exact at_
    · have taken : seen = span f p.through seen.length := by
        apply span_of
        intro i r there
        obtain ⟨low, _⟩ := List.getElem?_eq_some_iff.mp there
        exact (records i low).symm.trans (above i r there)
      have split := span_append f (p.through - origin) origin seen.length
      rw [show origin + (p.through - origin) = p.through by omega, ← taken,
        show p.through - origin + seen.length = c.through - origin by omega] at split
      rw [split, List.foldl_append, ← folded]
      exact result

/-- The digest of an image is the digest of its own records: IMAGES for this checkpoint. -/
theorem Made.folds (hash : ChainInjective H) {step : S → R → S} {f : Nat → R} {origin : Nat} {init state : S}
    {c : Checkpoint D R} (made : Made H d0 step f origin init c state) (named : Named H d0 f c) :
    ImageFolds H d0 c :=
  (chainTo_congr H d0 (made.exact hash).1).trans named.digest

/-- **`PresentedImage.Folded` with no premise about the image below.** Its field `below` is what the comparison
at the end of the fold decides. -/
theorem folded (hash : ChainInjective H) {step : S → R → S} {f : Nat → R} {origin : Nat}
    {init parent state : S} {p c : Checkpoint D R} {base : D} {seen : List R}
    (before : Made H d0 step f origin init p parent) (kept : Agree c.root p.root p.through)
    (above : ∀ i r, seen[i]? = some r → c.root (p.through + i + 1) = r)
    (consumed : Consumed H.step base step parent p.through seen state ⟨c.through, c.chain⟩)
    (walked : Walked H base c.root p.through seen.length) (named : Named H d0 f c) :
    PresentedImage.Folded H d0 step c p.through base parent state seen where
  below := (chainTo_congr H d0 (kept.trans (before.exact hash).1)).trans
    (opened_on hash above consumed walked named).1.symm
  above := above
  consumed := consumed

end

/-! ## What a checkpoint's evidence says of the history -/

section
variable {W R D X : Type} {H : ChainHash D R} {d0 : D}

/-- The evidence of `c` holds in `s`. This says nothing of the image: the records are those of the segment that
the evidence names. -/
def Certified (H : ChainHash D R) (d0 : D) (s : Sys Nat W R X) (c : Checkpoint D R) : Prop :=
  (Checkpoint.mk c.through c.chain (s.log c.evidence.segment) c.evidence).Verified H d0 s

theorem Certified.of_verified {s : Sys Nat W R X} {c : Checkpoint D R} (good : c.Verified H d0 s) :
    Certified H d0 s c := by
  obtain ⟨through, digest, root, evidence⟩ := c
  obtain ⟨_, says, _⟩ := good
  cases evidence with
  | sealed S =>
    obtain ⟨sr, there, cut, own⟩ := says
    exact ⟨own, ⟨sr, there, cut, own⟩, .inl (Agree.refl _ _)⟩
  | committed S batch =>
    obtain ⟨last, commit, names, attested, loss⟩ := says
    have ends : batch.last = through := last
    have own := attested.2.1
    rw [ends] at own
    exact ⟨own.symm.trans names, ⟨last, commit, names, attested, loss⟩, .inl (Agree.refl _ _)⟩

/-- What the evidence said in one state holds of the history in each later one. -/
theorem Certified.named (hash : ChainInjective H) {a s : Sys Nat W R X} (reach : Reachable H d0 a)
    (run : Steps H d0 a s) {c : Checkpoint D R} (good : Certified H d0 a c)
    (hashed : Hashed H d0 (a.log c.evidence.segment) c.through)
    (kept : ∀ S L, s.lost S = some L → c.through ≤ L.through) : Named H d0 (history s) c := by
  have still := verified_later hash reach run good kept
  have same : Agree (a.log c.evidence.segment) (history s) c.through :=
    (reachable_inv hash (run.reachable reach)).verified_agree hash still
  exact ⟨(chainTo_congr H d0 same).symm.trans good.1, hashed.congr same⟩

/-- The same between two instants of an execution. -/
theorem Certified.in_run (hash : ChainInjective H) {t : Execution W R X} {G : Nat → Ledger Nat R X}
    {e m : Nat} (b : Built H d0 t m G) (order : e ≤ m) {c : Checkpoint D R}
    (good : Certified H d0 (inRun t G e) c)
    (hashed : Hashed H d0 ((inRun t G e).log c.evidence.segment) c.through)
    (kept : ∀ S L, (inRun t G m).lost S = some L → c.through ≤ L.through) :
    Named H d0 (history (inRun t G m)) c :=
  good.named hash (b.reachable order) (b.between order (Nat.le_refl m)) hashed kept

/-! ## The durable writes -/

variable {S K : Type}

/-- The writes of one database up to a crash, as `CrashRecovery.Step` has them, against the history of the state
`s` in which the recovery runs. `root r c` says that the root `r` was written with the checkpoint `c`. The premise
`Faithful` of a put is gone: a root is put only with a checkpoint. -/
inductive Stored (s : Sys Nat W R X) (origin : Nat) (image : Image S K) (step : S → R → S) (init : S) (b : K)
    (root : K → Checkpoint D R → Prop) : Disk R K → Prop
  | born : Stored s origin image step init b root (Compose.CrashRecovery.birth R b)
  /-- A quorum acknowledged the next record. -/
  | append {d : Disk R K} {r : R} (before : Stored s origin image step init b root d)
      (next : history s (origin + d.acked.length + 1) = r)
      (covered : journalCovered s (origin + d.acked.length + 1)) :
      Stored s origin image step init b root { d with acked := d.acked ++ [r] }
  /-- A root object lands. A cut covers acknowledged records only. -/
  | put {d : Disk R K} {r : K} {c : Checkpoint D R} (before : Stored s origin image step init b root d)
      (staged : d.pending r) (rooted : root r c) (reached : c.through ≤ origin + d.acked.length) :
      Stored s origin image step init b root
        { d with listed := fun x => d.listed x ∨ x = r, whole := fun x => d.whole x ∨ x = r }
  /-- A register edit, a deletion or a trim. -/
  | other {d e : Disk R K} (before : Stored s origin image step init b root d)
      (one : Compose.CrashRecovery.Step True image step init d e) (same : e.acked = d.acked) :
      Stored s origin image step init b root e

/-- What is known of a root and its checkpoint. -/
structure Rooted (H : ChainHash D R) (d0 : D) (s : Sys Nat W R X) (origin : Nat) (image : Image S K)
    (step : S → R → S) (init : S) (r : K) (c : Checkpoint D R) : Prop where
  cut : origin + image.cut r = c.through
  made : Made H d0 step (history s) origin init c (image.state r)

/-- The writes are a run of `CrashRecovery`, and the acknowledged records are the history's. -/
theorem Stored.reach (hash : ChainInjective H) {s : Sys Nat W R X} {origin : Nat} {image : Image S K}
    {step : S → R → S} {init : S} {b : K} {root : K → Checkpoint D R → Prop} {d : Disk R K}
    (roots : ∀ r c, root r c → Rooted H d0 s origin image step init r c)
    (stored : Stored s origin image step init b root d) :
    Reach True image step init b d ∧ d.acked = span (history s) origin d.acked.length ∧
      (0 < d.acked.length → journalCovered s (origin + d.acked.length)) := by
  induction stored with
  | born => exact ⟨.born, rfl, fun no => absurd no (Nat.lt_irrefl 0)⟩
  | @append d r before next covered ih =>
    obtain ⟨reach, whole, _⟩ := ih
    refine ⟨.write reach (.append r), ?_, fun _ => ?_⟩
    · show d.acked ++ [r] = span (history s) origin (d.acked ++ [r]).length
      rw [List.length_append, List.length_singleton, span_append, ← whole]
      show d.acked ++ [r] = d.acked ++ [history s (origin + d.acked.length + 1)]
      rw [next]
    · show journalCovered s (origin + (d.acked ++ [r]).length)
      rw [List.length_append, List.length_singleton]
      exact covered
  | @put d r c before staged rooted reached ih =>
    obtain ⟨reach, whole, covered⟩ := ih
    obtain ⟨cut, made⟩ := roots r c rooted
    have low : image.cut r ≤ d.acked.length := by omega
    have state := (made.exact hash).2.2
    rw [show c.through - origin = image.cut r by omega,
      ← span_take (history s) (image.cut r) d.acked.length origin low, ← whole] at state
    exact ⟨.write reach (.put r staged ⟨low, state⟩), whole, covered⟩
  | other before one same ih =>
    obtain ⟨reach, whole, covered⟩ := ih
    refine ⟨.write reach one, ?_, ?_⟩
    · rw [same]
      exact whole
    · rw [same]
      exact covered

/-! ## The recovery -/

/-- Evidence carried into a scan or supplied by one page, including a
head-only answer. Position zero is the default when no head is saved. -/
def Observed (policy : _root_.Logkeeper.QuorumMeet.Policy) (t : Execution W R X)
    (G : Nat → Ledger Nat R X) (m : Nat) (c : CallsAt Nat Nat W R D X) (head : Nat) : Prop :=
  head = 0 ∨ ∃ i S, i ≤ m ∧ (runCalls t G m c).chained (inRun t G i) S ∧
    Bounded policy (runCalls t G m c) (inRun t G i) S head

theorem observed_page {t : Execution W R X} {c : CallsAt Nat Nat W R D X}
    {policy : _root_.Logkeeper.QuorumMeet.Policy} {G : Nat → Ledger Nat R X}
    {P E : Type} {opens : Nat → Nat → R → P → Prop} {i m : Nat}
    (order : i ≤ m) {p : PageRead D R P}
    (taken : PageTaken E policy H d0 (runCalls t G m c) opens (inRun t G i) p) :
    Observed policy t G m c p.cut.1 :=
  .inr ⟨i, p.S, order, taken.chained, taken.bound⟩

/-- A later, lower quorum answer cannot invalidate the promised head.
Transport the winning poll or recorded end to the end of this run. The
only exception to journal coverage is a declared loss below that head. -/
theorem observed_journal {t : Execution W R X} {c : CallsAt Nat Nat W R D X}
    {policy : _root_.Logkeeper.QuorumMeet.Policy} {G : Nat → Ledger Nat R X} {m : Nat}
    (performs : Performs policy H d0 t c) (back : Backed H d0 t c)
    (b : Built H d0 t m G) (inside : m ≤ t.length) (prior : Option Nat) (heads : List Nat)
    (initial : Observed policy t G m c (prior.getD 0))
    (each : ∀ h ∈ heads, Observed policy t G m c h) :
    let head := (heads.foldl (fun saved h => some (Log.Page.observedHead saved h)) prior).getD 0
    head ≤ (journal (inRun t G m)).head ∨
      ∃ S loss, (inRun t G m).lost S = some loss ∧
        (journal (inRun t G m)).head = loss.through ∧ loss.through < head := by
  intro head
  have winner : Observed policy t G m c head :=
    Log.Page.observed_witness heads prior _ initial each
  by_cases zero : head = 0
  · exact .inl (Nat.le_trans (Nat.le_of_eq zero) (Nat.zero_le _))
  obtain ⟨i, S, order, chained, bound⟩ := Or.resolve_left winner zero
  have ground := back.grounds (performs.native back) b inside
  have reach : Reachable H d0 (inRun t G m) := b.reachable (Nat.le_refl m)
  obtain ⟨⟨time, installed⟩, evidence⟩ := bound.retained ground (b.reachable order)
    (b.between order (Nat.le_refl m)) chained (Nat.pos_of_ne_zero zero)
  rcases evidence with committed | ⟨sr, sealedAt, low⟩
  · rcases journal_committed back.hash reach installed committed with covered | loss
    · exact .inl covered
    · exact .inr ⟨S, loss⟩
  · have inv := reachable_inv back.hash reach
    exact .inl ((journal_head_iff inv head).mpr (.inl
      (Nat.le_trans low (inv.history_agree sealedAt).2)))

/-- Instantiate the maximum law at a successful retained read. Each
nonempty reply names its own accepted page, possibly at a different
instant or in a different segment. An empty pass saves no promise. -/
theorem readPass_journal {t : Execution W R X} {c : CallsAt Nat Nat W R D X}
    {policy : _root_.Logkeeper.QuorumMeet.Policy} {G : Nat → Ledger Nat R X} {m : Nat}
    (performs : Performs policy H d0 t c) (back : Backed H d0 t c)
    (b : Built H d0 t m G) (inside : m ≤ t.length)
    {P E : Type} {opens : Nat → Nat → R → P → Prop}
    {log : List R} {pages : List (Recovery.Tail.Reply log)}
    {limit bound prior last : Nat} {seen : Option Nat}
    (read : Recovery.Tail.readPass limit bound prior none pages = some (last, seen))
    (source : ∀ reply ∈ pages, ∃ (i : Nat) (p : PageRead D R P), i ≤ m ∧
      PageTaken E policy H d0 (runCalls t G m c) opens (inRun t G i) p ∧ reply.view.head = p.cut.1) :
    seen.getD 0 ≤ (journal (inRun t G m)).head ∨
      ∃ S loss, (inRun t G m).lost S = some loss ∧
        (journal (inRun t G m)).head = loss.through ∧ loss.through < seen.getD 0 := by
  rw [Recovery.Tail.readPass_observed read]
  refine observed_journal performs back b inside none (pages.map (fun p => p.view.head))
    (.inl rfl) ?_
  intro h member
  obtain ⟨reply, delivered, rfl⟩ := List.mem_map.mp member
  obtain ⟨i, p, order, taken, same⟩ := source reply delivered
  rw [same]
  exact observed_page order taken

/-- How the recovering writer got the record `r` at position `at_`: from a verified page. `m` is an instant at or
after the read. The page type names the digests `D` and the opened records `P`. -/
inductive FromLog (D P : Type) (state : Nat → Sys Nat W R X) (m at_ : Nat) (r : R) : Prop
  | page (i : Nat) (order : i ≤ m) (p : PageRead D R P) (row : Nat) (plain : Nat → Nat → P)
      (real : Authentic plain (state i) (state m) p row) (place : p.first.1 + row = at_)
      (same : (p.rows.get row).2 = r) (kept : ∀ L, (state m).lost p.S = some L → at_ ≤ L.through)

/-- The record is the history's. -/
theorem FromLog.held {P : Type} {state : Nat → Sys Nat W R X} {m at_ : Nat} {r : R}
    (got : FromLog D P state m at_ r) : history (state m) at_ = r := by
  cases got with
  | page i order p row plain real place same kept =>
    have here := real.history (by
      intro L lost
      rw [place]
      exact kept L lost)
    rw [place] at here
    exact here.trans same

/-- **A page that a reader took and checked gives each of its rows this way**, in the run that the calls make. What
the writer signed and sealed is derived from its appends. -/
theorem from_page {t : Execution W R X} {c : CallsAt Nat Nat W R D X} {policy : _root_.Logkeeper.QuorumMeet.Policy}
    {G : Nat → Ledger Nat R X} {P E : Type} {opens : Nat → Nat → R → P → Prop} {content : Nat → Nat → P} {i m : Nat}
    (performs : Performs policy H d0 t c) (back : Backed H d0 t c) (b : Built H d0 t m G) (inside : m ≤ t.length)
    (cipher : Cipher t c m opens content)
    (lines : ∀ j S batch, c.signsBatch j S batch → Signs H d0 (t.state j) S batch) (order : i ≤ m)
    {p : PageRead D R P} (taken : PageTaken E policy H d0 (runCalls t G m c) opens (inRun t G i) p) {row : Nat}
    (within : row < p.rows.len)
    (kept : ∀ L, (inRun t G m).lost p.S = some L → p.first.1 + row ≤ L.through) :
    FromLog D P (inRun t G) m (p.first.1 + row) (p.rows.get row).2 :=
  .page i order p row (plainOf t c m content)
    (page_read performs back b inside cipher lines order (Nat.le_refl m) taken within).1 rfl rfl kept

/-- What a recovery leaves. `s` is the state in which it ends. -/
structure Recovered (s : Sys Nat W R X) (origin : Nat) (image : Image S K) (step : S → R → S) (init : S)
    (d : Disk R K) (r : K) (later : List R) : Prop where
  /-- Every file of the root is there. -/
  whole : d.whole r
  /-- The log was not trimmed above the cut. -/
  floor : d.floor ≤ image.cut r
  /-- It folded exactly the records above the cut. -/
  replayed : later = span (history s) (origin + image.cut r) later.length
  /-- It stands on the fold of the history. -/
  state : later.foldl step (image.state r) =
    (span (history s) origin (s.frontier - origin)).foldl step init
  /-- The acknowledged records are the first ones of that history. -/
  acknowledged : d.acked = (span (history s) origin (s.frontier - origin)).take d.acked.length
  /-- Each durable record since the birth was folded at its position. -/
  durable : ∀ p x, origin < p → Durable s p x →
    (span (history s) origin (s.frontier - origin))[p - origin - 1]? = some x

/-- A writer that has appended nothing has every covered position below its segment. -/
theorem covered_below {s : Sys Nat W R X} (inv : Inv s) {T : Nat} (hot : s.head = .hot T)
    (unused : ∀ g, s.gen T = some g → s.wlen T + 1 = g.base) {p : Nat} (covered : journalCovered s p) :
    p ≤ s.frontier := by
  have ok := inv.head_ok
  unfold HeadOk at ok
  rw [hot] at ok
  obtain ⟨-, -, ⟨g, gen, base⟩, -⟩ := ok
  have start := unused g gen
  have durable : Durable s p (history s p) := ⟨covered, rfl⟩
  have held := (durable.held inv hot).1
  omega

/-- A new writer stands on the whole history, whichever root `r` it opened. -/
structure Stands (s : Sys Nat W R X) (origin : Nat) (image : Image S K) (step : S → R → S) (init : S)
    (d : Disk R K) (r : K) (later : List R) : Prop where
  /-- It folded exactly the records above the cut. -/
  replayed : later = span (history s) (origin + image.cut r) later.length
  /-- It stands on the fold of the history. -/
  state : later.foldl step (image.state r) =
    (span (history s) origin (s.frontier - origin)).foldl step init
  /-- The acknowledged records are the first ones of that history. -/
  acknowledged : d.acked = (span (history s) origin (s.frontier - origin)).take d.acked.length
  /-- Each durable record since the birth was folded at its position. -/
  durable : ∀ p x, origin < p → Durable s p x →
    (span (history s) origin (s.frontier - origin))[p - origin - 1]? = some x

/-- A root that holds the fold through its cut, and every record above it, give the whole history. -/
theorem stands_of_faithful (hash : ChainInjective H) {t : Execution W R X} {G : Nat → Ledger Nat R X} {m : Nat}
    (b : Built H d0 t m G) (P : Type)
    {origin : Nat} {image : Image S K} {step : S → R → S} {init : S} {d : Disk R K}
    (acked : d.acked = span (history (inRun t G m)) origin d.acked.length)
    (covered : 0 < d.acked.length → journalCovered (inRun t G m) (origin + d.acked.length))
    {T : Nat} (hot : (inRun t G m).head = .hot T)
    (unused : ∀ g, (inRun t G m).gen T = some g → (inRun t G m).wlen T + 1 = g.base)
    {r : K} {later : List R} (faithful : Compose.CrashRecovery.Faithful image step init d.acked r)
    (read : ∀ i x, later[i]? = some x → FromLog D P (inRun t G) m (origin + image.cut r + i + 1) x)
    (ends : origin + image.cut r + later.length = (inRun t G m).frontier) :
    Stands (inRun t G m) origin image step init d r later := by
  have inv := reachable_inv hash (b.reachable (Nat.le_refl m))
  obtain ⟨low, state⟩ := faithful
  have replayed : later = span (history (inRun t G m)) (origin + image.cut r) later.length := by
    apply span_of
    intro i x there
    exact (read i x there).held
  have reached : origin + d.acked.length ≤ (inRun t G m).frontier := by
    by_cases none : d.acked.length = 0
    · omega
    · exact covered_below inv hot unused (covered (by omega))
  have prefixed : (span (history (inRun t G m)) origin ((inRun t G m).frontier - origin)).take
      d.acked.length = span (history (inRun t G m)) origin d.acked.length :=
    span_take (history (inRun t G m)) d.acked.length _ origin (by omega)
  refine ⟨replayed, ?_, acked.trans prefixed.symm, ?_⟩
  · have split := span_append (history (inRun t G m)) (image.cut r) origin later.length
    rw [← replayed, show image.cut r + later.length = (inRun t G m).frontier - origin by omega] at split
    rw [acked, span_take (history (inRun t G m)) (image.cut r) d.acked.length origin low] at state
    rw [split, List.foldl_append, ← state]
  · intro p x above durable
    have high : p ≤ (inRun t G m).frontier := covered_below inv hot unused durable.covered
    have held := span_holds (history (inRun t G m)) ((inRun t G m).frontier - origin) origin (p - origin - 1)
      (by omega)
    rw [show origin + (p - origin - 1) + 1 = p by omega, durable.record] at held
    exact held

/-- **Recovery after any crash.** `d` is what was durable when the writer stopped. The recovery ends at instant
`m`, on its own segment `T`. -/
theorem recovered_state (hash : ChainInjective H) {t : Execution W R X} {G : Nat → Ledger Nat R X} {m : Nat}
    (b : Built H d0 t m G) (P : Type)
    {origin : Nat} {image : Image S K} {step : S → R → S} {init : S} {birthRoot : K}
    (first : image.cut birthRoot = 0) (empty : image.state birthRoot = init)
    {root : K → Checkpoint D R → Prop}
    (roots : ∀ r p, root r p → Rooted H d0 (inRun t G m) origin image step init r p)
    {d : Disk R K} (stored : Stored (inRun t G m) origin image step init birthRoot root d)
    {T : Nat} (hot : (inRun t G m).head = .hot T)
    (unused : ∀ g, (inRun t G m).gen T = some g → (inRun t G m).wlen T + 1 = g.base) :
    (∃ r, Base image d r) ∧ ∀ r later, Base image d r →
      (∀ i x, later[i]? = some x → FromLog D P (inRun t G) m (origin + image.cut r + i + 1) x) →
      origin + image.cut r + later.length = (inRun t G m).frontier →
      Recovered (inRun t G m) origin image step init d r later := by
  obtain ⟨reach, acked, covered⟩ := stored.reach hash roots
  have safe := crash_anywhere first empty reach
  refine ⟨safe.1, ?_⟩
  intro r later base read ends
  obtain ⟨whole, floor, _⟩ := safe.2 r base
  have stands := stands_of_faithful hash b P acked covered hot unused
    ((reach_inv first empty reach).faithful r base.listed) read ends
  exact ⟨whole, floor, stands.replayed, stands.state, stands.acknowledged, stands.durable⟩

end

/-! ## `ends` is needed -/

namespace Control

def keep (state : List Bool) (record : Bool) : List Bool := state ++ [record]

/-- A recovery that stops before the end that the seal recorded stands on another state. The log holds two
records and the recovery folded one. -/
theorem a_short_replay_loses_a_write :
    [true] = span (fun _ => true) 0 1 ∧
      [true].foldl keep [] ≠ (span (fun _ => true) 0 2).foldl keep [] :=
  ⟨rfl, by decide⟩

end Control

#print axioms opened_on
#print axioms Made.exact
#print axioms Made.folds
#print axioms folded
#print axioms Certified.named
#print axioms Stored.reach
#print axioms from_page
#print axioms stands_of_faithful
#print axioms recovered_state
#print axioms Control.a_short_replay_loses_a_write

end RTDB.System.RecoveredState
