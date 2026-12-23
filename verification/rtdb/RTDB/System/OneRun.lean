import Logkeeper.OwedCalls
import RTDB.System.LogCalls
import RTDB.System.OneDecision
import RTDB.System.RecoveredState

set_option autoImplicit false

/-!
# One run, with what RTDB promises of it

`one_run` composes the laws of the commit path over one native execution. The same history carries all of them:

* the epochs that the heads record (`Holds.line`), what a won replacement keeps (`Holds.replaced`) and that a
  replaced writer commits nothing more (`Holds.refused`);
* an acknowledged record stands at its position, and its slot is decided there alone (`Holds.committed`,
  `Holds.once`);
* after any crash the recovered state is the fold of that history, and it holds each record that was
  acknowledged before (`Holds.recovered`, `Holds.survives`);
* a retry key whose bound was reached stays refused after each later recovery (`Holds.lapsed`).

## The images are derived, by induction over the run

`Backed.images` says that the image of each checkpoint that RTDB presents folds to its digest. The earlier theorems
take it as a premise, and `RecoveredState.Made.folds` also derives it. Read without an order, that is a circle: the
run needs the images, and an image is judged against the history of the run.

`CallsAt.presented` has no instant, so the order was in no statement. Here `shown j p` says that RTDB had made `p` by
instant `j`, and `InOrder.early` says that an event uses only checkpoints that were shown by its own instant.
`InOrder.up_to` is then the induction. Let the first `n` events follow their rules. They build a run up to `n`. Each
checkpoint shown by `n` was judged against the history of that run, so its image folds (`Evidence.folds`). Those are
the only images that event `n` uses, so it follows its rule too. `InOrder.backed` gives the premise that the earlier
theorems take, for the whole execution.

What a checkpoint's evidence says needs no image (`Certificate.named`): it is judged with the calls that present
nothing.

`held` has a second source. `Logkeeper.OwedCalls.Owed` lists the smaller facts behind `answers` and `code`, and
`InOrder.of_owed` gives `InOrder` from them. Nothing builds an `Owed` for a real process yet.

## The premises

| Premise | Owner | What supplies it |
| --- | --- | --- |
| `Performed.hands` | RTDB, log | Each event comes from one of the calls of `LogCalls.Call`. The source rule `log-calls` binds the list. |
| `Performed.events`, `Held.messages`, `answers`, `code`, and `Folded`, `Given`, `Computed` of `Holds.replaced` | Logkeeper | What its operations do, what a signature says, and what its code computed. One holder of a segment's key is among them. PUBLISHED, which is `worker` and `appliedFirst` of `Computed`, follows from `ReadCalls.published_fields` for a member whose commit worker made only its own moves. |
| `Held.homes`, `store`, `Storage` | Deployment | A linearizable register and key home, disks that keep what they synced, and no other principal that writes them. |
| `Held.hash`, `keyInj` | Cryptography | No collision among the inputs that this execution hashed, and one key for each writer. |
| `InOrder.known`, `early` | RTDB, log and recovery | A call takes its checkpoint as an argument. A park and a restore are bound by type: every sender of a park takes a `ParkedRoot`, which holds a `ComparedEnd`, and only the comparison of a fence with an image and the comparison of a restore record with its seal make that end. The writer's `CutRoot`, which only `cut_root` makes, is the one source of a `ParkedRoot`. A declared loss is bound by the type `Continued`, made by the comparison with its successor's birth. The source rule `checkpoint-made` binds how those values are made and which image is compared, and that no other code builds the seal of a park. It alone binds a roll, which takes only the newest published root of its segment. Its Logkeeper part says that a checkpoint is fetched from the store before a fence, a drop or an `End`. A drop's basis is bound by `restorable-floor`. A rule matches text. That the text means `shown` is a reading. |
| `Evidence.grown` | RTDB, recovery | The folds behind an image, each with the comparison at its end (`ImageChain.Consumed`, link area `image_end`). |
| `Certificate` | Logkeeper | `confirm` found the evidence, and the writer hashed its log as it signed it. |
| `Birth` | RTDB, forks | An empty database is born at 0. A child is born from the image of its parent, whose records the ghost segment of `DeclaredLoss.Image` holds. |
| `Evidence.kept`, the `lost` premises of `Holds.committed` and `Holds.once`, `Available` | Operator | A declared loss kept these positions, and enough members are there. Without a loss the first three hold of themselves. |
| `Counted`, `records` | RTDB, log | Each head write takes the next version, and `sealed_epoch` chose the epoch. Verus and the link area `seat_ownership` for the choice. |
| `Shown` of `Holds.refused` | Store | A read of the register returns an object that it held. |
| `judges` | RTDB, transactions | Each decision was staged right after a lookup that found nothing. Verus `decided_once` for the lookup. That staging follows it is a type: a decision that appends takes a `Vacant`, which only a lookup of its own view makes, and `prepare` compares it with the slot of the record. The source rule `decision-lookup` binds how `Vacant` is made and the two moves of a decision to a later position. That the lookup's answer is the one the model names is read from the code. Inherited records are the parent's. |
| `Acknowledged` | Logkeeper | `CallReceipts.commit_of_call` takes it from one `VerifiedAppend`. |
| `rises` of `Holds.lapsed` | RTDB, transactions | No record lowers the bound of a head: `HeadWitness::witness` keeps the larger one. `OneDecision.take_rises` has it for the head of `OpenedHead`. |
| The premises of `Holds.recovered` | RTDB, recovery | `DurableWrites.recovered_from_writes` takes the writes of the disk at their own instants in the place of `Stored`. As `RecoveredState` says of `Base`, `FromLog`, `hot`, `unused` and `ends`. Its `Rooted` is derived here: a root is a checkpoint that a fold of this run made, and `image.state` is what its files decode to. |

`Holds.lapsed` has no premise about the retry floor of a root. The state that `Holds.recovered` gives is the exact fold,
and the bound is a part of it. A root that keeps a lower floor than its merges reclaimed under opens nowhere, and
`OneDecision.checked_root_remembers` says what that check gives without the exact fold: no reclaimed key looks absent.

## What this does not cover

* The order of the public reads around a private restore (`LogCalls`), and that Control binds a key to one anchor
  (`CommitStep`).
* That a deployed node makes only these calls. `Performed` is a premise about the execution, and no theorem refines
  the code to it.
* An execution longer than the example. `OneRunWitness` gives one that meets all premises at once, with a roll, a lost
  reply, a replacement, a reclaim, a lost store and a recovery.

Lean was not run on this file.
-/

namespace RTDB.System.OneRun

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.NativeRun (Native NativeTo Built Ledger Rule run_to matched)
open _root_.Logkeeper.NativeMoves (Act Backed BackedTo CodeAt Messages Answers Homes OwnCode runCalls shown_in_run)
open _root_.Logkeeper.ReplacedWriter (CallsAt ShownAt Judged Vote Setting Places Given Computed Storage
  Available ImageFolds inRun)
open RTDB.Log.Logkeeper (Timeline)
open RTDB.Log.RecordedEpochs (Recorded)
open Compose.CrashRecovery (Image Disk Base)
open Compose.ImageChain (Consumed)
open CommitStep (Judges Answered Acknowledged durable_in_run commit_step)
open LogCalls (Performed Operation Counted opens)
open OneDecision (DecidedAt one_decision_in_run lapsed_in_run)
open RTDB.Core.DecidedOnce (Reached Covers)
open RecoveredState (Named Made Certified Stored FromLog Recovered span recovered_state)
open WriterReplacement (Execution Replaced)

variable {W R D X St : Type} {H : ChainHash D R} {d0 : D}

/-! ## The calls, with fewer checkpoints -/

/-- The same calls, of which only the checkpoints in `good` were presented. -/
abbrev present (c : CallsAt Nat Nat W R D X) (good : Checkpoint D R → Prop) : CallsAt Nat Nat W R D X :=
  { c with presented := good }

/-- `Backed` without its premise about images. -/
structure Held (H : ChainHash D R) (d0 : D) (t : Execution W R X) (c : CallsAt Nat Nat W R D X) : Prop where
  hash : ChainInjective H
  messages : Messages H d0 t c
  answers : Answers t c
  homes : Homes t c
  store : ∀ i k S, c.runs i k S → (t.state i).gone k S = false
  code : OwnCode H d0 t c

/-- `Held`, with nothing said of what the code signs, offers and walks after instant `n`. -/
structure HeldTo (H : ChainHash D R) (d0 : D) (t : Execution W R X) (c : CallsAt Nat Nat W R D X) (n : Nat) : Prop where
  hash : ChainInjective H
  messages : Messages H d0 t c
  answers : Answers t c
  homes : Homes t c
  store : ∀ i k S, c.runs i k S → (t.state i).gone k S = false
  code : ∀ i, i ≤ n → CodeAt H d0 t c i

section
variable {t : Execution W R X} {c : CallsAt Nat Nat W R D X} {G : Nat → Ledger Nat R X} {n m : Nat}
  {policy : _root_.Logkeeper.QuorumMeet.Policy}

/-- What `confirm` finds does not depend on what is presented. -/
theorem shown_same {good : Checkpoint D R → Prop} {i : Nat} {s : Sys Nat W R X} {p : Checkpoint D R}
    (found : ShownAt c i s p) : ShownAt (present c good) i s p := by
  cases found with
  | walked S kind entries read names => exact .walked S kind entries read names
  | signed S batch kind last commit chain attested loss =>
    exact .signed S batch kind last commit chain attested loss

/-- The premises hold of fewer checkpoints, whose images are known. -/
theorem HeldTo.backed (held : HeldTo H d0 t c n) {good : Checkpoint D R → Prop} (part : ∀ p, good p → c.presented p)
    (images : ∀ p, good p → ImageFolds H d0 p) : BackedTo H d0 t (present c good) n where
  hash := held.hash
  messages := {
    named := held.messages.named
    packet := held.messages.packet
    batch := held.messages.batch
    compared := held.messages.compared
    image := fun i j p shown name => held.messages.image i j p (part p shown) name }
  answers := {
    fence := held.answers.fence
    holder := held.answers.holder
    reply := held.answers.reply
    vote := held.answers.vote
    begun := held.answers.begun }
  homes := {
    head := held.homes.head
    elected := held.homes.elected
    putKey := held.homes.putKey
    keyed := held.homes.keyed
    expects := held.homes.expects
    keyGone := held.homes.keyGone
    segment := held.homes.segment
    key := held.homes.key
    round := held.homes.round }
  store := held.store
  code := fun i low => {
    signs := (held.code i low).signs
    signsBatch := (held.code i low).signsBatch
    released := (held.code i low).released
    offered := (held.code i low).offered
    recorded := (held.code i low).recorded
    carried := (held.code i low).carried
    chained := (held.code i low).chained
    confirmed := fun j p name =>
      ⟨((held.code i low).confirmed j p name).1, shown_same ((held.code i low).confirmed j p name).2⟩ }
  images := images

theorem Held.to (held : Held H d0 t c) (n : Nat) : HeldTo H d0 t c n :=
  ⟨held.hash, held.messages, held.answers, held.homes, held.store, fun i _ => held.code.on i⟩

theorem HeldTo.less (held : HeldTo H d0 t c n) (low : m ≤ n) : HeldTo H d0 t c m :=
  ⟨held.hash, held.messages, held.answers, held.homes, held.store, fun i inside => held.code i (Nat.le_trans inside low)⟩

/-- A run up to `m` is a run up to each earlier instant. -/
theorem built_to (b : Built H d0 t m G) (order : n ≤ m) : Built H d0 t n G :=
  ⟨b.first, fun i low => b.steps i (by omega), fun i low => b.closed i (by omega),
    fun i low => b.fits i (by omega), fun i low => b.booked i (by omega)⟩

/-- A loss in the run is a loss of the execution, at the same durable point. -/
theorem loss_in_run (b : Built H d0 t m G) (order : n ≤ m) {through : Nat}
    (kept : ∀ S L, (t.state n).lost S = some L → through ≤ L.through) :
    ∀ S L, (inRun t G n).lost S = some L → through ≤ L.through := by
  intro S L lost
  obtain ⟨L', was, equal⟩ := matched ((b.fits n order).lost S) lost
  have same : L'.through = L.through := congrArg Prod.fst equal
  rw [← same]
  exact kept S L' was

/-- A database whose head is open has declared no loss. -/
theorem open_is_unlost (hash : ChainInjective H) (b : Built H d0 t m G) (order : n ≤ m) {T : Nat}
    (hot : (t.state n).head = .hot T) : ∀ S L, (t.state n).lost S = some L → False := by
  intro S L lost
  obtain ⟨L', was, _⟩ := matched ((b.fits n order).lost S).symm lost
  have final : (inRun t G n).head = .done := ((reachable_inv hash (b.reachable order)).lost_ok S L' was).1
  have clash : (Head.hot T : Head R) = .done := hot.symm.trans final
  cases clash

/-! ## The evidence of one checkpoint -/

/-- By instant `j`, `confirm` had found the evidence of `p`, and the log that it names was hashed. This says nothing of
the image. -/
def Certificate (H : ChainHash D R) (d0 : D) (t : Execution W R X) (c : CallsAt Nat Nat W R D X) (j : Nat)
    (p : Checkpoint D R) : Prop :=
  ∃ i, i ≤ j ∧ ShownAt c i (t.state i) p ∧ Hashed H d0 ((t.state i).log p.evidence.segment) p.through

theorem certified_of_judged {s : Sys Nat W R X} {p : Checkpoint D R} (judged : Judged H d0 s p) :
    Certified H d0 s p := by
  obtain ⟨through, digest, root, evidence⟩ := p
  cases evidence with
  | sealed S =>
    obtain ⟨sr, there, cut, own⟩ := judged
    exact ⟨own, ⟨sr, there, cut, own⟩, .inl (Agree.refl _ _)⟩
  | committed S batch =>
    obtain ⟨last, commit, names, attested, loss⟩ := judged
    have ends : batch.last = through := last
    have own := attested.2.1
    rw [ends] at own
    exact ⟨own.symm.trans names, ⟨last, commit, names, attested, loss⟩, .inl (Agree.refl _ _)⟩

/-- A checkpoint with a certificate names the chain of the history at each later instant. -/
theorem Certificate.named (held : HeldTo H d0 t c m) {far j : Nat} (native : NativeTo H d0 t far)
    (b : Built H d0 t m G) (inside : m ≤ far) (order : j ≤ m) {p : Checkpoint D R}
    (certificate : Certificate H d0 t c j p)
    (kept : ∀ S L, (t.state m).lost S = some L → p.through ≤ L.through) :
    Named H d0 (history (inRun t G m)) p := by
  obtain ⟨i, early, found, hashed⟩ := certificate
  have low : i ≤ m := Nat.le_trans early order
  have none_shown : BackedTo H d0 t (present c fun _ => False) m :=
    held.backed (fun _ no => False.elim no) (fun _ no => False.elim no)
  have ground := none_shown.grounds native b inside
  have judged : Judged H d0 (inRun t G i) p :=
    _root_.Logkeeper.ReplacedWriter.Shown.judged ground
      (shown_in_run (c := present c fun _ => False) low (b.fits i low) (shown_same found))
  exact Certified.in_run held.hash b low (certified_of_judged judged) hashed
    (loss_in_run b (Nat.le_refl m) kept)

/-- The records that the database was born with, through `origin`. A database born from an image has the ghost segment
of its ancestors, sealed there. -/
def Birth (t : Execution W R X) (origin : Nat) (root : Nat → R) : Prop :=
  origin = 0 ∨ ∃ P sr, (t.state 0).sealed P = some sr ∧ sr.E = origin ∧ Agree ((t.state 0).log P) root origin

/-- Each later history begins with them. -/
theorem Birth.holds (hash : ChainInjective H) (b : Built H d0 t m G) {origin : Nat} {root : Nat → R}
    (birth : Birth t origin root) : Agree root (history (inRun t G m)) origin := by
  rcases birth with empty | ⟨P, sr, there, cut, agrees⟩
  · intro p positive low
    exact absurd low (by omega)
  · have start := Nat.zero_le m
    obtain ⟨sr', found, same⟩ := (b.fits 0 start).is_sealed there
    have ends : sr'.E = origin := same.trans cut
    have from_ : Agree ((inRun t G 0).log P) root sr'.E := by
      rw [ends]
      exact agrees
    obtain ⟨_, kept, still⟩ := (b.between start (Nat.le_refl m)).keeps_birth hash (b.reachable start) found from_
    have whole := ((reachable_inv hash (b.reachable (Nat.le_refl m))).history_agree kept).1
    rw [ends] at still whole
    exact (whole.trans still).symm

/-- The folds behind an image, as they stood at instant `j`. This is `RecoveredState.Made` with the evidence that each
fold was compared with, in the place of the history. -/
inductive Grown (H : ChainHash D R) (d0 : D) (t : Execution W R X) (c : CallsAt Nat Nat W R D X)
    (step : St → R → St) (origin : Nat) (init : St) (j : Nat) : Checkpoint D R → St → Prop
  | born (p : Checkpoint D R) (here : p.through = origin) (birth : Birth t origin p.root) :
      Grown H d0 t c step origin init j p init
  | fold {p q : Checkpoint D R} {parent state : St} {base : D} {seen : List R}
      (before : Grown H d0 t c step origin init j p parent)
      (kept : Agree q.root p.root p.through)
      (above : ∀ i r, seen[i]? = some r → q.root (p.through + i + 1) = r)
      (consumed : Consumed H.step base step parent p.through seen state ⟨q.through, q.chain⟩)
      (walked : Walked H base q.root p.through seen.length)
      (certificate : Certificate H d0 t c j q) : Grown H d0 t c step origin init j q state

variable {step : St → R → St} {origin : Nat} {init : St}

/-- The folds are folds of the history. -/
theorem Grown.made (held : HeldTo H d0 t c m) {far j : Nat} (native : NativeTo H d0 t far)
    (b : Built H d0 t m G) (inside : m ≤ far) (order : j ≤ m) {p : Checkpoint D R} {state : St}
    (grown : Grown H d0 t c step origin init j p state) :
    (∀ S L, (t.state m).lost S = some L → p.through ≤ L.through) →
      Made H d0 step (history (inRun t G m)) origin init p state := by
  induction grown with
  | born p here birth =>
    intro _
    exact .born p here (birth.holds held.hash b)
  | @fold p q parent state base seen before kept above consumed walked certificate ih =>
    intro loss
    have position : p.through + seen.length = q.through := consumed.position
    have low : p.through ≤ q.through := by omega
    exact .fold (ih fun S L lost => Nat.le_trans low (loss S L lost)) kept above consumed walked
      (certificate.named held native b inside order loss)

/-- What RTDB has for a checkpoint when it first shows it, at instant `j`. -/
structure Evidence (H : ChainHash D R) (d0 : D) (t : Execution W R X) (c : CallsAt Nat Nat W R D X)
    (step : St → R → St) (origin : Nat) (init : St) (j : Nat) (p : Checkpoint D R) : Prop where
  grown : ∃ state, Grown H d0 t c step origin init j p state
  certificate : Certificate H d0 t c j p
  kept : ∀ S L, (t.state j).lost S = some L → p.through ≤ L.through

/-- Its image folds to its digest, as soon as the events before `j` follow their rules. -/
theorem Evidence.folds {far j : Nat} (held : HeldTo H d0 t c j) (native : NativeTo H d0 t far) (inside : j ≤ far)
    {p : Checkpoint D R} (evidence : Evidence H d0 t c step origin init j p) : ImageFolds H d0 p := by
  obtain ⟨G, b⟩ := run_to native held.hash j inside
  obtain ⟨state, grown⟩ := evidence.grown
  have same := Nat.le_refl j
  exact (grown.made held native b inside same evidence.kept).folds held.hash
    (evidence.certificate.named held native b inside same evidence.kept)

end

/-! ## The induction -/

/-- The checkpoints that RTDB had shown by instant `n`. -/
def By (c : CallsAt Nat Nat W R D X) (shown : Nat → Checkpoint D R → Prop) (n : Nat) (p : Checkpoint D R) : Prop :=
  c.presented p ∧ ∃ j, j ≤ n ∧ shown j p

/-- An execution whose calls use a checkpoint only after it was made. No field says that an image folds. -/
structure InOrder (policy : _root_.Logkeeper.QuorumMeet.Policy) (H : ChainHash D R) (d0 : D) (t : Execution W R X)
    (c : CallsAt Nat Nat W R D X) (Produces : Operation → Nat → Prop) (step : St → R → St) (origin : Nat)
    (init : St) (shown : Nat → Checkpoint D R → Prop) : Prop where
  performed : Performed policy H d0 t c Produces
  held : Held H d0 t c
  /-- Each checkpoint of the calls was shown at some instant. -/
  known : ∀ p, c.presented p → ∃ j, j ≤ t.length ∧ shown j p
  /-- What event `n` checked, it checked with checkpoints that were shown by then. -/
  early : ∀ n, n < t.length → Act policy H d0 t c n → Act policy H d0 t (present c (By c shown n)) n
  evidence : ∀ j p, j ≤ t.length → shown j p → Evidence H d0 t c step origin init j p

section
variable {policy : _root_.Logkeeper.QuorumMeet.Policy} {t : Execution W R X} {c : CallsAt Nat Nat W R D X}
  {Produces : Operation → Nat → Prop} {step : St → R → St} {origin : Nat} {init : St}
  {shown : Nat → Checkpoint D R → Prop}

/-- **The induction.** Each event follows its rule, because the images that it uses were judged against the run that
the events before it build. `held` may use the same run, so what Logkeeper's code owes for the calls of an instant can be
derived from the events before it. -/
theorem in_order (performed : Performed policy H d0 t c Produces) (_hash : ChainInjective H)
    (held : ∀ n, n ≤ t.length → NativeTo H d0 t n → HeldTo H d0 t c n)
    (early : ∀ n, n < t.length → Act policy H d0 t c n → Act policy H d0 t (present c (By c shown n)) n)
    (evidence : ∀ j p, j ≤ t.length → shown j p → Evidence H d0 t c step origin init j p) :
    ∀ n, n ≤ t.length → NativeTo H d0 t n :=
  _root_.Logkeeper.NativeMoves.native_of performed.start performed.quiet fun n inside native => by
    have here := held n (Nat.le_of_lt inside) native
    have back : BackedTo H d0 t (present c (By c shown n)) n :=
      here.backed (fun _ by_n => by_n.1) (fun p by_n => by
        obtain ⟨_, j, before, seen⟩ := by_n
        exact (evidence j p (by omega) seen).folds (here.less before) native before)
    exact _root_.Logkeeper.NativeMoves.rule_of_act back native (performed.quiet (n + 1)) (performed.silent n)
      (performed.silent (n + 1)) (early n inside (performed.performs.act n inside))

theorem InOrder.up_to (o : InOrder policy H d0 t c Produces step origin init shown) :
    ∀ n, n ≤ t.length → NativeTo H d0 t n :=
  in_order o.performed o.held.hash (fun n _ _ => o.held.to n) o.early o.evidence

/-- **What Logkeeper owes, as the smaller facts of `OwedCalls.Owed`, gives `held`.** `past` is empty if no call is later
than the execution. -/
theorem InOrder.of_owed {x : _root_.Logkeeper.CountedAnswers.Streams Nat} {verified : Nat → Nat → Vote Nat → Prop}
    {before : Nat → Option Nat} (owed : _root_.Logkeeper.OwedCalls.Owed policy H d0 t c x verified before)
    (past : ∀ n, t.length < n → CodeAt H d0 t c n) (performed : Performed policy H d0 t c Produces)
    (known : ∀ p, c.presented p → ∃ j, j ≤ t.length ∧ shown j p)
    (early : ∀ n, n < t.length → Act policy H d0 t c n → Act policy H d0 t (present c (By c shown n)) n)
    (evidence : ∀ j p, j ≤ t.length → shown j p → Evidence H d0 t c step origin init j p) :
    InOrder policy H d0 t c Produces step origin init shown where
  performed := performed
  held := ⟨owed.hash, owed.messages, owed.answers, owed.homes, owed.store,
    owed.code (in_order performed owed.hash
      (fun _ inside native => ⟨owed.hash, owed.messages, owed.answers, owed.homes, owed.store, owed.code_to inside native⟩)
      early evidence t.length (Nat.le_refl _)) past⟩
  known := known
  early := early
  evidence := evidence

theorem InOrder.native (o : InOrder policy H d0 t c Produces step origin init shown) : Native H d0 t :=
  o.up_to t.length (Nat.le_refl _)

/-- **IMAGES is no premise.** This is `Backed` as the other theorems of the commit path take it. -/
theorem InOrder.backed (o : InOrder policy H d0 t c Produces step origin init shown) : Backed H d0 t c where
  hash := o.held.hash
  messages := o.held.messages
  answers := o.held.answers
  homes := o.held.homes
  store := o.held.store
  code := o.held.code
  images := by
    intro p presented
    obtain ⟨j, inside, seen⟩ := o.known p presented
    exact (o.evidence j p inside seen).folds (o.held.to j) o.native inside

end

/-! ## The composition -/

/-- What holds of the run `G` of one execution. -/
structure Holds {A Y : Type} (policy : _root_.Logkeeper.QuorumMeet.Policy) (H : ChainHash D R) (d0 : D)
    (t : Execution W R X) (c : CallsAt Nat Nat W R D X) (key : W → Nat) (epoch : Nat → Nat) (decides : R → Option A)
    (asked : A → Y) (horizon : Y → Option Int) (step : St → R → St) (origin : Nat) (init : St)
    (G : Nat → Ledger Nat R X) : Prop where
  /-- One installed history, with the epochs that the heads record. -/
  line : ∃ line : Timeline H d0 key (fun i => inRun t G (min i t.length)),
    ∀ i S k, (inRun t G (min i t.length)).installed S = some k → (line.prefixAt i).tenure.epochOf S = epoch S
  /-- A won replacement keeps what the old writer answered. No premise is about an image. -/
  replaced : ∀ (w : Setting Nat W R D X) (x : _root_.Logkeeper.ReplacedWriter.Trace Nat W R D X) (a e : Nat),
    Places w t G a e t.length → x.calls = runCalls t G t.length c →
    _root_.Logkeeper.ReplacedWriter.Folded H d0 w → Given w x → Computed H d0 w x → Storage w → Available w →
    ∀ first second, w.genesis.base ≤ first → first < second →
      (w.heard first ∨ Committed w.now w.S first) → (w.heard second ∨ Committed w.now w.S second) →
      Replaced H d0 w first second
  /-- A writer whose segment was replaced commits nothing past its end and never holds the seat again. -/
  refused : ∀ {K : Type} [DecidableEq K] {i j : Nat}, i ≤ j → ∀ {owner : K → Nat}
    {first second : Multi.SeatOwnership.HotHead K}
    {poolA poolB recordedA recordedB epochA epochB : Nat} {inA inB scopedA scopedB : Bool}
    {seatA seatB : Multi.SeatOwnership.SeatName K} {occupiedA occupiedB : Option Nat},
    WriterReplacement.Shown (inRun t G (min i t.length)) key owner epoch poolA inA recordedA (some first) →
    Multi.SeatOwnership.names inA scopedA recordedA epochA (some first) seatA = true →
    Multi.SeatOwnership.serves occupiedA (some epochA) = true →
    WriterReplacement.Shown (inRun t G (min j t.length)) key owner epoch poolB inB recordedB (some second) →
    Multi.SeatOwnership.names inB scopedB recordedB epochB (some second) seatB = true →
    Multi.SeatOwnership.serves occupiedB (some epochB) = true →
    first.segment ≠ second.segment →
    ∃ (old : Writer.Tenure.Grant) (sr : SealRec Nat), old.segment = first.segment ∧ old.pool = poolA ∧
      (scopedA = true → occupiedA = some old.epoch) ∧
      (inRun t G (min j t.length)).sealed first.segment = some sr ∧
      ∀ {v : Sys Nat W R X}, Steps H d0 (inRun t G (min j t.length)) v →
        (∀ q, Committed v first.segment q → q ≤ sr.E) ∧ ¬ Writer.Tenure.FreshQuorum v first.segment ∧
        ∀ wv : Export.WriterFaithfulTenure v, Multi.SeatOwnership.Installed wv old → False
  /-- An acknowledged record is durable, and a slot that it decided is decided there alone. -/
  committed : ∀ {n m S last p : Nat} {g : Genesis Nat W} {votes : List (Vote Nat)}, n ≤ m → m ≤ t.length →
    Acknowledged policy c n S g votes last → 0 < p → p ≤ last →
    (∀ L, (t.state m).lost S = some L → p ≤ L.through) →
    Answered decides asked horizon (t.state m) p ((t.state n).log S p)
  /-- A settled decision of a slot stays the only one. -/
  once : ∀ {earlier later : Nat}, earlier ≤ later → later ≤ t.length → ∀ {k : Y} {first last : Nat},
    DecidedAt decides asked (inRun t G earlier) k first →
    (∀ S L, (inRun t G later).lost S = some L → first ≤ L.through) →
    (DecidedAt decides asked (inRun t G later) k last ↔ first = last)
  /-- A recovery that ends at `m` opens a root and stands on the fold of the history. A root is a checkpoint that a
  fold of this run made. -/
  recovered : ∀ (P K : Type) {m : Nat}, m ≤ t.length → ∀ {image : Image St K} {birthRoot : K}
    {root : K → Checkpoint D R → Prop} {d : Disk R K} {T : Nat},
    image.cut birthRoot = 0 → image.state birthRoot = init →
    (∀ r p, root r p → origin + image.cut r = p.through ∧
      ∃ j, j ≤ m ∧ Grown H d0 t c step origin init j p (image.state r)) →
    Stored (inRun t G m) origin image step init birthRoot root d → (t.state m).head = .hot T →
    (∀ g, (t.state m).gen T = some g → (t.state m).wlen T + 1 = g.base) →
    (∃ r, Base image d r) ∧ ∀ r later, Base image d r →
      (∀ i x, later[i]? = some x → FromLog D P (inRun t G) m (origin + image.cut r + i + 1) x) →
      origin + image.cut r + later.length = (t.state m).frontier →
      Recovered (inRun t G m) origin image step init d r later
  /-- What was acknowledged at `n` is among the records that a recovery at `m` folded. -/
  survives : ∀ {K : Type} {n m S T last p : Nat} {g : Genesis Nat W} {votes : List (Vote Nat)}, n ≤ m →
    m ≤ t.length → Acknowledged policy c n S g votes last → origin < p → p ≤ last → (t.state m).head = .hot T →
    ∀ {image : Image St K} {d : Disk R K} {r : K} {later : List R},
      Recovered (inRun t G m) origin image step init d r later →
      (span (history (inRun t G m)) origin ((inRun t G m).frontier - origin))[p - origin - 1]? =
        some ((t.state n).log S p)
  /-- A key whose bound was reached stays refused. A state on `n` settled records at `earlier` had a bound that reached
  the horizon of `k`. A recovery at `later` leaves a state that refuses `k`, and so does each state that folds more
  records after it. -/
  lapsed : ∀ {K : Type} {earlier later n T : Nat}, earlier ≤ later → later ≤ t.length →
    ∀ {image : Image St K} {d : Disk R K} {r : K} {rest more : List R},
      Recovered (inRun t G later) origin image step init d r rest → (t.state later).head = .hot T →
      (∀ g, (t.state later).gen T = some g → (t.state later).wlen T + 1 = g.base) →
      RTDB.Log.Logkeeper.journalCovered (inRun t G earlier) (origin + n) →
      ∀ {bound : St → Option Int}, (∀ s x, Covers (bound (step s x)) (bound s)) → ∀ {k : Y},
        Reached (horizon k) (bound ((span (history (inRun t G earlier)) origin n).foldl step init)) →
        ∀ {f : Nat → R} {size : Nat} {present : Nat → Prop} {answer : CommitStep.Answer},
          CommitStep.Looked decides asked horizon f size k present
            (bound (more.foldl step (rest.foldl step (image.state r)))) answer → answer = .expired

section
variable {A Y : Type} {policy : _root_.Logkeeper.QuorumMeet.Policy} {t : Execution W R X}
  {c : CallsAt Nat Nat W R D X} {Produces : Operation → Nat → Prop} {step : St → R → St} {origin : Nat} {init : St}
  {shown : Nat → Checkpoint D R → Prop} {decides : R → Option A} {asked : A → Y} {horizon : Y → Option Int}

/-- **One run.** RTDB's calls make one installed history, and every promise of the commit path is about that history. -/
theorem one_run (o : InOrder policy H d0 t c Produces step origin init shown) {key : W → Nat}
    (keyInj : ∀ w1 w2, key w1 = key w2 → w1 = w2) {version epoch : Nat → Nat} (counted : Counted t version)
    (records : ∀ G, Built H d0 t t.length G → Recorded (opens t version) epoch (inRun t G t.length))
    (judges : ∀ m, m ≤ t.length → Judges decides asked horizon (t.state m)) :
    ∃ G, Built H d0 t t.length G ∧ Holds policy H d0 t c key epoch decides asked horizon step origin init G := by
  have native := o.native
  have back := o.backed
  have full := Nat.le_refl t.length
  obtain ⟨G, b, line, replaced⟩ :=
    WriterReplacement.writer_replacement_by_records native back.hash keyInj counted.rises full records
  refine ⟨G, b, ?_⟩
  exact {
    line := line
    replaced := by
      intro w x a e places calls folded given computed storage available first second inside ordered one two
      have ground := back.grounds native b full
      have looks : _root_.Logkeeper.ReplacedWriter.Looks t G t.length (runCalls t G t.length c) := back.looks
      rw [← calls] at ground looks
      exact replaced w x a e places ⟨looks, ground.wire.toLetters, folded, given, computed⟩
        ⟨ground.home, storage, ground.store⟩ (PresentedImage.owes_of_folds ground.images) available first second
        inside ordered one two
    refused := by
      intro K _ i j order owner first second poolA poolB recordedA recordedB epochA epochB inA inB scopedA scopedB
        seatA seatB occupiedA occupiedB shownA namedA servesA shownB namedB servesB changed
      exact WriterReplacement.replaced_writer_is_refused_by_records back.hash keyInj counted.rises b (records G b)
        order shownA namedA servesA shownB namedB servesB changed
    committed := by
      intro n m S last p g votes later inside ack positive low kept
      exact commit_step o.performed back later inside (judges m inside) ack positive low kept
    once := by
      intro earlier later order inside k first last initial kept
      exact one_decision_in_run back.hash b order inside (judges later inside) initial kept
    recovered := by
      intro P K m inside image birthRoot root d T first empty roots stored hot unused
      have upto := built_to b inside
      have here := Nat.le_refl m
      refine recovered_state back.hash upto P first empty ?_ stored hot unused
      intro r p rooted
      obtain ⟨cut, j, early, grown⟩ := roots r p rooted
      exact ⟨cut, grown.made (o.held.to _) native upto inside early fun S L lost =>
        (open_is_unlost back.hash upto here hot S L lost).elim⟩
    survives := by
      intro K n m S T last p g votes later inside ack above low hot image d r after done
      have upto := built_to b inside
      have ground := back.grounds native upto inside
      obtain ⟨admitted, _, installed⟩ := ack.committed back ground later low
      exact done.durable p _ above (durable_in_run back.hash upto later installed (by omega) admitted
        fun L lost => (open_is_unlost back.hash upto (Nat.le_refl m) hot S L lost).elim)
    lapsed := by
      intro K earlier later n T order inside image d r rest more done hot unused settled bound rises k reached f size
        present answer looked
      exact lapsed_in_run back.hash b order inside done hot unused settled rises reached looked }

end

#print axioms in_order
#print axioms InOrder.of_owed
#print axioms Certificate.named
#print axioms Grown.made
#print axioms Evidence.folds
#print axioms InOrder.up_to
#print axioms InOrder.backed
#print axioms one_run

end RTDB.System.OneRun
