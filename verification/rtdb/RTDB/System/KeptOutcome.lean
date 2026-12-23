import RTDB.System.LostReply
import RTDB.System.OpenedHead

set_option autoImplicit false

/-!
# A decided key is decided once and keeps its outcome

`CommitStep` says that an acknowledged decision answers for its slot, given that each decision was judged (`Judges`) and
that the head which is asked remembers the log (`Remembers`). Each theorem there takes the two apart. Here both come from
one account of the heads that the writers of a run held.

`Carried` lists how a writer comes to hold a head: a birth, a record that it folds, a root that is written for a head and
opened in its place, and the same head on the log of a later segment. A replay is a chain of records, a compaction is a
record that drops receipts, and a recovery is a root, the step to the new segment and a replay. So a chain of `Carried`
is what the heads of a run went through, across commits, writer replacements, crashes, replays and compactions.

* `Carried.knows`: every such head remembers each decision of its log, or its bound reached the horizon of the key.
* `Looks.judges`: a writer that looked at the head it held judged its decision. So `Judges` is no premise here.
* `own_outcome`: whoever asks for a decided key, at the head of the current writer and before the promised time, is told the
  position of that decision, and the outcome of that decision or that an erase took it.
* `a_decided_key_keeps_its_outcome`: both, for an acknowledged packet and at every later instant of an execution.
* `an_acknowledged_append_has_one_record`: that one record keeps the operations of the applied arm, whole and in order.
* `an_acknowledged_append_is_told_apart`: its stored fields tell that record from every other kind of record.

`OneDecision.one_decision_per_slot` says that a slot keeps its position between any two states, and takes `Judges` at the
later one. `Looks.judges` supplies it.

A reply that was lost is covered as well: `LostReply.lost_reply` and `replaced_reply` give the `Answered` that
`own_outcome` takes.

## The premises

| Premise | What supplies it |
| --- | --- |
| `Carried.birth` | An empty log is remembered by every head (`OpenedHead.of_empty`). A fork, a loss successor and an import copy their parent's receipts with its bound. A filtered fork copies none, so there a key that the parent decided is new. |
| `Carried.record`, field `planned` | A merge drops a receipt only below the bound of the root it was planned over: Verus `decided_once::ledger::retain_unexpired`. That the bound came from a published root is read in `maintenance/src/job.rs`. |
| `Carried.root` | `OpenedHead.Trims`: `RootBasis::matches` and `keeping_witness_of`, read in the source. |
| `Carried.opened` | A verified checkpoint agrees with the installed log up to its cut (`Inv.verified_agree`). |
| `Looks` | Verus `decided_once::decides_at_its_own_head`: a writer decides a key only after `find_receipt_at` found nothing at its own head, with the decisions in flight. |
| `promised`, `reached` | The key's horizon is after the true time `now`, and the bound that the head folded is not (X-7). `RetentionSafety.stamped_claim_never_lapses_early` states it from the signed clock. |
| `tells` | Verus `decided_once::stages_each_row`: the row of a receipt is staged from the record that decides it, by the author and by each replay. An erase leaves the row and takes its content (Verus `receipt_visibility::redaction_does_not_fall_through`). |

A dropped database answers nobody, so nothing here speaks of a key after the drop. A declared loss may end below the
decision (`kept`). The client is then told that the history ended.

Lean was not run on this file.
-/

namespace RTDB.System.KeptOutcome

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.NativeMoves (Backed)
open _root_.Logkeeper.ReplacedWriter (CallsAt Vote)
open RTDB.Core.DecidedOnce (Reached)
open RTDB.Log.Logkeeper (journalCovered)
open CommitStep (Remembers Looked Answer Answered Judges Acknowledged commit_step)
open OpenedHead (Head Knows PlannedAt Trims)
open WriterReplacement (Execution)
open LogCalls (Performed)

variable {W R D X A Y O : Type} {H : ChainHash D R} {d0 : D}

section
variable (decides : R → Option A) (asked : A → Y) (horizon : Y → Option Int) (witnessed : R → Option Int)
  (drops : R → Nat → Prop)

/-- The heads that a writer of segment `S` can hold, in the state `s`. -/
inductive Carried (s : Sys Nat W R X) : Nat → Head → Prop
  /-- The head that the database was born with. -/
  | birth {S : Nat} {h : Head} (inherits : Knows decides asked horizon (s.log S) h) : Carried s S h
  /-- The head after the next record of the log: a commit, a published merge, or one record of a replay. -/
  | record {S : Nat} {h : Head} {r : R} (before : Carried s S h) (here : s.log S (h.position + 1) = r)
      (planned : PlannedAt decides asked horizon drops (s.log S) h r) :
      Carried s S (OpenedHead.take decides witnessed drops h r)
  /-- A root that was written for a head, and opened in its place. -/
  | root {S : Nat} {h k : Head} (before : Carried s S h) (trims : Trims decides asked horizon (s.log S) h k) :
      Carried s S k
  /-- A later segment starts from a head of an earlier one. -/
  | opened {S T : Nat} {h : Head} (before : Carried s S h) (same : Agree (s.log S) (s.log T) h.position) :
      Carried s T h

/-- Each decision of a segment was made at a head that its writer held, which showed no receipt of the key and whose bound
had not reached the key's horizon. -/
def Looks (s : Sys Nat W R X) : Prop :=
  ∀ S g, s.gen S = some g → ∀ p a, g.base ≤ p → p ≤ s.wlen S → decides (s.log S p) = some a →
    ∃ h, Carried decides asked horizon witnessed drops s S h ∧ h.position = p - 1 ∧
      Looked decides asked horizon (s.log S) (p - 1) (asked a) h.shows h.floor .fresh

end

section
variable {decides : R → Option A} {asked : A → Y} {horizon : Y → Option Int} {witnessed : R → Option Int}
  {drops : R → Nat → Prop}

/-- Every head of a run remembers the decisions of its log. -/
theorem Carried.knows {s : Sys Nat W R X} {S : Nat} {h : Head}
    (carried : Carried decides asked horizon witnessed drops s S h) : Knows decides asked horizon (s.log S) h := by
  induction carried with
  | birth inherits => exact inherits
  | record _ here planned ih => exact ih.record here planned
  | root _ trims ih => exact ih.trims trims
  | opened _ same ih => exact ih.agrees same

theorem Carried.remembers {s : Sys Nat W R X} {S n : Nat} {h : Head}
    (carried : Carried decides asked horizon witnessed drops s S h) (stands : h.position = n) :
    Remembers decides asked horizon (s.log S) n h.shows h.floor := by
  have knows := carried.knows
  unfold Knows at knows
  rw [stands] at knows
  exact knows

/-- A decision that was made at the head of its writer was judged. -/
theorem Looks.judges {s : Sys Nat W R X} (looks : Looks decides asked horizon witnessed drops s) :
    Judges decides asked horizon s := by
  intro S g gen p a low high decided
  obtain ⟨h, carried, stands, looked⟩ := looks S g gen p a low high decided
  exact ⟨h.shows, h.floor, carried.remembers stands, looked⟩

/-- **A decided key answers with its own outcome.** The current writer looks for the key at the end of its log, at a true
time before the key's horizon. It finds the position of the decision. What the receipt tells is the outcome of that
decision, or that an erase took it. -/
theorem own_outcome {s : Sys Nat W R X} {p : Nat} {r : R} {a : A}
    (answered : Answered decides asked horizon s p r) (pos : 0 < p) (decided : decides r = some a)
    {T : Nat} (hot : s.head = .hot T) {h : Head} (carried : Carried decides asked horizon witnessed drops s T h)
    (stands : h.position = s.wlen T) {now : Int}
    (promised : ∀ lapse, horizon (asked a) = some lapse → now < lapse)
    (reached : ∀ bound, h.floor = some bound → bound ≤ now) {answer : Answer}
    (looked : Looked decides asked horizon (s.log T) (s.wlen T) (asked a) h.shows h.floor answer)
    {result : A → O} {told : Nat → Option O} {erased : Nat → Prop}
    (tells : ∀ i b, 0 < i → i ≤ s.wlen T → decides (s.log T i) = some b → h.shows i →
      told i = some (result b) ∨ erased i) :
    answer = .row p ∧ (told p = some (result a) ∨ erased p) := by
  have remembers := carried.remembers stands
  rcases answered.retry a decided T hot _ _ answer remembers looked with lapsed | row
  · subst lapsed
    cases looked with
    | expired due =>
      obtain ⟨lapse, bound, has, held, le⟩ := due
      have before := promised lapse has
      have behind := reached bound held
      omega
  · subst row
    cases looked with
    | row _ _ _ _ _ _ shown _ =>
      obtain ⟨inside, record⟩ := answered.holds T hot
      exact ⟨rfl, tells p a pos inside (by rw [record]; exact decided) shown⟩

/-- Two callers who ask for one decided key, of whichever writers are current at their two instants, are told the same
position, and the same outcome unless an erase took it. -/
theorem one_outcome {t : Execution W R X} {i j p : Nat} {r : R} {a : A} (pos : 0 < p) (decided : decides r = some a)
    (one : Answered decides asked horizon (t.state i) p r) (two : Answered decides asked horizon (t.state j) p r)
    {T U : Nat} (atOne : (t.state i).head = .hot T) (atTwo : (t.state j).head = .hot U) {h k : Head}
    (first : Carried decides asked horizon witnessed drops (t.state i) T h) (standsOne : h.position = (t.state i).wlen T)
    (second : Carried decides asked horizon witnessed drops (t.state j) U k)
    (standsTwo : k.position = (t.state j).wlen U) {now later : Int}
    (promisedOne : ∀ lapse, horizon (asked a) = some lapse → now < lapse)
    (promisedTwo : ∀ lapse, horizon (asked a) = some lapse → later < lapse)
    (reachedOne : ∀ bound, h.floor = some bound → bound ≤ now)
    (reachedTwo : ∀ bound, k.floor = some bound → bound ≤ later) {x y : Answer}
    (asksOne : Looked decides asked horizon ((t.state i).log T) ((t.state i).wlen T) (asked a) h.shows h.floor x)
    (asksTwo : Looked decides asked horizon ((t.state j).log U) ((t.state j).wlen U) (asked a) k.shows k.floor y)
    {result : A → O} {toldOne toldTwo : Nat → Option O} {erasedOne erasedTwo : Nat → Prop}
    (tellsOne : ∀ i' b, 0 < i' → i' ≤ (t.state i).wlen T → decides ((t.state i).log T i') = some b → h.shows i' →
      toldOne i' = some (result b) ∨ erasedOne i')
    (tellsTwo : ∀ i' b, 0 < i' → i' ≤ (t.state j).wlen U → decides ((t.state j).log U i') = some b → k.shows i' →
      toldTwo i' = some (result b) ∨ erasedTwo i') (keptOne : ¬ erasedOne p) (keptTwo : ¬ erasedTwo p) :
    x = y ∧ toldOne p = toldTwo p := by
  obtain ⟨placeOne, saysOne⟩ :=
    own_outcome one pos decided atOne first standsOne promisedOne reachedOne asksOne tellsOne
  obtain ⟨placeTwo, saysTwo⟩ :=
    own_outcome two pos decided atTwo second standsTwo promisedTwo reachedTwo asksTwo tellsTwo
  exact ⟨placeOne.trans placeTwo.symm,
    (saysOne.resolve_right keptOne).trans (saysTwo.resolve_right keptTwo).symm⟩

/-- **A decided key is decided once and keeps its outcome.** The writer of `S` counted the votes for a packet at instant
`n`, and the record at `p` decided a key. At every later instant `m`, across crashes, writer replacements, replays,
compactions, erases and segment drops: no other position of the history decides that key, and whoever asks for it before
its promised time is told that position with its outcome, or that an erase took the outcome. -/
theorem a_decided_key_keeps_its_outcome {policy : _root_.Logkeeper.QuorumMeet.Policy} {t : Execution W R X}
    {c : CallsAt Nat Nat W R D X} {Produces : LogCalls.Operation → Nat → Prop} {n m S p last : Nat}
    (performed : Performed policy H d0 t c Produces) (back : Backed H d0 t c) (later : n ≤ m) (inside : m ≤ t.length)
    (looks : Looks decides asked horizon witnessed drops (t.state m)) {g : Genesis Nat W} {votes : List (Vote Nat)}
    (ack : Acknowledged policy c n S g votes last) (pos : 0 < p) (low : p ≤ last)
    (kept : ∀ L, (t.state m).lost S = some L → p ≤ L.through) {a : A}
    (decided : decides ((t.state n).log S p) = some a) (result : A → O) :
    (∀ q b, 0 < q → journalCovered (t.state m) q → decides (history (t.state m) q) = some b → asked b = asked a →
      q = p) ∧
    ∀ T, (t.state m).head = .hot T → ∀ h, Carried decides asked horizon witnessed drops (t.state m) T h →
      h.position = (t.state m).wlen T → ∀ now : Int,
      (∀ lapse, horizon (asked a) = some lapse → now < lapse) → (∀ bound, h.floor = some bound → bound ≤ now) →
      ∀ answer, Looked decides asked horizon ((t.state m).log T) ((t.state m).wlen T) (asked a) h.shows h.floor
        answer →
      ∀ (told : Nat → Option O) (erased : Nat → Prop),
        (∀ i b, 0 < i → i ≤ (t.state m).wlen T → decides ((t.state m).log T i) = some b → h.shows i →
          told i = some (result b) ∨ erased i) →
        answer = .row p ∧ (told p = some (result a) ∨ erased p) := by
  have answered := commit_step performed back later inside looks.judges ack pos low kept
  exact ⟨answered.alone a decided, fun T hot h carried stands now promised reached answer looked told erased tells =>
    own_outcome answered pos decided hot carried stands promised reached looked tells⟩

end

/-! ## What the one record says of the request -/

inductive Arm
  | primary
  | alternative
  deriving DecidableEq

/-- What a client sends: its key and its two arms, each a list of operations. -/
structure Submission (Y Op : Type) where
  key : Y
  primary : List Op
  alternative : Option (List Op)

def Submission.arm {Y Op : Type} (s : Submission Y Op) : Arm → Option (List Op)
  | .primary => some s.primary
  | .alternative => s.alternative

/-- The decision `a` is one of `s` that applied `arm`. `applied` is what a reader of the record finds: the applied arm, and
its operations. Verus `kept_arm` states the second field of the functions that write and read the record. -/
structure Applies {A Y Op : Type} (asked : A → Y) (applied : A → Option (Arm × List Op)) (s : Submission Y Op) (arm : Arm)
    (a : A) : Prop where
  key : asked a = s.key
  keeps : ∃ ops, s.arm arm = some ops ∧ applied a = some (arm, ops)

section
variable {decides : R → Option A} {asked : A → Y} {horizon : Y → Option Int} {witnessed : R → Option Int}
  {drops : R → Nat → Prop}

/-- **An acknowledged append has one record, and it keeps the applied arm.** The record at `p` decided the submission `s` and
applied `arm`, and its packet was acknowledged at instant `n`. At every later instant the history holds that record at `p`,
with the submitted operations of that arm in their order. No other record of the history decides the key, whatever arm or
operations it names. So a retry added none.

It speaks of the operations. The rows that they changed are derived by the judge, and nothing here says what they are. It
speaks of the history, and a segment that a checkpoint covers can be dropped from storage. An append that changes nothing is
answered without a record, so it is no case of this. -/
theorem an_acknowledged_append_has_one_record {Op : Type} {policy : _root_.Logkeeper.QuorumMeet.Policy}
    {t : Execution W R X} {c : CallsAt Nat Nat W R D X} {Produces : LogCalls.Operation → Nat → Prop} {n m S p last : Nat}
    (performed : Performed policy H d0 t c Produces) (back : Backed H d0 t c) (later : n ≤ m) (inside : m ≤ t.length)
    (looks : Looks decides asked horizon witnessed drops (t.state m)) {g : Genesis Nat W} {votes : List (Vote Nat)}
    (ack : Acknowledged policy c n S g votes last) (pos : 0 < p) (low : p ≤ last)
    (kept : ∀ L, (t.state m).lost S = some L → p ≤ L.through) {applied : A → Option (Arm × List Op)}
    {s : Submission Y Op} {arm : Arm} {a : A} (decided : decides ((t.state n).log S p) = some a)
    (applies : Applies asked applied s arm a) :
    journalCovered (t.state m) p ∧ decides (history (t.state m) p) = some a ∧
      (∃ ops, s.arm arm = some ops ∧ applied a = some (arm, ops)) ∧
      ∀ q b, 0 < q → journalCovered (t.state m) q → decides (history (t.state m) q) = some b → asked b = s.key →
        q = p ∧ b = a := by
  have answered := commit_step performed back later inside looks.judges ack pos low kept
  have here : decides (history (t.state m) p) = some a := by
    rw [answered.durable.record]
    exact decided
  refine ⟨answered.durable.covered, here, applies.keeps, ?_⟩
  intro q b posQ covered there same
  have place : q = p := answered.alone a decided q b posQ covered there (same.trans applies.key.symm)
  rw [place, here] at there
  exact ⟨place, (Option.some.inj there).symm⟩

end

/-! ## What the record is -/

/-- How a typed submission was answered, as its record states it (`Answered` in `kept_arm.rs`). -/
inductive Reply
  | applied (arm : Arm)
  | full (arm : Arm)
  | refused
  deriving DecidableEq

/-- What the record of a typed submission is. -/
inductive Kind
  | append (arm : Arm)
  | maintenance (arm : Arm)
  | publication (arm : Arm)
  | full (arm : Arm)
  | refusal
  deriving DecidableEq

/-- `maintains` says that the principal is the writer's own, `publishes` that the submission names a manifest. -/
def kindOf (answered : Reply) (maintains publishes : Bool) : Kind :=
  match answered with
  | .applied arm => if maintains then .maintenance arm else if publishes then .publication arm else .append arm
  | .full arm => .full arm
  | .refused => .refusal

/-- What a record of the log carries, and the stored field that tells it. -/
inductive Carries (Op : Type)
  /-- No transaction batch: a beacon, a reservation or an extension by its header, a restore by its section. -/
  | noBatch
  /-- A batch whose message has the authority field: a revocation of trust. -/
  | trust
  /-- A batch under a receipt namespace of the database's own: the resolution of an inherited erase, held copies, a router. -/
  | order
  /-- A request that is no typed submission, of which the record keeps a commitment. -/
  | ordinary
  /-- A typed submission: its answer with the kept arm, its principal and its manifest. -/
  | submission (answered : Reply) (maintains publishes : Bool) (kept : List Op)

/-- What a reader who looks for the append of a caller finds in a record: its arm and the operations of it. -/
def Carries.appended {Op : Type} : Carries Op → Option (Arm × List Op)
  | .submission answered maintains publishes kept =>
    match kindOf answered maintains publishes with
    | .append arm => some (arm, kept)
    | _ => none
  | _ => none

/-- **No other record reads as an append.** A record reads as a caller's append of `ops` in `arm` exactly where it is a typed
submission of a principal other than the writer's own, without a manifest, that applied `arm` and keeps `ops`. -/
theorem only_an_append_reads_as_one {Op : Type} (c : Carries Op) (arm : Arm) (ops : List Op) :
    c.appended = some (arm, ops) ↔ c = .submission (.applied arm) false false ops := by
  constructor
  · intro reads
    cases c with
    | noBatch => simp [Carries.appended] at reads
    | trust => simp [Carries.appended] at reads
    | order => simp [Carries.appended] at reads
    | ordinary => simp [Carries.appended] at reads
    | submission answered maintains publishes kept =>
      cases answered with
      | refused => simp [Carries.appended, kindOf] at reads
      | full other => simp [Carries.appended, kindOf] at reads
      | applied other =>
        cases maintains with
        | true => simp [Carries.appended, kindOf] at reads
        | false =>
          cases publishes with
          | true => simp [Carries.appended, kindOf] at reads
          | false =>
            simp [Carries.appended, kindOf] at reads
            obtain ⟨sameArm, sameOps⟩ := reads
            rw [sameArm, sameOps]
  · intro same
    rw [same]
    simp [Carries.appended, kindOf]

section
variable {decides : R → Option A} {asked : A → Y} {horizon : Y → Option Int} {witnessed : R → Option Int}
  {drops : R → Nat → Prop}

/-- **An acknowledged append is told from every other record.** `carries` is what the record of a decision carries. The one
record of the append is an applied submission of a caller and keeps the submitted operations. Every other record of the
history that reads as an append decided another key. -/
theorem an_acknowledged_append_is_told_apart {Op : Type} {policy : _root_.Logkeeper.QuorumMeet.Policy}
    {t : Execution W R X} {c : CallsAt Nat Nat W R D X} {Produces : LogCalls.Operation → Nat → Prop} {n m S p last : Nat}
    (performed : Performed policy H d0 t c Produces) (back : Backed H d0 t c) (later : n ≤ m) (inside : m ≤ t.length)
    (looks : Looks decides asked horizon witnessed drops (t.state m)) {g : Genesis Nat W} {votes : List (Vote Nat)}
    (ack : Acknowledged policy c n S g votes last) (pos : 0 < p) (low : p ≤ last)
    (kept : ∀ L, (t.state m).lost S = some L → p ≤ L.through) (carries : A → Carries Op)
    {s : Submission Y Op} {arm : Arm} {a : A} (decided : decides ((t.state n).log S p) = some a)
    (applies : Applies asked (fun b => (carries b).appended) s arm a) :
    (∃ ops, s.arm arm = some ops ∧ decides (history (t.state m) p) = some a ∧
      carries a = .submission (.applied arm) false false ops) ∧
      ∀ q b arm' ops', 0 < q → journalCovered (t.state m) q → decides (history (t.state m) q) = some b →
        (carries b).appended = some (arm', ops') → q ≠ p → asked b ≠ s.key := by
  obtain ⟨_, here, ⟨ops, sent, reads⟩, alone⟩ :=
    an_acknowledged_append_has_one_record performed back later inside looks ack pos low kept decided applies
  refine ⟨⟨ops, sent, here, (only_an_append_reads_as_one (carries a) arm ops).mp reads⟩, ?_⟩
  intro q b _ _ posQ covered there _ elsewhere same
  exact elsewhere (alone q b posQ covered there same).1

end

/-- Control: without the manifest, the publication of staged parts reads as the append of a caller. -/
theorem a_publication_needs_its_manifest :
    kindOf (.applied .primary) false true ≠ .append .primary ∧ kindOf (.applied .primary) false false = .append .primary := by
  decide

/-- Control: an arm that a bound had no room for is kept, and does not read as an append. -/
theorem a_kept_refusal_is_no_append (ops : List Nat) :
    (Carries.submission (.full .primary) false false ops).appended = none := rfl

/-- Control: a record that keeps the other arm is no record of this submission. -/
theorem a_swapped_arm_is_not_kept :
    ¬ Applies (fun _ : Unit => ()) (fun _ => some (Arm.primary, [(1 : Nat)])) ⟨(), [1], some [2]⟩ .alternative () := by
  rintro ⟨-, ops, _, reads⟩
  simp at reads

/-- Control: a head whose bound is ahead of the true time says that a key expired which is still promised. -/
theorem a_bound_ahead_of_time_breaks_the_promise :
    Looked (fun x : Option Unit => x) id (fun _ => some 5) (fun _ => some ()) 1 () (fun _ => True) (some 6) .expired ∧
      (3 : Int) < 5 :=
  ⟨.expired ⟨5, 6, rfl, rfl, by decide⟩, by decide⟩

#print axioms Carried.knows
#print axioms Looks.judges
#print axioms own_outcome
#print axioms one_outcome
#print axioms a_decided_key_keeps_its_outcome
#print axioms an_acknowledged_append_has_one_record
#print axioms only_an_append_reads_as_one
#print axioms an_acknowledged_append_is_told_apart

end RTDB.System.KeptOutcome
