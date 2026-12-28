import RTDB.Log.Contract
import Logkeeper.ReplacedWriterNative
import RTDB.Log.RecordedEpochs
import RTDB.System.Compose.ReplacedWriter
import RTDB.System.Multi.SeatOwnership
import RTDB.System.SuccessorCut

set_option autoImplicit false

/-!
# Writer replacement, from RTDB's entry points to Logkeeper's native run

A cell replaces a writer through one of the `Route`s of `SuccessorCut`. Each of them enters Logkeeper's
`Heads::seal`, or the body of that seal for the writer's own roll. `writer_replacement` says what holds
afterwards of one native execution that contains the won head CAS:

* every append that the old writer answered, or that a quorum admitted, is at or below the cut, and the
  history keeps its record at its position (`Outcome`);
* the successor starts one past the cut on the same chain (`Replaced.opens`), in another segment;
* the whole execution is one installed history, the `Timeline` that RTDB's other theorems start from.

`replaced_seat_is_refused` adds the seats: from the moment the successor's seat is confirmed, the old
seat commits nothing past its fixed end, gathers no fresh quorum and never installs again.
`contract_of_run` gives RTDB's side of the successor-cut contract for every route.

## The premises

| Premise | Owner | What supplies it |
| --- | --- | --- |
| `Native` | Logkeeper and RTDB, a half each | Each event of the execution is what `Rule` says. `LogCalls.Performed.native` derives it from RTDB's calls and Logkeeper's operations. |
| `ChainInjective`, `keyInj` | Cryptography | The chain hash and the writer keys do not collide. |
| `LogkeeperOwes` | Logkeeper | What its calls were given and what they computed. |
| `DeploymentOwes` | Deployment | A linearizable head register and key home, and disks that keep what they synced. |
| `RtdbOwes.images` | RTDB, `PresentedImage` | The image of each checkpoint that RTDB presents folds to the digest it carries. `PresentedImage.owes_of_folds` derives this from what the fold compared (`ImageChain.Consumed`). |
| `Available` | Operator | A quorum of the old segment's members never lost its store. |
| `Shown`, twice | Store | Each confirming observation returned an object that the register held, and the object decodes to what the swap wrote. The comparison itself is no premise: `replaced_writer_is_refused_by_records` takes the verdict of `Named::read` (link area `seat_ownership`), whose expected epoch comes only from a `HeldTenure`. |
| `Recorded` | RTDB, `put_head` | The epoch of each head is the choice of `sealed_epoch` for the seal that installed it (link area `seat_ownership`). |
| `ends` of `contract_of_run` | Logkeeper | A seal with a held batch ends exactly at that batch. `LogCalls.contract_of_calls` takes it from `Chosen.ends_held`. |

`Places` constrains nobody. It says where the round, the CAS and the reader stand in the execution.

The rule that a quarantined head admits only its resolution is not a premise. `Outcome` holds for whichever
route won the CAS. That rule decides which route may win
(`Multi.Succession.quarantined_head_admits_only_its_resolution`).

`LogCalls` states that RTDB's calls are the events of the execution, and derives `Looks` from it. `CallReceipts`
derives `Places` from the answer of one `HeadActs::replace`: its receipt names the event `e`.

**The epochs are the recorded ones.** `Timeline.ofRun` numbers an installation by the time of the model, and gives a roll
a new epoch. Production records the version of the head, and a roll keeps its epoch. `recorded_timeline` is the history
with the epochs that the heads record (`Log.RecordedEpochs`), and `Shown.reads` gives `SeatOwnership.Reads` over it. So
nothing about the numbering is left in the premise about the store. `replaced_writer_is_refused` holds for any
`Timeline` and still takes `Reads` as given. `writer_replacement_by_records` is `writer_replacement` with that history.

Lean was not run on this file.
-/

namespace RTDB.System.WriterReplacement

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.NativeRun (Native Built Ledger one_ideal_run seal_keeps_admitted)
open _root_.Logkeeper.ReplacedWriter (Setting Looks Letters Given Computed Folded Home Storage SameStore Available
  Calls Outcome Places ImageFolds inRun from_native)
open RTDB.Log.Logkeeper (Timeline)

variable {W R D X : Type} {H : ChainHash D R} {d0 : D}

/-- An execution of the keepers, the register and the key home of one database. -/
abbrev Execution (W R X : Type) := _root_.Logkeeper.NativeRun.Trace Nat W R X

/-! ## The premises, by owner -/

/-- What Logkeeper's code gives of the calls that the theorem names. -/
structure LogkeeperOwes (H : ChainHash D R) (d0 : D) (t : Execution W R X) (G : Nat → Ledger Nat R X) (n : Nat)
    (w : Setting Nat W R D X) (x : _root_.Logkeeper.ReplacedWriter.Trace Nat W R D X) : Prop where
  /-- Each reply that a call counted is a look of the execution. -/
  looks : Looks t G n x.calls
  /-- What a signed or authenticated message says of its sender. -/
  letters : Letters H d0 x.calls
  /-- The reader and the retry folded the records before they compared digests. -/
  folded : Folded H d0 w
  /-- What the calls were given. -/
  given : Given w x
  /-- What they computed. -/
  computed : Computed H d0 w x

/-- What the deployment provides under Logkeeper. -/
structure DeploymentOwes (H : ChainHash D R) (d0 : D) (w : Setting Nat W R D X)
    (x : _root_.Logkeeper.ReplacedWriter.Trace Nat W R D X) : Prop where
  /-- The head register is linearizable, and the key home keeps its versions and its deletes. -/
  home : Home H d0 x.calls
  /-- A disk keeps what was synced to it. -/
  storage : Storage w
  /-- A keeper that runs a slot has the store that holds it. -/
  store : SameStore x.calls

/-- What RTDB owes for each checkpoint that it presents to Logkeeper. -/
structure RtdbOwes (H : ChainHash D R) (d0 : D) (calls : Calls Nat W R D X) : Prop where
  /-- The root's digest is the digest of one log through its cut, and the image holds that log's records.
  `FrameChain` (`tx/src/replay/chain.rs`) links the digests. `PresentedImage.owes_of_folds` gives
  this from what the fold compared (`ImageChain.Consumed`). -/
  images : ∀ c, calls.presented c → ∃ log : Nat → R,
    Compose.ReplacedWriter.Roots H d0 log c.through c.chain ∧ Agree c.root log c.through

theorem RtdbOwes.folds {calls : Calls Nat W R D X} (rtdb : RtdbOwes H d0 calls) :
    ∀ c, calls.presented c → ImageFolds H d0 c := by
  intro c shown
  obtain ⟨log, root, image⟩ := rtdb.images c shown
  exact Compose.ReplacedWriter.image_folds root image

/-! ## The execution is one installed history -/

/-- The run that Logkeeper builds for a native execution, observed up to instant `n`, is a `Timeline`. The database
may be born empty or from its parent's image. -/
noncomputable def timeline (hash : ChainInjective H) {key : W → Nat} (keyInj : ∀ w1 w2, key w1 = key w2 → w1 = w2)
    {t : Execution W R X} {G : Nat → Ledger Nat R X} {n : Nat} (b : Built H d0 t n G) :
    Timeline H d0 key (fun i => inRun t G (min i n)) :=
  Timeline.ofRun hash keyInj (b.reachable (Nat.min_le_right 0 n)) fun i =>
    b.between (by omega : min i n ≤ min (i + 1) n) (Nat.min_le_right (i + 1) n)

/-! ## The replacement -/

/-- What a won replacement leaves. -/
structure Replaced (H : ChainHash D R) (d0 : D) (w : Setting Nat W R D X) (first second : Nat) : Prop where
  /-- Both appends survive in order. A sealed read serves the recorded prefix, and a retry is answered. -/
  outcome : Outcome H d0 w first second
  /-- The successor's segment starts one past the cut, on the chain of the replaced segment. -/
  opens : ∃ g, w.before.gen w.T = some g ∧ g.base = w.round.cut + 1 ∧
    SameChain H d0 (w.before.log w.T) (w.before.log w.S) w.round.cut
  /-- It is another segment. -/
  changed : w.S ≠ w.T

/-- The replacement under the premises of each owner, in a run that Logkeeper built. -/
theorem replaced_of_built {t : Execution W R X} {G : Nat → Ledger Nat R X} {n : Nat} (native : Native H d0 t)
    (hash : ChainInjective H) (b : Built H d0 t n G) {w : Setting Nat W R D X}
    {x : _root_.Logkeeper.ReplacedWriter.Trace Nat W R D X} {a e : Nat} (places : Places w t G a e n)
    (logkeeper : LogkeeperOwes H d0 t G n w x) (deployment : DeploymentOwes H d0 w x)
    (rtdb : RtdbOwes H d0 x.calls) (available : Available w) {first second : Nat}
    (inside : w.genesis.base ≤ first) (ordered : first < second)
    (one : w.heard first ∨ Committed w.now w.S first)
    (two : w.heard second ∨ Committed w.now w.S second) : Replaced H d0 w first second := by
  have reach : Reachable H d0 w.before := by
    rw [places.before]
    exact b.reachable (Nat.le_of_lt places.later)
  have ground := logkeeper.looks.grounds b native places.inside hash logkeeper.letters deployment.home
    deployment.store logkeeper.computed.upheld rtdb.folds
  have won : w.before.head = .hot w.S :=
    (logkeeper.computed.register ground logkeeper.given reach).won
  obtain ⟨g, gen, base, fresh, same⟩ := (logkeeper.computed.successor.ready ground reach).1
  refine ⟨from_native native b places logkeeper.looks hash logkeeper.letters logkeeper.folded deployment.home
    deployment.storage deployment.store rtdb.folds available logkeeper.given logkeeper.computed inside ordered
    one two, ⟨g, gen, base, same⟩, ?_⟩
  intro equal
  have ok := (reachable_inv hash reach).head_ok
  unfold HeadOk at ok
  rw [won] at ok
  obtain ⟨i, there⟩ := ok.1
  rw [equal, fresh] at there
  cases there

/-- **Writer replacement.** Any native execution is one installed history, and each replacement in it keeps what the
old writer answered. -/
theorem writer_replacement {t : Execution W R X} (native : Native H d0 t) (hash : ChainInjective H)
    {key : W → Nat} (keyInj : ∀ w1 w2, key w1 = key w2 → w1 = w2) {n : Nat} (length : n ≤ t.length) :
    ∃ G, Built H d0 t n G ∧ Nonempty (Timeline H d0 key (fun i => inRun t G (min i n))) ∧
      ∀ (w : Setting Nat W R D X) (x : _root_.Logkeeper.ReplacedWriter.Trace Nat W R D X) (a e : Nat),
        Places w t G a e n → LogkeeperOwes H d0 t G n w x → DeploymentOwes H d0 w x → RtdbOwes H d0 x.calls →
        Available w → ∀ first second, w.genesis.base ≤ first → first < second →
          (w.heard first ∨ Committed w.now w.S first) → (w.heard second ∨ Committed w.now w.S second) →
          Replaced H d0 w first second := by
  obtain ⟨G, b⟩ := one_ideal_run native hash n length
  refine ⟨G, b, ⟨timeline hash keyInj b⟩, ?_⟩
  intro w x a e places logkeeper deployment rtdb available first second inside ordered one two
  exact replaced_of_built native hash b places logkeeper deployment rtdb available inside ordered one two

/-! ## The seats -/

/-- **The replaced seat is refused.** `old` was confirmed at instant `i` and `next` at the later instant `j`. The
ownership premises are the two `Installed.observed`. `Replaced.changed` gives `changed`. -/
theorem replaced_seat_is_refused (hash : ChainInjective H) {key : W → Nat} {t : Execution W R X}
    {G : Nat → Ledger Nat R X} {n : Nat} (b : Built H d0 t n G)
    (line : Timeline H d0 key (fun i => inRun t G (min i n))) {i j : Nat} (order : i ≤ j)
    {old next : Writer.Tenure.Grant} (mine : Multi.SeatOwnership.Installed (line.prefixAt i).tenure old)
    (theirs : Multi.SeatOwnership.Installed (line.prefixAt j).tenure next)
    (changed : old.segment ≠ next.segment) :
    ∃ sr, (inRun t G (min j n)).sealed old.segment = some sr ∧
      ∀ {v : Sys Nat W R X}, Steps H d0 (inRun t G (min j n)) v →
        (∀ q, Committed v old.segment q → q ≤ sr.E) ∧ ¬ Writer.Tenure.FreshQuorum v old.segment ∧
        ∀ wv : Export.WriterFaithfulTenure v, Multi.SeatOwnership.Installed wv old → False :=
  Multi.SeatOwnership.replaced_owner_is_refused hash (b.reachable (Nat.min_le_right i n))
    (line.interval order).tenureSteps mine theirs changed

/-- **The same from what the code compares.** `first` is the Hot head that the old seat was confirmed by and `second`
the one that its successor was confirmed by. `names` is the verdict of `Named::read`, and `serves` says that the writer
occupies the seat at the epoch named. What is left to trust is that both heads are authentic reads (`Reads`). -/
theorem replaced_writer_is_refused {K : Type} [DecidableEq K] (hash : ChainInjective H) {key : W → Nat}
    {t : Execution W R X} {G : Nat → Ledger Nat R X} {n : Nat} (b : Built H d0 t n G)
    (line : Timeline H d0 key (fun i => inRun t G (min i n))) {i j : Nat} (order : i ≤ j)
    {owner : K → Nat} {first second : Multi.SeatOwnership.HotHead K}
    {poolA poolB recordedA recordedB epochA epochB : Nat} {inA inB scopedA scopedB : Bool}
    {seatA seatB : Multi.SeatOwnership.SeatName K} {occupiedA occupiedB : Option Nat}
    (readA : Multi.SeatOwnership.Reads (line.prefixAt i).tenure owner poolA inA recordedA (some first))
    (namedA : Multi.SeatOwnership.names inA scopedA recordedA epochA (some first) seatA = true)
    (servesA : Multi.SeatOwnership.serves occupiedA (some epochA) = true)
    (readB : Multi.SeatOwnership.Reads (line.prefixAt j).tenure owner poolB inB recordedB (some second))
    (namedB : Multi.SeatOwnership.names inB scopedB recordedB epochB (some second) seatB = true)
    (servesB : Multi.SeatOwnership.serves occupiedB (some epochB) = true)
    (changed : first.segment ≠ second.segment) :
    ∃ (old : Writer.Tenure.Grant) (sr : SealRec Nat), old.segment = first.segment ∧ old.pool = poolA ∧
      (scopedA = true → occupiedA = some old.epoch) ∧
      (inRun t G (min j n)).sealed first.segment = some sr ∧
      ∀ {v : Sys Nat W R X}, Steps H d0 (inRun t G (min j n)) v →
        (∀ q, Committed v first.segment q → q ≤ sr.E) ∧ ¬ Writer.Tenure.FreshQuorum v first.segment ∧
        ∀ wv : Export.WriterFaithfulTenure v, Multi.SeatOwnership.Installed wv old → False := by
  obtain ⟨old, ⟨mine⟩, pooled, epochs⟩ := Multi.SeatOwnership.installed_of_read readA namedA servesA
  obtain ⟨next, ⟨theirs⟩, _, _⟩ := Multi.SeatOwnership.installed_of_read readB namedB servesB
  have here : old.segment = first.segment := by
    have same := mine.matches.1.symm.trans (readA.head first rfl).1
    exact Head.hot.inj same
  have there : next.segment = second.segment := by
    have same := theirs.matches.1.symm.trans (readB.head second rfl).1
    exact Head.hot.inj same
  obtain ⟨sr, closed, refused⟩ := replaced_seat_is_refused hash b line order mine theirs
    (by rw [here, there]; exact changed)
  rw [here] at closed
  refine ⟨old, sr, here, pooled, epochs, closed, fun later => ?_⟩
  obtain ⟨bounded, silent, never⟩ := refused later
  rw [here] at bounded silent
  exact ⟨bounded, silent, never⟩

/-! ## The seats, from the epochs that the heads record -/

/-- What the store returned at `s`: an object that the register held, decoded to what its swap wrote. `epoch S` is the
epoch recorded by the head that installed `S`, `key` names the writers of the model and `owner` the public keys. -/
structure Shown {K : Type} (s : Sys Nat W R X) (key : W → Nat) (owner : K → Nat) (epoch : Nat → Nat) (pool : Nat)
    (inPool : Bool) (recorded : Nat) (hot : Option (Multi.SeatOwnership.HotHead K)) : Prop where
  pool : inPool = true → s.group = pool
  head : ∀ h, hot = some h → s.head = .hot h.segment ∧ recorded = epoch h.segment ∧
    ∃ g, s.gen h.segment = some g ∧ owner h.writer = key g.writer

/-- An authentic read speaks of the history whose epochs are the recorded ones. -/
theorem Shown.reads {K : Type} (hash : ChainInjective H) {key : W → Nat} {s : Sys Nat W R X}
    (reach : Reachable H d0 s) (x : RTDB.Log.Logkeeper.Prefix H d0 key s) {owner : K → Nat} {epoch : Nat → Nat}
    (epochs : ∀ S i, s.installed S = some i → x.tenure.epochOf S = epoch S) {pool recorded : Nat} {inPool : Bool}
    {hot : Option (Multi.SeatOwnership.HotHead K)} (shown : Shown s key owner epoch pool inPool recorded hot) :
    Multi.SeatOwnership.Reads x.tenure owner pool inPool recorded hot := by
  refine ⟨shown.pool, fun h found => ?_⟩
  obtain ⟨head, epochIs, g, gen, writer⟩ := shown.head h found
  have ok := (reachable_inv hash reach).head_ok
  unfold HeadOk at ok
  rw [head] at ok
  obtain ⟨i, installed⟩ := ok.1
  exact ⟨head, (RTDB.Log.RecordedEpochs.owner_of_genesis x installed gen).trans writer.symm,
    (epochs h.segment i installed).trans epochIs.symm⟩

/-- The run of a native execution whose heads follow the rule of `sealed_epoch` is one installed history with the
recorded epochs. -/
theorem recorded_timeline (hash : ChainInjective H) {key : W → Nat} (keyInj : ∀ w1 w2, key w1 = key w2 → w1 = w2)
    {number epoch : Nat → Nat} (rise : ∀ v w, v < w → number v < number w) {t : Execution W R X}
    {G : Nat → Ledger Nat R X} {n : Nat} (b : Built H d0 t n G)
    (records : RTDB.Log.RecordedEpochs.Recorded number epoch (inRun t G n)) :
    ∃ line : Timeline H d0 key (fun i => inRun t G (min i n)),
      ∀ i S k, (inRun t G (min i n)).installed S = some k → (line.prefixAt i).tenure.epochOf S = epoch S :=
  RTDB.Log.RecordedEpochs.timeline_of_records (states := fun i => inRun t G (min i n)) hash keyInj rise
    (b.reachable (Nat.min_le_right 0 n))
    (fun i => b.between (by omega : min i n ≤ min (i + 1) n) (Nat.min_le_right (i + 1) n))
    (fun i => records.backs hash (b.reachable (Nat.min_le_right i n))
      (b.between (Nat.min_le_right i n) (Nat.le_refl n)))

/-- **Writer replacement, with the epochs that the heads record.** `writer_replacement` gives some installed history. This
one has the recorded epochs, so a decoded head and a request speak of it. -/
theorem writer_replacement_by_records {t : Execution W R X} (native : Native H d0 t) (hash : ChainInjective H)
    {key : W → Nat} (keyInj : ∀ w1 w2, key w1 = key w2 → w1 = w2) {number epoch : Nat → Nat}
    (rise : ∀ v w, v < w → number v < number w) {n : Nat} (length : n ≤ t.length)
    (records : ∀ G, Built H d0 t n G → RTDB.Log.RecordedEpochs.Recorded number epoch (inRun t G n)) :
    ∃ G, Built H d0 t n G ∧
      (∃ line : Timeline H d0 key (fun i => inRun t G (min i n)),
        ∀ i S k, (inRun t G (min i n)).installed S = some k → (line.prefixAt i).tenure.epochOf S = epoch S) ∧
      ∀ (w : Setting Nat W R D X) (x : _root_.Logkeeper.ReplacedWriter.Trace Nat W R D X) (a e : Nat),
        Places w t G a e n → LogkeeperOwes H d0 t G n w x → DeploymentOwes H d0 w x → RtdbOwes H d0 x.calls →
        Available w → ∀ first second, w.genesis.base ≤ first → first < second →
          (w.heard first ∨ Committed w.now w.S first) → (w.heard second ∨ Committed w.now w.S second) →
          Replaced H d0 w first second := by
  obtain ⟨G, b, _, replaced⟩ := writer_replacement native hash keyInj length
  exact ⟨G, b, recorded_timeline hash keyInj rise b (records G b), replaced⟩

/-- **A replaced writer is refused, from what the register recorded.** `replaced_writer_is_refused` with the history
built from the records, so each observation needs only what the store promises (`Shown`). -/
theorem replaced_writer_is_refused_by_records {K : Type} [DecidableEq K] (hash : ChainInjective H) {key : W → Nat}
    (keyInj : ∀ w1 w2, key w1 = key w2 → w1 = w2) {number epoch : Nat → Nat}
    (rise : ∀ v w, v < w → number v < number w) {t : Execution W R X} {G : Nat → Ledger Nat R X} {n : Nat}
    (b : Built H d0 t n G) (records : RTDB.Log.RecordedEpochs.Recorded number epoch (inRun t G n)) {i j : Nat}
    (order : i ≤ j) {owner : K → Nat} {first second : Multi.SeatOwnership.HotHead K}
    {poolA poolB recordedA recordedB epochA epochB : Nat} {inA inB scopedA scopedB : Bool}
    {seatA seatB : Multi.SeatOwnership.SeatName K} {occupiedA occupiedB : Option Nat}
    (shownA : Shown (inRun t G (min i n)) key owner epoch poolA inA recordedA (some first))
    (namedA : Multi.SeatOwnership.names inA scopedA recordedA epochA (some first) seatA = true)
    (servesA : Multi.SeatOwnership.serves occupiedA (some epochA) = true)
    (shownB : Shown (inRun t G (min j n)) key owner epoch poolB inB recordedB (some second))
    (namedB : Multi.SeatOwnership.names inB scopedB recordedB epochB (some second) seatB = true)
    (servesB : Multi.SeatOwnership.serves occupiedB (some epochB) = true)
    (changed : first.segment ≠ second.segment) :
    ∃ (old : Writer.Tenure.Grant) (sr : SealRec Nat), old.segment = first.segment ∧ old.pool = poolA ∧
      (scopedA = true → occupiedA = some old.epoch) ∧
      (inRun t G (min j n)).sealed first.segment = some sr ∧
      ∀ {v : Sys Nat W R X}, Steps H d0 (inRun t G (min j n)) v →
        (∀ q, Committed v first.segment q → q ≤ sr.E) ∧ ¬ Writer.Tenure.FreshQuorum v first.segment ∧
        ∀ wv : Export.WriterFaithfulTenure v, Multi.SeatOwnership.Installed wv old → False := by
  obtain ⟨line, epochs⟩ := recorded_timeline hash keyInj rise b records
  exact replaced_writer_is_refused hash b line order
    (shownA.reads hash (b.reachable (Nat.min_le_right i n)) (line.prefixAt i) (epochs i)) namedA servesA
    (shownB.reads hash (b.reachable (Nat.min_le_right j n)) (line.prefixAt j) (epochs j)) namedB servesB changed

/-! ## The successor-cut contract -/

/-- **RTDB's contract on every route, from the run.** A won seal ends at or after every position that a quorum had
admitted, so a held batch that the seal ends at bounds what the old writer acknowledged. `ends` is Logkeeper's: a
seal that recovers a held batch ends at that batch. -/
theorem contract_of_run {t : Execution W R X} (native : Native H d0 t) (hash : ChainInjective H) {e : Nat}
    (inside : e < t.length) {q S E : Nat} {F : Nat → Bool} {nx : Next R} {destination : Nat}
    (won : t.event e = .seal q S F E nx destination) {M : Type}
    {r : _root_.Logkeeper.SuccessorCut.Replacement M} {route : SuccessorCut.Route}
    (acked : Committed (t.state e) S r.acked) (ends : ∀ h, route.held = some h → E = h) :
    _root_.Logkeeper.SuccessorCut.ConsumerContract r route.held route.entry :=
  ⟨SuccessorCut.onlySeal route, fun h held =>
    Nat.le_trans (seal_keeps_admitted native hash inside won acked) (Nat.le_of_eq (ends h held))⟩

#print axioms replaced_of_built
#print axioms writer_replacement
#print axioms replaced_seat_is_refused
#print axioms replaced_writer_is_refused
#print axioms Shown.reads
#print axioms recorded_timeline
#print axioms writer_replacement_by_records
#print axioms replaced_writer_is_refused_by_records
#print axioms contract_of_run

end RTDB.System.WriterReplacement
