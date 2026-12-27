import RTDB.System.Multi.FreshFlush
import RTDB.System.Multi.RestartContract

set_option autoImplicit false

namespace RTDB.System.Multi.FreshJournal

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export
open _root_.Logkeeper.Composition
open RTDB.Log.RootStore (RootRef)
open ThirdTenure (Keeper Synchronized)
open RepeatedFaults (reported24)
open RootPublication (Reservation Checks Publication)
open FreshFlush (plan tip29)
open RecoveredImage
open RTDB.Core.Resolve

noncomputable section
set_option maxRecDepth 32768
set_option maxHeartbeats 8000000

variable {R : Type} {s : Keeper R}

/-- The extra report occupies 25 even though the frozen image ends at 24.
The two histories share the repair law, but have different copy lengths. -/
theorem ordinary29 (h : ThirdTenure.Input s 22) (claim data own a b pub cover : R) :
    RestartContract.CoverResult s (tip29 (reported24 s claim data) own a b pub cover) 29 :=
  RestartContract.coverReport h
    (fun | 23 => claim | 24 => data | 25 => own | 26 => a | 27 => b | _ => pub)
    6 cover (by decide) (by decide)

/-- Read from the live voter before the wipes.
A certificate surviving the interrupted copy does not give a new direct read. -/
theorem page29 (h : ThirdTenure.Input s 22) (claim data own a b pub cover : R) :
    ∃ page : Log.Logkeeper.VerifiedPage HistoryA.hash []
        (tip29 (reported24 s claim data) own a b pub cover),
      page.after = 24 ∧ page.records = [own, a, b, pub, cover] ∧
      page.checkpoint.through = 29 := by
  obtain ⟨hand, hot, direct, _, _, _, _, _, _, cp, endAt, valid, _⟩ :=
    ordinary29 h claim data own a b pub cover
  obtain ⟨page, named, offset, _, rows⟩ :=
    LossInquiry.readablePage hand.reached valid (Nat.le_of_eq endAt.symm) (by decide : 24 ≤ 29) direct
      (fun _ _ _ _ => by simp [history, hot])
  obtain ⟨time, ready⟩ := ThirdTenure.initial h
  have active : Synchronized (reported24 s claim data) 22 24 :=
    ⟨time, (ready.advance claim).advance data⟩
  obtain ⟨_, _, _, _, _, _, h25, h26, h27, h28, h29⟩ :=
    FreshFlush.packets active own a b pub cover
  have hRecs : (List.range' (24 + 1) (29 - 24)).map
      (history (tip29 (reported24 s claim data) own a b pub cover)) =
      [own, a, b, pub, cover] := by
    change [history _ 25, history _ 26, history _ 27, history _ 28, history _ 29] = _
    rw [h25, h26, h27, h28, h29]
  exact ⟨page, offset, rows.trans hRecs, (congrArg Checkpoint.through named).trans endAt⟩

open _root_.Logkeeper.ControlPackets (report)
open _root_.Logkeeper.RecurringPublication (attested)
open FreshFlush (owner tableOf sectionOf)

/-- Produce the control bodies and the authenticated delivery together.
The owner is retained at emission. Position alone cannot recover erased bodies. -/
theorem issuedPage (h : ThirdTenure.Input s 22) (claim data : R)
    (codec : ProducedSuffix.Codec R) (live : Repr.Flush.State Core.Time)
    (head : live.head = 63) (absorbed : live.absorbed ≤ live.head)
    (left right : Repr.Catalog.Publication) (digest : Nat) :
    let start := report (ThirdTenure.installed s 22) 3 22 claim HistoryA.votes
    let batch := attested HistoryA.hash [] start 3 23 data HistoryA.votes
    let id := (plan digest).id
    let own := codec.putCut 25 data 64 batch
    let a := codec.putTable 26 own 0 left
    let b := codec.putTable 27 a 3 right
    let pub := codec.putSection 28 b (.publish id 64)
    let cover := codec.putSection 29 pub (.cover id 28)
    let t := reported24 s claim data
    let u := tip29 t own a b pub cover
    let o := owner codec data batch left right digest
    (Evidence.committed 3 batch).Installed HistoryA.hash [] t 24 batch.chain ∧
    FrozenPredecessor.completed (FrozenPredecessor.tick live (some 24)) = some 64 ∧
    Synchronized u 22 29 ∧
    codec.read o (history u 25) = some (.cut (64, batch)) ∧
    tableOf codec o (history u 26) = some 0 ∧ tableOf codec o (history u 27) = some 3 ∧
    sectionOf codec o (history u 28) = some (.publish id 64) ∧
    sectionOf codec o (history u 29) = some (.cover id 28) ∧
    ∃ page : Log.Logkeeper.VerifiedPage HistoryA.hash [] u,
      page.after = 24 ∧ page.records = [own, a, b, pub, cover] ∧
      page.checkpoint.through = 29 := by
  intro start batch id own a b pub cover t u o
  obtain ⟨step, ready, _⟩ := ThirdTenure.packet (ThirdTenure.initial h) claim (by decide)
  have reached := step.reachable ((ThirdTenure.path h).reachable h.reached)
  obtain ⟨installed, _, completed, _, _, _, sync, _, cut, first, second, written, closed, _⟩ :=
    FreshFlush.issued reached ready data codec live head absorbed left right digest
  obtain ⟨frozen, one, two, publish, coverage⟩ :=
    FreshFlush.decoded codec data batch left right digest
  exact ⟨installed, completed, sync, (congrArg (codec.read o) cut).trans frozen,
    (congrArg (tableOf codec o) first).trans one, (congrArg (tableOf codec o) second).trans two,
    (congrArg (sectionOf codec o) written).trans publish,
    (congrArg (sectionOf codec o) closed).trans coverage,
    page29 h claim data own a b pub cover⟩

/-- Reports grow both voters without moving the installed epoch or unlocking
the sealed predecessor. The remaining 42 positions are segment room only. -/
theorem boundary (h : ThirdTenure.Input s 22) (claim data own a b pub cover : R) :
    let t := tip29 (reported24 s claim data) own a b pub cover
    t.ver = 3 ∧ t.acc 1 3 = 29 ∧ t.acc 2 3 = 29 ∧
    (Successor.genesis (3 : Nat) 22 49).lastAllowed - t.wlen 3 = 42 ∧
    (∀ p, Committed t 2 p ↔ p ≤ 22) ∧ Acked t 2 22 ∧
    Agree (history t) (history s) 22 ∧ ¬ Committed t 2 23 := by
  intro t
  obtain ⟨_, _, _, _, fork, _⟩ := ordinary29 h claim data own a b pub cover
  obtain ⟨closed, ack, hPrefix, _⟩ := ThirdTenure.predecessor h fork.prefixPathToTip
  obtain ⟨time, ready⟩ := ThirdTenure.initial h
  have active : Synchronized (reported24 s claim data) 22 24 :=
    ⟨time, (ready.advance claim).advance data⟩
  obtain ⟨_, ⟨_, last⟩, _⟩ := FreshFlush.packets active own a b pub cover
  exact ⟨last.version, last.first, last.second, by rw [last.tip]; rfl, closed, ack, hPrefix,
    fun bad => (by decide : ¬ 23 ≤ 22) ((closed 23).mp bad)⟩

open RegisteredPublication.Installation (reserve frozen secondFile published28)

def tables : Reservation 3 25 := reserve frozen 25 rfl rfl
def publish : Reservation 3 27 := reserve secondFile 27 rfl rfl
def coverage : Reservation 3 28 := reserve published28 28 rfl rfl

variable {V A : Type} {states : Nat → Keeper R} {key : Nat → Nat}
  {line : Log.Logkeeper.Timeline HistoryA.hash [] key states}
  {src : Source R V A} {store : Store A (List R)} {i j digest : Nat}
  {image : Image A} {ref : RootRef Nat (List R)} {own a b pub cover : R}

/-- The commit at 29 supplies the rows, independently of the later
inventory observation. A missing promotion cannot supply the sample. -/
def issue (ready : Synchronized (states i) 22 24)
    (later : i ≤ j) (tip : states j = tip29 (states i) own a b pub cover)
    (evidence : Evidence (List R))
    (installed : evidence.Installed HistoryA.hash [] (states i) 24 ref.chain)
    (mapped : src.basis.version 24 = some 64) (bounded : ref.lastMasking ≤ 24)
    (emitted : ref = ⟨src.db, 24, ref.chain,
      store.hash (header store image 24 64 ref.lastMasking), ref.lastMasking⟩)
    (canonical : store.validHeader (header store image 24 64 ref.lastMasking))
    (encoded : store.validPages (writePages image))
    (tag : List R → Nat) (named : tag (store.digest (writePages image)) = digest)
    (checks : Checks) (accepted : checks.accepts = true)
    (tables : Reservation 3 25) (publish : Reservation 3 27) (coverage : Reservation 3 28)
    (table : R → Option Nat) (first : table a = some 0) (second : table b = some 3)
    (decode : R → Option NativePublication.Positioned.Section)
    (written : decode pub = some (.publish (plan digest).id 64))
    (closed : decode cover = some (.cover (plan digest).id 28))
    (prior : NativePublication.Tagged (List R)) (current : prior.value.epoch ≤ 3)
    (free : (prior.value.roots 24).winner = none)
    (sample : store.register src.db 24 =
      ((plan digest).finish (store.digest (writePages image)) prior checks).value.roots 24) :
    Publication line src store i (plan digest) image ref := by
  have sent := FreshFlush.packets ready own a b pub cover
  dsimp only at sent
  rw [← tip] at sent
  obtain ⟨_, _, committed, _, _, hot, _, rows⟩ := sent
  exact RegisteredPublication.issueAt (line := line) (src := src) (store := store)
    (image := image) (ref := ref) (digest := digest) 25 (by decide) later hot committed rows
    evidence installed mapped bounded emitted canonical encoded tag named checks accepted
    tables publish coverage table first second decode written closed prior current free sample

end
end RTDB.System.Multi.FreshJournal
