import RTDB.Log.Contract
import Logkeeper.Keeper.DoubleBuffer
import Logkeeper.Keeper.Queue
import RTDB.System.Multi.FreshJournal
import RTDB.System.Multi.FreshRegister

set_option autoImplicit false

namespace RTDB.System.Multi.FreshDelivery

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export
open _root_.Logkeeper.Composition
open RTDB.Log.RootStore (RootRef)
open _root_.Logkeeper.Keeper.DoubleBuffer (Barriers Flight Install Queue Queue.finishFlight learned)
open RecoveredImage
open ThirdTenure (Keeper)
open _root_.Logkeeper.ControlPackets (report)
open _root_.Logkeeper.RecurringPublication (attested)
open RegisteredPublication.Installation (checks accepted)
open RTDB.Core.Resolve

noncomputable section

variable {R V A : Type} {s : Keeper R} {states : Nat → Keeper R} {key : Nat → Nat}
  {line : Log.Logkeeper.Timeline HistoryA.hash [] key states}
  {src : Source R V A} {store : Store A (List R)}
  {i : Nat} {xs : List (Chunk V A)} {m : Material}

set_option maxRecDepth 32768
set_option maxHeartbeats 8000000

/-- SegmentScan reads the applied publication. Its pending register still
protects the catalog after the cover report and before reconciliation.
The same report supplies the page, without assuming that a local WAL sync
constitutes a quorum, or that a catalog name determines a checkpoint.
The emission owner is not a native inverse for arbitrary cold bytes.
X-3 associates a barriered signed acceptance with the retained chain.
Only the exact-end voter is considered here, without a later link. -/
theorem recover (input : ThirdTenure.Input s 22) (claim data : R)
    (codec : ProducedSuffix.Codec R) (live : Repr.Flush.State Core.Time)
    (head : live.head = 63) (absorbed : live.absorbed ≤ live.head)
    (left right : Repr.Catalog.Publication) (old : List R)
    (base : states i = RepeatedFaults.reported24 s claim data)
    {j : Nat} (later : i ≤ j)
    (prior : Run line src i 24 xs) (folded : materialize src xs = some m)
    (mapped : src.basis.version 24 = some 64) (mask : Nat) (bounded : mask ≤ 24)
    (binding : Binding store) (tag : List R → Nat)
    {q : Queue} {flight : Flight} {index member signed : Nat} {delivered : Bool}
    (ack : SignedAcceptance (List R)) (voter : HistoryA.votes ack.keeper = true)
    (covers : 29 ≤ ack.accepted) (encode : Nat → SignedAcceptance (List R) → List UInt8)
    (pushed : _root_.Logkeeper.Keeper.DoubleBuffer.Receipt.Ordered 3 (encode 3 ack) index q)
    (active : Install flight.file flight.names .active) (moved : flight.detached = q.flight)
    (reported : Receipt.reports q flight index member signed delivered = true)
    (physical : member = signed → flight.origin = q.origin → Barriers flight →
      flight.visible[index - q.durable]? = some (encode 3 ack) →
      ack.accepted ≤ (states j).acc ack.keeper 3 ∧
      ack.chain = chainTo HistoryA.hash [] (history (states j)) ack.accepted)
    (linked : Nat → List (Core.Framed V) → Bool) (frames : List (Core.Framed V))
    (items : Chunk V A) :
    let im : Image A := ⟨m, Retained.project (events xs)⟩
    let digest := tag (store.digest (writePages im))
    let start := report (ThirdTenure.installed s 22) 3 22 claim HistoryA.votes
    let batch := attested HistoryA.hash [] start 3 23 data HistoryA.votes
    let id := (FreshFlush.plan digest).id
    let own := codec.putCut 25 data 64 batch
    let a := codec.putTable 26 own 0 left
    let b := codec.putTable 27 a 3 right
    let pub := codec.putSection 28 b (.publish id 64)
    let cover := codec.putSection 29 pub (.cover id 28)
    let rows := [own,a,b,pub,cover]
    let owner := FreshFlush.owner codec data batch left right digest
    let ref : RootRef Nat (List R) :=
      ⟨src.db, 24, batch.chain, store.hash (header store im 24 64 mask), mask⟩
    let media := FreshRegister.media store src.db digest im old
    let stage := (FreshFlush.plan digest).pending (store.digest (writePages im)) (FreshRegister.prior old)
    states j = FreshFlush.tip29 (states i) own a b pub cover →
    store.validHeader (header store im 24 64 mask) → store.validPages (writePages im) →
    ∀ read : Opened store ref,
    pageFrames src.basis src.openFrame 24 rows = some frames → linked 24 frames = true →
    frames.mapM (src.codec.read src.basis) = some items →
    Multi.Record.Valid src.producer (Retained.project (events xs)) items →
    FrozenPredecessor.completed (FrozenPredecessor.tick live (some 24)) = some 64 ∧
    chainTo HistoryA.hash [] (history (states i)) 24 = ref.chain ∧
    (stage.value.roots 24).protects (store.digest (writePages im)) ∧
    (stage.value.roots 24).winner = none ∧
    (media.register src.db 24).winner = some read.fetched.bytes.catalog ∧
    read.pages = writePages im ∧
    ¬ Nonempty (Opened { media with pages := fun _ => none } ref) ∧
    (∀ other : RootRef Nat (List R), other.root ≠ ref.root →
      ¬ other.Matches store.hash store.noRoot read.fetched) ∧
    ack.accepted = 29 ∧ (states j).acc ack.keeper 3 = 29 ∧
    q.frontier = some (q.durable + q.flight.length) ∧
    q.durable ≤ index ∧ index < q.durable + q.flight.length ∧
    flight.origin = q.origin ∧ flight.visible[index - q.durable]? = some (encode 3 ack) ∧
    learned (q.finishFlight flight) (index + 1) delivered = some (index + 1) ∧
    ack.chain.head?.bind (FreshFlush.sectionOf codec owner) = some (.cover id 28) ∧
    ReadPages HistoryA.hash [] states j j 24 rows 29 ∧
    Committed (RepeatedFaults.interrupted (states j)) 3 29 ∧
    ¬ LossInquiry.DirectPage (RepeatedFaults.interrupted (states j)) 3 24 29 ∧
    LossInquiry.DirectPage (RepeatedFaults.survivor (states j) 29) 3 24 29 ∧
    ∃ ys, Run line src j 29 ys ∧ ys.flatten = xs.flatten ++ items ∧
      resumePage src.basis src.openFrame src.codec (advance src) linked 24 29 read.view rows =
        full src ys := by
  intro im digest start batch id own a b pub cover rows owner ref media stage
  intro tip canonical encoded read opened links parsed legal
  obtain ⟨time, ready⟩ := ThirdTenure.initial input
  have atBase : ThirdTenure.Synchronized (states i) 22 24 := by
    rw [base]
    exact ⟨time, (ready.advance claim).advance data⟩
  obtain ⟨installed, completed, _, _, _, _, _, atCover, deliveredPage⟩ :=
    FreshJournal.issuedPage input claim data codec live head absorbed left right digest
  have evidence : (Evidence.committed 3 batch).Installed HistoryA.hash [] (states i) 24 ref.chain := by
    rw [base]
    exact installed
  obtain ⟨_, first, second, written, closed⟩ := FreshFlush.decoded codec data batch left right digest
  let x : RootPublication.Publication line src media i (FreshFlush.plan digest) im ref :=
    FreshJournal.issue (line := line) (src := src) (store := media) (image := im)
      (ref := ref) (digest := digest) atBase later tip (.committed 3 batch) evidence mapped bounded rfl
      canonical encoded tag rfl checks accepted FreshJournal.tables FreshJournal.publish
      FreshJournal.coverage (FreshFlush.tableOf codec owner) first second
      (FreshFlush.sectionOf codec owner) written closed (FreshRegister.prior old)
      (FreshRegister.current old) (FreshRegister.free old) (FreshRegister.sample store src.db digest im old)
  have registered := RootPublication.published x
  have bound := FreshRegister.binding src.db digest im old binding
  let selected := FreshRegister.opened src.db digest im old read
  obtain ⟨won, _, pages⟩ := RootPublication.selected x bound selected
  obtain ⟨held, vacant, _⟩ := FreshRegister.«partial» store src.db digest im old
  obtain ⟨_, _, _, missing⟩ := FreshRegister.missingPages store src.db digest im old ref
  obtain ⟨frontier, same, origin, barriers, body, learnedTicket⟩ :=
    pushed.reported_member active moved reported
  have lower := (Receipt.reports_iff.mp reported).2.1
  obtain ⟨inside, _⟩ := List.getElem?_eq_some_iff.mp body
  rw [barriers.2.2, moved] at inside
  have upper : index < q.durable + q.flight.length := by omega
  obtain ⟨acceptedAt, chain⟩ := physical same origin barriers body
  rw [base] at tip
  have branches := FreshJournal.ordinary29 input claim data own a b pub cover
  have boundary := FreshJournal.boundary input claim data own a b pub cover
  rw [← tip] at deliveredPage branches atCover boundary
  have limit : (states j).acc ack.keeper 3 = 29 := by
    unfold HistoryA.votes at voter
    rcases of_decide_eq_true voter with one | two
    · rw [one]
      exact boundary.2.1
    · rw [two]
      exact boundary.2.2.1
  have exactEnd := Nat.le_antisymm (Nat.le_trans acceptedAt (Nat.le_of_eq limit)) covers
  rw [exactEnd] at chain
  have named : ack.chain.head?.bind (FreshFlush.sectionOf codec owner) = some (.cover id 28) := by
    rw [chain]
    exact atCover
  obtain ⟨_, _, _, _, _, _, committed, direct, interrupted, _⟩ := branches
  obtain ⟨page, after, records, stop⟩ := deliveredPage
  have authenticated : ReadPages HistoryA.hash [] states j j 24 rows 29 := by
    have one := ReadPages.last (states := states) (j := j) page
    rw [after, records, stop] at one
    exact one
  let delivery : RecoveredImage.Delivery line src linked 24 29 :=
    { base := read.view, i := i, xs := xs
      anchor := .winner registered bound selected prior folded
      first := j, last := j, limit := 29, bytes := rows, pages := authenticated
      later := later, terminal := rfl, frames := frames, items := items
      opened := opened, links := links, parsed := parsed, legal := legal }
  exact ⟨completed, (registered.history HistoryA.inj).2.2.1, held, vacant, won, pages, missing,
    fun other changed => read.no_swap other (.inr (.inr changed)), exactEnd, limit,
    frontier, lower, upper, origin, body, learnedTicket, named, authenticated, committed,
    interrupted, direct, delivery.agrees_split⟩

end
end RTDB.System.Multi.FreshDelivery
