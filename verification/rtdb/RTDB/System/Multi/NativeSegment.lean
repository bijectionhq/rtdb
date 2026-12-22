import RTDB.System.Multi.FrozenPredecessor
import RTDB.System.Multi.NativeControl
import RTDB.System.Multi.ServingAuthority
import Logkeeper.RecurringPublication

set_option autoImplicit false

namespace RTDB.System.Multi.NativeSegment

open _root_.Logkeeper.Ideal _root_.Logkeeper.ControlPackets
open _root_.Logkeeper.RecurringPublication (attested attest)
open NativeControl (Encoding Slot)
open FrozenPredecessor (segmentOpening startWriter completed Cut)
open ServingAuthority (Current Eligible permits)

variable {V : Type}

abbrev Keeper (V : Type) := Sys Nat Nat (Slot V) Nat

/-- Like the other singleton controls, the carrier forgets the section.
The boundary carries a fence end and optional transaction, never an Own seal. -/
def frame (e : Encoding V) (stop : Nat) (prev : Slot V) : Core.Framed V :=
  ⟨stop+1, ⟨(prev.map fun f => f.stored.digest).getD (HistoryA.digest 0), none⟩,
    ⟨.batch ⟨e.time (stop+1), [], none, none⟩, HistoryA.digest (stop+1)⟩⟩

def row (e : Encoding V) (rows : List (Slot V)) (n : Nat) : Slot V :=
  some (frame e n rows.getLast?.join)

/-- The applied prefix is sampled at segment_opening.
The second sample at cut_boundary must still name that same physical end. -/
noncomputable def select (e : Encoding V) (rows : List (Slot V)) (s : Keeper V) (S T : Nat)
    (live : Repr.Flush.State Core.Time) : Option (Cut × Slot V) := do
  let sr ← s.sealed S
  let g ← s.gen T
  let cut ← startWriter .segment g.base sr.E rows.length (s.wlen T) live
  return (cut, row e rows cut.stop)

def after (e : Encoding V) (rows : List (Slot V)) (s : Keeper V)
    (T n : Nat) (votes : Nat → Bool) :=
  report s T n (row e rows n) votes

structure Opened (e : Encoding V) (rows : List (Slot V)) (s : Keeper V)
    (S T epoch time n : Nat) (g : Genesis Nat Nat) (votes : Nat → Bool) : Prop where
  length : rows.length = n
  link : ∃ f, rows.getLast? = some (some f) ∧ history s n = some f
  selection : ∀ live, select e rows s S T live = some (⟨n, completed live⟩, row e rows n)
  base : g.base = n+1
  path : Steps HistoryA.hash [] s (after e rows s T n votes)
  slot : (after e rows s T n votes).log T (n+1) = row e rows n
  ack : Acked (after e rows s T n votes) T (n+1)
  ready : Ready (after e rows s T n votes) T epoch time (n+1) g votes
  commit : («seal» HistoryA.hash [] s T n (row e rows n)).commit < n+1 ∧
    (attested HistoryA.hash [] s T n (row e rows n) votes).commit = n+1
  installed : let b := attested HistoryA.hash [] s T n (row e rows n) votes
    (Evidence.committed T b).Installed HistoryA.hash [] (after e rows s T n votes) (n+1) b.chain
  resumed : segmentOpening .segment g.base n ((after e rows s T n votes).wlen T) =
    some .written
  shift : (after e rows s T n votes).wlen T + 2 = rows.length + 3

variable {s : Keeper V} {S T epoch time n writer : Nat} {g : Genesis Nat Nat}
  {votes : Nat → Bool} {e : Encoding V} {rows : List (Slot V)}

/-- The winning hot transition fixes the predecessor, its sealed end and the base.
The applied length and live writer cursor are independent observations. -/
theorem openFresh (e : Encoding V) (rows : List (Slot V)) (reach : Reachable HistoryA.hash [] s)
    (won : _root_.Logkeeper.HotPublication.Opened HistoryA.hash [] s S T n epoch writer)
    (sync : Ready s T epoch time n g votes) (length : rows.length = n)
    (room : n+1 ≤ g.lastAllowed)
    (link : ∃ f, rows.getLast? = some (some f) ∧ history s n = some f) :
    Opened e rows s S T epoch time n g votes := by
  obtain ⟨gen, found, _, base⟩ := won.genesis
  have same := Option.some.inj (found.symm.trans sync.gen)
  subst gen
  obtain ⟨sr, sealedAt, stop⟩ := won.sealedAt HistoryA.inj
  obtain ⟨path, _, ack, prior, counted, installed⟩ :=
    attest HistoryA.inj reach sync (row e rows n) room
  have next := sync.advance (row e rows n)
  refine ⟨length, link, ?_, base, path, sync.slot _, ack, next, ⟨prior, counted⟩, installed, ?_, ?_⟩
  · intro live
    simp [select, sealedAt, sync.gen, startWriter, segmentOpening, FrozenPredecessor.cutBoundary,
      length, base, stop, sync.tip, Nat.not_succ_le_self]
  · unfold after
    rw [next.tip, base]
    simp [segmentOpening]
  · unfold after
    rw [next.tip, length]

/-- Open from the page replay actually verified. Its proof walks place the last row on
the installed history, so only its start, length and last row are observed. A page
short of the sealed end opens nothing (`refused`). -/
theorem openPage (e : Encoding V) (reach : Reachable HistoryA.hash [] s)
    (won : _root_.Logkeeper.HotPublication.Opened HistoryA.hash [] s S T n epoch writer)
    (sync : Ready s T epoch time n g votes) (room : n+1 ≤ g.lastAllowed)
    (page : Log.Logkeeper.VerifiedPage HistoryA.hash [] s) (start : page.after = 0)
    (length : page.records.length = n) {f : Core.Framed V}
    (last : page.records.getLast? = some (some f)) :
    Opened e page.records s S T epoch time n g votes := by
  have inside : n - 1 < page.records.length := by
    cases rows : page.records with
    | nil => rw [rows] at last; cases last
    | cons r rest => rw [rows, List.length_cons] at length; rw [List.length_cons]; omega
  have placed := (Log.Logkeeper.page_record_committed HistoryA.inj reach page (n-1) inside).1
  have position : page.after + (n-1) + 1 = n := by omega
  rw [position] at placed
  have final : page.records[n-1] = some f := by
    rw [List.getLast?_eq_getElem?, length, List.getElem?_eq_getElem inside] at last
    exact Option.some.inj last
  exact openFresh e page.records reach won sync length room ⟨f, last, placed.trans final⟩

/-- For well-formed genesis the end accessor in Rust computes base - 1.
Borrowing the stand instead of cloning its segment therefore preserves
all three successes as well as ROOT_UNSETTLED. -/
theorem inspection (prior : FrozenPredecessor.Prior) (stop applied : Nat) :
    segmentOpening prior (stop+1) ((stop+1)-1) applied =
      segmentOpening prior (stop+1) stop applied ∧
    (segmentOpening prior (stop+1) stop applied = none ↔ applied < stop) := by
  refine ⟨rfl, ?_⟩
  by_cases written : stop+1 ≤ applied
  · simp [segmentOpening, written, show ¬ applied < stop by omega]
  by_cases same : applied = stop
  · cases prior <;> simp [segmentOpening, same, Nat.not_succ_le_self]
  · simp [segmentOpening, written, same, show applied < stop by omega]

theorem refused (n : Nat) (live : Repr.Flush.State Core.Time) :
    segmentOpening .segment (n+2) (n+1) n = none ∧
    startWriter .segment (n+1) n n (n+1) live = none ∧
    startWriter .segment (n+1) n (n+1) (n+1) live = none := by
  simp [startWriter, segmentOpening, FrozenPredecessor.cutBoundary, Nat.not_succ_le_self]

variable (h : Opened e rows s S T epoch time n g votes)

include h

/-- Replaying the counted frame suffices even after losing its reply.
A second inspection cannot select another boundary on this segment. -/
theorem Opened.noRepeat (live : Repr.Flush.State Core.Time) :
    let t := after e rows s T n votes
    let replayed := rows ++ [t.log T (n+1)]
    segmentOpening .segment g.base n replayed.length = some .written ∧
      startWriter .segment g.base n replayed.length (t.wlen T) live = none := by
  intro t replayed
  have length : replayed.length = n+1 := by simp [replayed, h.length]
  rw [length, h.base]
  simp [startWriter, segmentOpening]

/-- The selected section and the counted carrier play different roles.
Replay checks the exact optional version against its own clock. Matching
history and absorbed frontier suffice to recover the writer's full key,
even if the reply is lost. No second boundary can be opened. -/
theorem Opened.boundary {writer reader : Repr.Flush.State Core.Time}
    {journal : List (Nat × Core.Time)}
    (written : Repr.Flush.Reached Core.Time writer journal)
    (restored : Repr.Flush.Reached Core.Time reader journal)
    (same : reader.absorbed = writer.absorbed) (recorded : Option Nat) :
    let t := after e rows s T n votes
    let replayed := rows ++ [t.log T (n+1)]
    let key := journal.getLast?.filter (fun k => writer.absorbed < k.1)
    select e rows s S T writer = some (⟨n, key.map Prod.fst⟩, t.log T (n+1)) ∧
    FrozenPredecessor.observe (t.log T (n+1)) = some none ∧
    FrozenPredecessor.replayBoundary reader recorded =
      (if recorded = key.map Prod.fst then some key else none) ∧
    FrozenPredecessor.replayBoundary reader (completed writer) = some key ∧
    segmentOpening .segment g.base n replayed.length = some .written ∧
    startWriter .segment g.base n replayed.length (t.wlen T)
      (FrozenPredecessor.tick reader none) = none := by
  intro t replayed key
  have stamp : completed writer = key.map Prod.fst :=
    (FrozenPredecessor.boundary_exact written recorded).1
  have check (v : Option Nat) : FrozenPredecessor.replayBoundary reader v =
      (if v = key.map Prod.fst then some key else none) := by
    simpa only [key, same] using (FrozenPredecessor.boundary_exact restored v).2
  refine ⟨?_, ?_, check _, by rw [check, stamp, ite_eq_left rfl], h.noRepeat _⟩
  · dsimp only [t]
    rw [h.selection, stamp, h.slot]
  · dsimp only [t]
    rw [h.slot]
    rfl

/-- At the History A offset, reading the actual predecessor packets supplies
the journal and its length. A counted boundary contributes a control, hence
one version and no new batch. This projection still requires the separate
section bytes and evidence that the file publication covers its prefix. -/
theorem Opened.fromPackets {times : List (Option Core.Time)}
    (read : rows.mapM FrozenPredecessor.observe = some times)
    (flushed : Nat) (bounded : flushed ≤ n + FrozenPredecessor.source.basis.offset)
    (material : Core.Time → Nat)
    (durable : ∀ key ∈ (FrozenPredecessor.live times).live, key.1 ≤ flushed → flushed ≤ material key.2)
    (recorded : Option Nat) :
    let t := after e rows s T n votes
    let replayed := rows ++ [t.log T (n+1)]
    let seen := (FrozenPredecessor.live times).absorb flushed
    let restored := (FrozenPredecessor.live (times ++ [none])).absorb flushed
    let journal := FrozenPredecessor.batches FrozenPredecessor.source.basis.offset times
    let key := journal.getLast?.filter (fun k => flushed < k.1)
    select e rows s S T seen = some (⟨n, key.map Prod.fst⟩, t.log T (n+1)) ∧
    replayed.mapM FrozenPredecessor.observe = some (times ++ [none]) ∧
    restored.head = n+1 + FrozenPredecessor.source.basis.offset ∧
    FrozenPredecessor.replayBoundary seen recorded =
      (if recorded = key.map Prod.fst then some key else none) ∧
    FrozenPredecessor.replayBoundary seen (completed seen) = some key ∧
    segmentOpening .segment g.base n replayed.length = some .written ∧
    startWriter .segment g.base n replayed.length (t.wlen T) restored = none := by
  intro t replayed seen restored journal key
  have length := (RecoveredImage.opened_length _ read).trans h.length
  have frontier := FrozenPredecessor.live_frontier times
  have reached : Repr.Flush.Reached Core.Time seen journal :=
    (FrozenPredecessor.live_reached times).absorb flushed
      (by rw [frontier.2]; exact Nat.zero_le _)
      (by rw [frontier.1, length]; exact bounded) material durable
  obtain ⟨selected, control, checked, recovered, written, once⟩ :=
    h.boundary reached reached rfl recorded
  have advance : restored = FrozenPredecessor.tick seen none := by
    simp only [restored, seen, FrozenPredecessor.live, List.foldl_append]
    rfl
  refine ⟨selected, ?_, ?_, checked, recovered, written, by rw [advance]; exact once⟩
  · simp [replayed, t, read, control]
  · change (FrozenPredecessor.live (times ++ [none])).head = _
    rw [(FrozenPredecessor.live_frontier _).1, List.length_append, length]
    rfl

#print axioms Opened.fromPackets
#print axioms Opened.boundary

theorem Opened.foreign {other : Core.Framed V}
    (different : history s n ≠ some other) : rows.getLast? ≠ some (some other) := by
  obtain ⟨f, last, native⟩ := h.link
  intro replacement
  exact different (native.trans (Option.some.inj (last.symm.trans replacement)))

theorem Opened.physical :
    (after e rows s T n votes).log T g.base = some (frame e n (history s n)) ∧
    FrozenPredecessor.observe ((after e rows s T n votes).log T g.base) = some none := by
  obtain ⟨f, last, native⟩ := h.link
  rw [h.base, h.slot, native]
  unfold row
  rw [last]
  exact ⟨rfl, rfl⟩

/-- A completed keyed batch, including a declined decision with no edits,
sets the boundary's high water mark unless already absorbed.
The carrier alone cannot recover this singleton section. -/
theorem Opened.keyed (basis : StreamBasis) (before : Repr.Flush.State Core.Time)
    {t : Core.Time} (batch : FrozenPredecessor.observe (history s n) = some (some t))
    (current : before.head + 1 = n + basis.offset) :
    let replayed := FrozenPredecessor.tick before (some t)
    let hi := if before.absorbed < n + basis.offset then some (n + basis.offset) else none
    select e rows s S T replayed = some (⟨n, hi⟩, row e rows n) ∧
      startWriter .segment g.base n rows.length (replayed.head - basis.offset) replayed =
        some ⟨n, hi⟩ ∧
      FrozenPredecessor.observe rows.getLast?.join = some (some t) ∧
      (FrozenPredecessor.tick replayed none).live = replayed.live := by
  intro replayed hi
  obtain ⟨f, last, native⟩ := h.link
  rw [native] at batch
  rw [h.selection, last]
  have stamp : completed replayed = hi := by
    simp only [replayed, FrozenPredecessor.completed_tick, current, hi]
  have atTip : replayed.head - basis.offset = n := by
    change before.head + 1 - basis.offset = n
    rw [current, Nat.add_sub_cancel]
  refine ⟨by rw [stamp], ?_, batch, rfl⟩
  rw [h.base, h.length, atTip]
  simp [startWriter, segmentOpening, FrozenPredecessor.cutBoundary, Nat.not_succ_le_self, stamp]

/-- Serving requires the actual post-open calls and a current grant.
A prior reservation can displace the next physical claim. -/
theorem Opened.seated {E : Type} (basis : StreamBasis) (reserved : Nat)
    (current : Current) (db : Compose.DatabaseId) (id : Compose.SessionId)
    (ledger : RecoveredImage.Ledger) (send : WriterOpening.Reporter E)
    (sample : RecoveredImage.Ledger → Except E Due.Report.Input) (input : Due.Report.Input)
    (sampled : sample ledger = .ok input)
    (reported : send ⟨epoch, .sealed (n+1)⟩ (Due.Report.derive input .serving) = .ok ()) :
    permits basis epoch ((after e rows s T n votes).wlen T) reserved
      (n+1 + basis.offset) (n+2) (.ok ledger) (some send) sample (current db id epoch) ↔
      (reserved ≤ n+1 + basis.offset ∧ n+1 + basis.offset < 18446744073709551615) ∧
        Eligible current db id epoch := by
  rw [h.ready.tip, ServingAuthority.permits_iff, StreamBasis.contiguous_grant]
  simp [WriterOpening.postOpen, sampled, reported]

theorem Opened.failed {E : Type} (basis : StreamBasis) (reserved version next : Nat)
    (current : Current) (db : Compose.DatabaseId) (id : Compose.SessionId)
    (ledger : RecoveredImage.Ledger) (send : WriterOpening.Reporter E)
    (sample : RecoveredImage.Ledger → Except E Due.Report.Input) (input : Due.Report.Input)
    (err : E) (sampled : sample ledger = .ok input)
    (failed : send ⟨epoch, .sealed (n+1)⟩ (Due.Report.derive input .serving) = .error err) :
    ¬ permits basis epoch ((after e rows s T n votes).wlen T) reserved version next
      (.ok ledger) (some send) sample (current db id epoch) := by
  rw [h.ready.tip]
  exact ServingAuthority.failedReport ledger send input err sampled failed

/-- The writer may order a claim and application while the boundary is
pending. Its next flush cannot emit Own at the following position.
This is the writer guard, stronger than Schedule.verify on a bare cut. -/
theorem Opened.pending (w : Schedule.W) (claimTime : Nat) (application : Schedule.Decision)
    (atEnd : w.rs.lsn = rows.length) :
    let opened := Schedule.absorb w.rs .boundary
    let claimed := Schedule.absorb opened (.tx (.at .claim claimTime))
    let applied := Schedule.absorb claimed (.tx application)
    opened.lsn = (after e rows s T n votes).wlen T ∧
    applied.lsn = n+3 ∧ applied.cut = some ⟨n, w.rs.stamp, true⟩ ∧
    Schedule.W.onFlush Schedule.fixed { w with rs := applied } = { w with rs := applied } := by
  intro opened claimed applied
  have tip := atEnd.trans h.length
  rw [h.ready.tip]
  simp [opened, claimed, applied, Schedule.absorb, Schedule.W.onFlush, tip]

theorem Opened.atThirty (tip : n = 30) :
    let t := after e rows s T n votes
    t.wlen T = 31 ∧ HistoryA.basis.version (t.wlen T + 1) = some 72 ∧
    HistoryA.basis.version (t.wlen T + 2) = some 73 ∧
    HistoryA.basis.version (t.wlen T + 2) ≠ some 72 := by
  intro t
  have cursor : t.wlen T = 31 := h.ready.tip.trans (congrArg Nat.succ tip)
  rw [cursor]
  exact ⟨rfl, rfl, rfl, by decide⟩

end RTDB.System.Multi.NativeSegment
