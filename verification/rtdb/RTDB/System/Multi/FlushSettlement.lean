import RTDB.System.Multi.SeatedOpening
import RTDB.System.Multi.RootPublication
import RTDB.Reclaim.ReaderDuty

set_option autoImplicit false

namespace RTDB.System.Multi.FlushSettlement

open RTDB.Writer
open Core.Resolve
open RecoveredImage
open Multi.Record.ExampleA

noncomputable section

set_option maxRecDepth 8192
set_option maxHeartbeats 8000000

/- The first byte distinguishes the selected tickets only.
Only the pending domain, receipt time and physical cursor are observed here.
The full request and retry comparison remain in Retained. -/
abbrev DecisionWindow := Window.State Nat Nat

def ticket {A : Type} (tx : Retained.Tx A) : Nat :=
  (tx.request.slot.ticket.headD 0).toNat

def stage {A : Type} (s : DecisionWindow) (tx : Retained.Tx A) : DecisionWindow :=
  Window.stageDecided s (ticket tx) ⟨tx.pos, tx.time, match tx.decision with
    | .applied _ => true
    | .refused _ | .sourcesRetired => false⟩

def applied (s : DecisionWindow) : Multi.Record.Item Nat Nat Command → DecisionWindow
  | .control _ _ => { s with position := s.position + 1 }
  | .tx tx _ => Window.acknowledge (stage s tx) (ticket tx)

private theorem applied_clear (s : DecisionWindow) (item : Multi.Record.Item Nat Nat Command)
    (clear : ∀ k, s.staged k = none) : ∀ k, (applied s item).staged k = none := by
  cases item with
  | control => exact clear
  | tx tx ops =>
    intro k
    by_cases same : k = ticket tx <;>
      simp [applied, stage, Window.acknowledge, Window.stageDecided, Window.update, same, clear]

private theorem replay_clear (items : Chunk Nat Nat) (s : DecisionWindow)
    (clear : ∀ k, s.staged k = none) : ∀ k, (items.foldl applied s).staged k = none := by
  induction items generalizing s with
  | nil => exact clear
  | cons item rest ih => exact ih _ (applied_clear s item clear)

def selected : Chunk Nat Nat := front Command ++ back Command

def birth : DecisionWindow := ⟨fun _ => none, fun _ => none, 1, none⟩

def opened : DecisionWindow :=
  let six := selected.foldl applied birth
  { six with position := six.position + 1 }

/-- The actual selected read and its projected writer window.
The boundary consumes a physical position without deciding a ticket. -/
theorem retained :
    let src := sourceA (Multi.Record.ExampleA.codec Command) Multi.Record.ExampleA.producer
    WriterOpening.loadBirth src (HistoryA.packets row) (RecoveredA.retained row).records =
      some (emptyMaterial, (events [selected]).foldl Directory.step (directory (Retained.project []))) ∧
    opened.position = 8 ∧ opened.predecessor = some 220 ∧
    opened.durable 3 = some ⟨43, 120, true⟩ ∧
    ∀ k, opened.staged k = none := by
  exact ⟨WriterOpening.loadedExample, rfl, rfl, rfl, replay_clear selected birth (fun _ => rfl)⟩

def request : Window.Request Nat Nat := ⟨9, 48, ⟨none, none⟩⟩

def staged : DecisionWindow := (Window.step opened request ⟨221, 222⟩).2

def drained : DecisionWindow := Window.acknowledge staged request.key

/-- Only the ticket, granted version, assigned time and applied verdict
are needed from the downstream issued transaction. -/
theorem issued_projection {A : Type} (tx : Retained.Tx A)
    (key : tx.request.slot.ticket = List.replicate 31 (9 : UInt8)) (version : tx.pos = 48)
    (time : tx.time = 222) (answer : ∃ a, tx.decision = .applied a) :
    stage opened tx = staged ∧
    Window.acknowledge (stage opened tx) (ticket tx) = drained := by
  obtain ⟨a, h⟩ := answer
  unfold stage ticket
  rw [key, version, time, h]
  exact ⟨rfl, rfl⟩

theorem drained_clear : ∀ k, drained.staged k = none := by
  have clear : ∀ k, opened.staged k = none := retained.2.2.2.2
  change ∀ k, (Window.acknowledge (Window.stageDecided opened 9 ⟨48, 222, true⟩) 9).staged k = none
  intro k
  by_cases same : k = 9 <;>
    simp [Window.acknowledge, Window.stageDecided, Window.update, same, clear]

/-- Each applied control consumes exactly one position on this schedule.
This is the window projection after n controls, never an observation of
the current log lease or evidence that those controls were issued. -/
def afterControls (n : Nat) : DecisionWindow := { drained with position := drained.position + n }

def reserve (w : Schedule.W) (n : Nat) (serving : w.phase = .serving)
    (tip : w.rs.lsn = 8 + n) : RootPublication.Reservation 2 (8 + n) where
  writer := w
  window := afterControls n
  appliedEpoch := 2
  held := by
    refine ⟨by simp [Schedule.W.seatPhase, serving], rfl, Nat.le_refl _, tip.symm, ?_, drained_clear⟩
    change 9 + n = w.rs.lsn + 1
    omega

/-- A reservation for a different window at the same tip is insufficient.
The applied epoch in the witness can be older than the captured epoch. -/
theorem matching (w : Schedule.W) (window : DecisionWindow) (ack : Nat) :
    (∃ r : RootPublication.Reservation 2 ack, r.writer = w ∧ r.window = window) ↔
      Schedule.HeldPrefix w window 2 2 2 ack (some 2) := by
  constructor
  · rintro ⟨r, rfl, rfl⟩
    obtain ⟨live, epoch, _, tip, next, clear⟩ := r.held
    exact ⟨live, epoch, Nat.le_refl _, tip, next, clear⟩
  · intro held
    exact ⟨⟨w, window, 2, held⟩, rfl, rfl⟩

theorem occupied (w : Schedule.W) (window : DecisionWindow) (ack : Nat)
    (work : (∃ k, window.staged k ≠ none) ∨ window.position ≠ w.rs.lsn + 1 ∨ ack ≠ w.rs.lsn) :
    ¬ ∃ r : RootPublication.Reservation 2 ack, r.writer = w ∧ r.window = window := by
  intro supplied
  obtain ⟨_, _, _, tip, next, clear⟩ := (matching w window ack).mp supplied
  rcases work with ⟨key, pending⟩ | reserved | lag
  · exact pending (clear key)
  · exact reserved next
  · exact lag tip

/-- Replay the actual retained transactions between the claim and boundary.
The adapter's first ticket need not agree with the symbolic ExampleA key. -/
def acknowledge {A : Type} (s : DecisionWindow) (tx : Retained.Tx A) : DecisionWindow :=
  Window.acknowledge (stage s tx) (ticket tx)

def restore {A : Type} (prior : List (Retained.Tx A)) : DecisionWindow :=
  let claimed := { birth with position := birth.position + 1 }
  let six := prior.foldl acknowledge claimed
  { six with position := six.position + 1 }

def actual {A : Type} (prior : List (Retained.Tx A)) (tx : Retained.Tx A) (n : Nat) :
    DecisionWindow :=
  let b := acknowledge (restore prior) tx
  { b with position := b.position + n }

private theorem applied_one {A : Type} (tx : Retained.Tx A) (s : DecisionWindow)
    (clear : ∀ k, s.staged k = none) :
    (acknowledge s tx).position = s.position + 1 ∧ ∀ k, (acknowledge s tx).staged k = none := by
  constructor
  · simp [acknowledge, stage, Window.acknowledge, Window.stageDecided, Window.update]
  · intro k
    by_cases same : k = ticket tx <;>
      simp [acknowledge, stage, Window.acknowledge, Window.stageDecided, Window.update, same, clear]

private theorem applied_all {A : Type} (prior : List (Retained.Tx A)) (s : DecisionWindow)
    (clear : ∀ k, s.staged k = none) :
    (prior.foldl acknowledge s).position = s.position + prior.length ∧
      ∀ k, (prior.foldl acknowledge s).staged k = none := by
  induction prior generalizing s with
  | nil => exact ⟨rfl, clear⟩
  | cons tx rest ih =>
    obtain ⟨pos, empty⟩ := applied_one tx s clear
    obtain ⟨last, done⟩ := ih (acknowledge s tx) empty
    refine ⟨?_, done⟩
    rw [List.foldl_cons, last, pos, List.length_cons]
    omega

/-- Agreement only on what the reservation checks. In particular it would
be incorrect to identify the two durable receipt maps. -/
theorem agreement {A : Type} (prior : List (Retained.Tx A)) (tx : Retained.Tx A) (n : Nat)
    (count : prior.length = 5) :
    (actual prior tx n).position = (afterControls n).position ∧
    (actual prior tx n).staged = (afterControls n).staged := by
  let claimed := { birth with position := birth.position + 1 }
  obtain ⟨pos, clear⟩ := applied_all prior claimed (fun _ => rfl)
  have cursor : (restore prior).position = 8 := by
    change (prior.foldl acknowledge claimed).position + 1 = 8
    rw [pos, count] <;> rfl
  obtain ⟨next, empty⟩ := applied_one tx (restore prior) clear
  constructor
  · change (acknowledge (restore prior) tx).position + n = 9 + n
    rw [next, cursor]
  · funext k
    exact (empty k).trans (drained_clear k).symm

theorem actual_held {A : Type} (prior : List (Retained.Tx A)) (tx : Retained.Tx A) (n : Nat)
    (count : prior.length = 5) (w : Schedule.W) (serving : w.phase = .serving)
    (tip : w.rs.lsn = 8 + n) :
    Schedule.HeldPrefix w (actual prior tx n) 2 2 2 (8 + n) (some 2) := by
  obtain ⟨position, domain⟩ := agreement prior tx n count
  unfold Schedule.HeldPrefix
  rw [position, domain]
  exact (reserve w n serving tip).held

/-- The observed window is obtained by applying the issued decision and
then the intervening control records, without an intervening submission.
No emptiness or next-position assumption is required. -/
theorem issued_reservation {A : Type} (tx : Retained.Tx A)
    (key : tx.request.slot.ticket = List.replicate 31 (9 : UInt8)) (version : tx.pos = 48)
    (time : tx.time = 222) (answer : ∃ a, tx.decision = .applied a)
    (w : Schedule.W) (n : Nat) (serving : w.phase = .serving) (tip : w.rs.lsn = 8 + n) :
    let b := Window.acknowledge (stage opened tx) (ticket tx)
    let observed := { b with position := b.position + n }
    (reserve w n serving tip).window = observed ∧
    Schedule.HeldPrefix w observed 2 2 2 (8 + n) (some 2) ∧
    ¬ ∃ r : RootPublication.Reservation 2 (8 + n),
      r.writer = w ∧ r.window = { observed with position := observed.position + 1 } := by
  intro b observed
  have same : b = drained := (issued_projection tx key version time answer).2
  have agree : (reserve w n serving tip).window = observed := by
    unfold observed
    rw [same] <;> rfl
  have held := (matching w observed (8 + n)).mp ⟨reserve w n serving tip, rfl, agree⟩
  refine ⟨agree, held, occupied _ _ _ (.inr (.inl ?_))⟩
  change observed.position + 1 ≠ w.rs.lsn + 1
  have next := held.2.2.2.2.1
  omega

/-- At the same applied end the undrained decision fails even with the
right cursor. A reserved control fails with no pending transaction. -/
theorem blocked (w : Schedule.W) (serving : w.phase = .serving) (tip : w.rs.lsn = 8) :
    staged.position = 9 ∧ staged.staged 9 = some ⟨48, 222, true⟩ ∧
    ¬ Schedule.HeldPrefix w staged 2 2 2 8 (some 2) ∧
    Schedule.HeldPrefix w drained 2 2 2 8 (some 2) ∧
    ¬ Schedule.HeldPrefix w drained 2 2 2 7 (some 2) ∧
    ¬ Schedule.HeldPrefix w (afterControls 1) 2 2 2 8 (some 2) := by
  refine ⟨rfl, rfl, ?_, (reserve w 0 serving tip).held, ?_, ?_⟩
  · intro held
    have impossible : some (⟨48, 222, true⟩ : Window.Receipt Nat) = none := held.2.2.2.2.2 9
    contradiction
  · intro held
    have stale := held.2.2.2.1
    omega
  · intro held
    have ahead : 10 = w.rs.lsn + 1 := held.2.2.2.2.1
    omega

/-- At the fresh capture the native family check uses presence in the
marked resolution index. At a historical cut it must use the version too. -/
def unresolved (ledger : Ledger) (work : List Closure) : Bool :=
  work.any fun d => (firstResolution 1 ledger d ledger.entries).isNone

theorem capture (ledger : Ledger) (family : List Closure)
    (current : ∀ mark, ledger.marked 1 = some mark → mark ≤ 47) :
    unresolved ledger (emptyMaterial.owed ++ family) = false ↔
      ∀ d ∈ family, ∃ e ∈ ledger.entries, e.member = 1 ∧ e.version ≤ 47 ∧
        (∃ mark, ledger.marked 1 = some mark ∧ e.version ≤ mark) ∧
        (d.issuer, d.position) ∈ e.resolves := by
  have gate := has_unresolved_iff 1 47 ledger family current
  change unresolved ledger family = false ↔ _
  change unresolved ledger family = true ↔ _ at gate
  constructor
  · intro clear d member
    apply (discharge member).mp
    intro due
    have blocked := gate.mpr (fun gone => by rw [gone] at due; cases due)
    rw [clear] at blocked
    contradiction
  · intro paid
    have settled := WriterOpening.closed 1 47 ledger family paid
    cases h : unresolved ledger family with
    | false => rfl
    | true => exact False.elim (gate.mp h settled)

/-- Same resolution bytes, same boundary, different committed ledger end.
Even the later observation invalidates a put prepared at the old mark. -/
theorem moved (d : Closure) (c : RootPublication.Checks) :
    let seen := fun mark => (⟨fun _ => some mark, [⟨1, 46, [(d.issuer, d.position)]⟩]⟩ : Ledger)
    unresolved (seen 45) [d] = true ∧ unresolved (seen 46) [d] = false ∧
    ({ c with planned := [(1, 45)], refreshed := [(1, 46)] } : RootPublication.Checks).accepts =
      false := by
  intro seen
  have pair := WriterOpening.markedResolution d
  have bounded (n : Nat) (le : n ≤ 47) : ∀ mark, (seen n).marked 1 = some mark → mark ≤ 47 := by
    intro mark h
    have eq : n = mark := Option.some.inj h
    exact eq ▸ le
  refine ⟨?_, ?_, by simp [RootPublication.Checks.accepts]⟩
  · apply (has_unresolved_iff 1 47 (seen 45) [d] (bounded 45 (by decide))).mpr
    rw [show outstanding 1 47 (seen 45) [d] = [d] from pair.1]
    simp
  · apply (capture (seen 46) [d] (bounded 46 (by decide))).mpr
    intro x member
    apply (discharge member).mp
    rw [show outstanding 1 47 (seen 46) [d] = [] from pair.2.1]
    simp

open RTDB.Due.Report (Input DueSet derive applyReport)

/-- The configured report may carry live work. A cover at this epoch
is replaced by the sealed report, while a later seal defeats this one.
The same ledger is used through B, with no intervening family issue.
The environment supplies the actual hold, sample, delivery and seat match. -/
theorem opening {E : Type} (w : Schedule.W) (tip : w.rs.lsn = 8)
    (ledger : Ledger) (family : List Closure)
    (current : ∀ mark, ledger.marked 1 = some mark → mark ≤ 47)
    (entries : ∀ d ∈ family, ∃ e ∈ ledger.entries, e.member = 1 ∧
      (∃ mark, ledger.marked 1 = some mark ∧ e.version ≤ mark) ∧
      (d.issuer, d.position) ∈ e.resolves)
    (hold : Except E Ledger) (held : hold = .ok ledger)
    (send : WriterOpening.Reporter E) (sample : Ledger → Except E Input)
    (input : Input) (sampled : sample ledger = .ok input)
    (reported : send ⟨2, .sealed 7⟩ (derive input .serving) = .ok ())
    (same : w.seatPhase 2 = WriterOpening.postOpen 2 7 hold (some send) sample)
    (stored : DueSet) :
    unresolved ledger (emptyMaterial.owed ++ family) = false ∧
    outstanding 1 48 ledger (emptyMaterial.owed ++ family) = [] ∧
    applyReport (some (⟨2, .cover⟩, stored)) ⟨2, .sealed 7⟩ (derive input .serving) =
      (⟨2, .sealed 7⟩, derive input .serving) ∧
    applyReport (some (⟨2, .sealed 8⟩, stored)) ⟨2, .sealed 7⟩ (derive input .serving) =
      (⟨2, .sealed 8⟩, stored) ∧
    ∃ r : RootPublication.Reservation 2 8, r.writer = w ∧ r.window = drained ∧
      r.window.position = 9 := by
  have resolved : unresolved ledger (emptyMaterial.owed ++ family) = false := by
    apply (capture ledger family current).mpr
    intro d member
    obtain ⟨e, found, localMember, ⟨mark, seen, through⟩, covers⟩ := entries d member
    exact ⟨e, found, localMember, Nat.le_trans through (current mark seen), ⟨mark, seen, through⟩, covers⟩
  have paid := (capture ledger family current).mp resolved
  have clear := WriterOpening.closed 1 47 ledger family paid
  have serving : w.phase = .serving := by
    apply Schedule.seatPhase_serving (epoch := 2) (e := 2)
    rw [same, held]
    simp [WriterOpening.postOpen, sampled, reported]
  refine ⟨resolved, ?_, rfl, rfl, reserve w 0 serving tip, rfl, rfl, rfl⟩
  change outstanding 1 48 ledger family = []
  rw [← outstanding_absorb 1 (show 47 ≤ 48 by decide) ledger family, clear]
  rfl

/-- Even after the last coverage record is applied and acknowledged,
the session rooted at the first cut still prevents trimming to the second.
Only its own release changes this bound in the transferred ledger. -/
theorem reader (image : RTDB.Core.ObjectName) (cover : RootPublication.Reservation 2 14)
    (w : Schedule.W) (serving : w.phase = .serving) (appliedEnd : w.rs.lsn = cover.window.position) :
    let before := Reclaim.ReaderDuty.seat (Reclaim.Replacement.pinned image 6 11 w.rs.lsn) 2
    let after := Reclaim.ReaderDuty.seat (Reclaim.Replacement.drained image 6 11 w.rs.lsn) 2
    Schedule.HeldPrefix w (afterControls 7) 2 2 2 15 (some 2) ∧
    Reclaim.ReaderDuty.Due before 1 image.incarnation 6 ∧
    Reclaim.apply before none (.release 1 .released) = .ok after ∧
    ¬ Reclaim.TrimSafe before 11 ∧ Reclaim.TrimSafe after 11 := by
  intro before after
  have tip : w.rs.lsn = 15 := appliedEnd.trans cover.next
  have reached : 11 ≤ w.rs.lsn := by omega
  have path := Reclaim.ReaderDuty.succession image 6 11 w.rs.lsn (by decide) reached
    (old := 1) (next := 2) (by decide)
  obtain ⟨_, _, _, _, blockedTrim, safe, _⟩ :=
    Reclaim.ReaderDuty.separation path (by decide) reached
  exact ⟨(reserve w 7 serving tip).held, path.held, path.release, blockedTrim, safe⟩

end

end RTDB.System.Multi.FlushSettlement
