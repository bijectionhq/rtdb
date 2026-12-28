import RTDB.Log.Contract
import Logkeeper.SuccessorCut

set_option autoImplicit false

/-!
# RTDB's side of Logkeeper's successor-cut contract

Logkeeper's `SuccessorCut.ConsumerContract` asks two clauses of its consumer when it replaces a writer:
`onlySeal`, every replacement goes through `Heads::seal`, and `heldBound`, a recovery seal passed
to `Heads::seal` ends at or after the highest end RTDB recorded as acknowledged.

**Routes.** RTDB constructs no cut. Logkeeper's fence, recovery and repair are
`pub(in crate::log)`. RTDB replaces a head in two ways. `HeadActs::replace`
(`rust/crates/log/src/database_scope/head_acts.rs`) is the only call that reaches `ScopedHeads::seal`
(`scoped_head.rs`) and so Logkeeper's `Heads::seal`: `HeadActs` keeps the handle private, and its
argument is a Rust `Route` with one case for each constructor below except `reseal`.
`Writer::reseal` runs the body of the same seal for its own writer (`onlySeal`).
So a new way to replace a head needs a new case there and here. The shell rules of `seal-evidence`
bind the call and forbid another holder of the handle. A node's served log is another database, which
Logkeeper opens and seals itself (`served.rs`).

`DatabaseLog::certify_unreadable` (`database_scope/retirement.rs`) asks Logkeeper to prove that a range is unreadable.
It is a read. It changes no head and chooses no cut.

**The held seal.** Two routes pass a recovery seal. `recover_hot_at` is called only by the
quarantine path (`cell/src/lifecycle/seats/quarantine.rs`, `install_quarantine_successor`), whose
held seal is the keeper's seal the withdrawn writer reported with its equivocation
(`writer/src/pipeline/quarantine.rs`, `quarantine_writer`). The writer reports that held seal only
when the end it acknowledged before withdrawing lies at or before the sent batch's `previous_last`
(`writer/src/pipeline/quarantine/bound.rs` `bounds`, linked to `reportsHeld`), and a withdrawn
writer acknowledges nothing more (`Final`), so `writerBound` proves `WriterBound` from the report.
The quarantine path refuses a held seal ending before the sent batch's `previous_last`
(`cell/src/lifecycle/quarantine_bound.rs` `reaches_acknowledged`, linked to `reachesAcknowledged`).
Together they give `heldBound`. Verus area `quarantine_bound` checks both functions and their
composition; link area `quarantine_bound` proves them equal to the Lean definitions.

`seal_held_terminal_at` ends the database at the batch that an incident recorded. This module takes
its bound as a premise. `WriterReplacement.contract_of_run` derives the bound for both routes from
Logkeeper's native run: a won seal ends at or after every admitted position. The checks of the
quarantine path are a second line of defence.

The direction is Logkeeper's: a held seal ending *before* the acknowledged end becomes the cut and
loses acknowledged appends (`Logkeeper.SuccessorCut.heldBound_needed`).
-/

namespace RTDB.System.SuccessorCut

open _root_.Logkeeper.SuccessorCut

/-- RTDB's entry points that replace a head. All but `reseal` are methods of `DatabaseLog`, each
with its own case of the Rust `Route`. -/
inductive Route where
  /-- `seal`. -/
  | seal
  /-- `seal_hot_decided`, a takeover of the head whose control section the caller read. -/
  | sealHotDecided
  /-- `seal_hot_at`, the hand-off wake (`seats/wake.rs`). -/
  | sealHotAt
  /-- `recover_hot_at` with the held seal ending at `held`, the quarantine path. -/
  | recoverHotAt (held : Nat)
  /-- `seal_roll`, the writer's change of its own segment. -/
  | sealRoll
  /-- `Writer::reseal`, called in `log/src/seat.rs`. -/
  | reseal
  /-- `resume_seat_at`, the wake of a prepared Resume. -/
  | resumeSeatAt
  /-- `adopt_move_at`, the pool move. -/
  | adoptMoveAt
  /-- The park, `seal_park`. -/
  | sealPark
  /-- `seal_terminal_at`. -/
  | sealTerminalAt
  /-- `seal_held_terminal_at` with the held seal ending at `held`. -/
  | sealHeldTerminalAt (held : Nat)
  deriving DecidableEq

/-- Every route enters Logkeeper's seal. -/
def Route.entry : Route → Entry
  | _ => .seal

/-- The end of the recovery seal a route passes, if any. -/
def Route.held : Route → Option Nat
  | .recoverHotAt held => some held
  | .sealHeldTerminalAt held => some held
  | _ => none

/-- `cell/src/lifecycle/quarantine_bound.rs` `reaches_acknowledged`: the held seal ends at or after
the sent batch's predecessor end. -/
def reachesAcknowledged (heldLast sentPrevious : Nat) : Bool :=
  decide (sentPrevious ≤ heldLast)

def certifiedBound (held : Nat) (continues : Bool) : Option Nat :=
  if continues then some held else none

def recoveredBound (last : Nat) (sameBatch : Bool) : Option Nat :=
  if sameBatch then some last else none

/-- Only a continuing head dispenses with recovery.
Equality of the full seals implies equality of their last positions. -/
theorem quarantine_returns_exactly_the_held_end (held last position : Nat) (continues sameBatch : Bool)
    (sameEnd : sameBatch = true → last = held) :
    (match certifiedBound held continues with
     | some endAt => some endAt
     | none => recoveredBound last sameBatch) = some position ↔
      held = position ∧ (continues = true ∨ sameBatch = true) := by
  cases continues <;> cases sameBatch <;> simp_all [certifiedBound, recoveredBound]

#print axioms quarantine_returns_exactly_the_held_end

inductive QuarantineAction where
  | moved
  | ended
  | recover
  | checkExisting

def installation (observed expected : Nat) (ended onSegment : Bool) : QuarantineAction :=
  if observed = expected then
    if ended then .ended else if onSegment then .recover else .checkExisting
  else .moved

theorem recovery_requires_the_selected_live_segment (observed expected : Nat) (ended onSegment : Bool) :
    installation observed expected ended onSegment = .recover ↔
      observed = expected ∧ ended = false ∧ onSegment = true := by
  by_cases same : observed = expected <;> cases ended <;> cases onSegment <;> simp [installation, same]

theorem a_moved_head_overrides_even_a_terminal_diagnosis {observed expected : Nat}
    (moved : observed ≠ expected) (ended onSegment : Bool) :
    installation observed expected ended onSegment = .moved := by
  simp [installation, moved]

#print axioms recovery_requires_the_selected_live_segment
#print axioms a_moved_head_overrides_even_a_terminal_diagnosis

/-- The writer's premise: it acknowledged nothing past the predecessor end of the batch it sent
when the keeper answered equivocation. -/
def WriterBound (acked sentPrevious : Nat) : Prop :=
  acked ≤ sentPrevious

/-- `writer/src/pipeline/quarantine/bound.rs` `bounds`: the withdrawn writer reports the keeper's held
seal only when the end it acknowledged before withdrawing lies at or before the sent batch's
predecessor end. A writer with no acknowledged end reports none. -/
def reportsHeld (acknowledged : Option Nat) (sentPrevious : Nat) : Bool :=
  match acknowledged with
  | some held => decide (held ≤ sentPrevious)
  | none => false

/-- The writer's acknowledgements end with its withdrawal: every end `acked` it acknowledged is at
most the end `acknowledged` it held when it withdrew. `append.rs` `acknowledge_publication` moves the
end only through `stages/publish_order.rs` `ConfirmedNow::acknowledge` (`ackMove`), on the writer the seat
serves. `final_acknowledgement` below (and Verus `final_acknowledgement`, area `retained_watch_ack`)
proves it from the seat's own run: a writer starts only through `seat/occupancy.rs`
`SeatEpochs::occupy`, which admits an epoch only above every epoch the seat served, and a taken
occupant is a linear token that only `reoccupy` puts back, so after the withdrawal nothing serves the
withdrawn epoch again. -/
def Final (acked : Nat) (acknowledged : Option Nat) : Prop :=
  match acknowledged with
  | some held => acked ≤ held
  | none => True

/-- `WriterBound` from the writer's report: a writer that reported its held seal acknowledged
nothing past the sent batch's predecessor end. -/
theorem writerBound {acked sentPrevious : Nat} {acknowledged : Option Nat}
    (final : Final acked acknowledged) (reported : reportsHeld acknowledged sentPrevious = true) :
    WriterBound acked sentPrevious := by
  cases acknowledged with
  | none => simp [reportsHeld] at reported
  | some held =>
    simp only [reportsHeld, decide_eq_true_eq] at reported
    exact Nat.le_trans final reported

/-- The writer's report is not vacuous: past the sent predecessor end, or with no acknowledged end,
it reports no held seal. -/
theorem reportsHeld_refuses : reportsHeld (some 4) 3 = false ∧ reportsHeld none 3 = false := by
  decide

/-! ## The late report

An equivocation can be reported after another writer replaced the reporting one. `cell/src/lifecycle/dispute.rs`
`excludes` (`excluded_spec`, link area `quarantine_bound`) leaves such a head unmarked only when the certified end where
its history left the segment rules out the batch the keeper holds. -/

/-- A position of a segment with the chain digest through it. -/
structure HistoryEnd (D : Type) where
  last : Nat
  chain : D
  deriving DecidableEq

/-- A signed batch: the end it follows and the end it reaches. -/
structure Batch (D : Type) where
  previous : HistoryEnd D
  reached : HistoryEnd D
  deriving DecidableEq

structure Dispute (D : Type) where
  held : Option (Batch D)
  sent : Batch D

variable {D : Type} [DecidableEq D]

/-- The history left at an end the reporting writer produced: before its sent batch, or with it. -/
def Dispute.own (left : HistoryEnd D) (dispute : Dispute D) : Bool :=
  decide (left = dispute.sent.previous) || decide (left = dispute.sent.reached)

def Dispute.excludes (left : HistoryEnd D) (dispute : Dispute D) : Bool :=
  match dispute.held with
  | none => dispute.own left
  | some held => !decide (left = held.reached) && (dispute.own left ||
      (decide (held.previous = dispute.sent.previous) && decide (left.last ≤ held.previous.last)) ||
      (decide (held.previous = dispute.sent.previous) && decide (left.last = held.reached.last)))

/-- The history with digest `chainAt` at each position, which left the segment at `left`, holds `batch`. -/
def Holds (chainAt : Nat → D) (left : HistoryEnd D) (batch : Batch D) : Prop :=
  batch.reached.last ≤ left.last ∧ chainAt batch.reached.last = batch.reached.chain

/-- A head left unmarked holds no batch of the disputed held history. `claim` is the keeper's equivocation answer: the
history the reporting writer produced, through its sent batch, does not hold the other one. -/
theorem excluded_history_does_not_hold {chainAt : Nat → D} {left : HistoryEnd D} {dispute : Dispute D} {held : Batch D}
    (holding : dispute.held = some held) (grows : held.previous.last < held.reached.last)
    (matched : chainAt left.last = left.chain) (claim : dispute.own left = true → ¬ Holds chainAt left held)
    (excluded : dispute.excludes left = true) : ¬ Holds chainAt left held := by
  intro holds
  simp only [Dispute.excludes, holding, Bool.and_eq_true, Bool.or_eq_true, Bool.not_eq_true', decide_eq_true_eq,
    decide_eq_false_iff_not] at excluded
  obtain ⟨apart, (own | ⟨_, before⟩) | ⟨_, level⟩⟩ := excluded
  · exact claim own holds
  · have reaches := holds.1
    omega
  · refine apart ?_
    have chain : left.chain = held.reached.chain := by rw [← matched, level]; exact holds.2
    obtain ⟨last, digest⟩ := left
    obtain ⟨_, ⟨last', digest'⟩⟩ := held
    obtain rfl : last = last' := level
    obtain rfl : digest = digest' := chain
    rfl

/-- A history that ends exactly at the held batch is never left unmarked. -/
theorem history_at_the_held_batch_is_marked {dispute : Dispute D} {held : Batch D} (holding : dispute.held = some held) :
    dispute.excludes held.reached = false := by
  simp [Dispute.excludes, holding]

/-! ## The seat's writers

`final_acknowledgement` derives `Final` from the seat's own run, with no ownership premise. The model
mirrors `writer/src/pipeline/seat/occupancy.rs` `SeatEpochs`, and `Seat.step` is the production seat's
`writer/src/pipeline/seat/phase.rs` `seat_step` (link area `seat_machine`), which every production seat
transition ensures in Verus area `retained_watch_ack` (`seat_owned`, `seat_gone`). -/

/-- `seat/occupancy.rs` `SeatEpochs`: the highest writer epoch the seat started serving. -/
structure SeatEpochs where
  served : Option Nat

namespace SeatEpochs

/-- `SeatEpochs::admits`: a writer may start only above every epoch the seat served. -/
def admits (s : SeatEpochs) (epoch : Nat) : Bool :=
  match s.served with
  | some high => decide (high < epoch)
  | none => true

/-- `SeatEpochs::spent`: a writer at `epoch` served here, or never may. -/
def spent (s : SeatEpochs) (epoch : Nat) : Prop :=
  match s.served with
  | some high => epoch ≤ high
  | none => False

/-- `SeatEpochs::occupied`: the mark after `SeatEpochs::occupy` at `epoch`. -/
def occupied (s : SeatEpochs) (epoch : Nat) : SeatEpochs :=
  if s.admits epoch then ⟨some epoch⟩ else s

theorem spent_not_admits {s : SeatEpochs} {epoch : Nat} (h : s.spent epoch) : s.admits epoch = false := by
  rcases s with ⟨_ | high⟩
  · simp [spent] at h
  · simp only [spent] at h
    simp [admits]
    omega

theorem spent_occupied {s : SeatEpochs} {epoch other : Nat} (h : s.spent epoch) :
    (s.occupied other).spent epoch := by
  rcases s with ⟨_ | high⟩
  · simp [spent] at h
  · simp only [spent] at h
    by_cases lt : high < other
    · simp [occupied, admits, spent, lt] <;> omega
    · simp [occupied, admits, spent, lt, h]

end SeatEpochs

/-- What the seat does with its writers (`seat.rs` `SeatPhase`): `occupy` starts a writer through
`SeatEpochs::occupy`; `withdraw` is `SeatPhase::withdraw` and every path through it; `take` is
`SeatPhase::take_prefix`, which moves the occupant out; `reoccupy epoch fits` is `SeatPhase::reoccupy`
of the occupant taken at `epoch`, which puts it back when the seat is vacant over a ready prefix of the
same opened seat (`fits`) and withdraws it otherwise; `ack through epoch` is `append.rs`
`acknowledge_publication` of a confirmed group ending at `through` under `epoch`. -/
inductive SeatEvent where
  | occupy (epoch : Nat)
  | withdraw
  | take
  | reoccupy (epoch : Nat) (fits : Bool)
  | ack (through epoch : Nat)

/-- The seat as the events see it: the epoch mark, the serving writer's epoch, and the epochs of the
occupants taken out of it. A taken `Occupant` is a moved Rust value that `reoccupy` or
`Occupant::withdraw` consumes: a linear token. -/
structure Seat where
  marks : SeatEpochs
  serving : Option Nat
  held : Nat → Bool

/-- A database's seat before its first writer. -/
def Seat.fresh : Seat := ⟨⟨none⟩, none, fun _ => false⟩

/-- The seat after one event. -/
def Seat.step (s : Seat) : SeatEvent → Seat
  | .occupy e =>
    if s.serving.isNone && s.marks.admits e then { s with marks := s.marks.occupied e, serving := some e }
    else s
  | .withdraw => { s with serving := none }
  | .take =>
    match s.serving with
    | some e => { s with serving := none, held := fun x => x == e || s.held x }
    | none => s
  | .reoccupy e fits =>
    if s.held e then
      { s with held := fun x => x != e && s.held x,
               serving := if fits && s.serving.isNone then some e else s.serving }
    else s
  | .ack _ _ => s

/-- The seat after a run of events. -/
def Seat.run (s : Seat) (evs : List SeatEvent) : Seat := evs.foldl Seat.step s

/-- Verus `AckStep`: the seat serving under `serving` acknowledges a group ending at `through` under
`epoch`. -/
structure AckStep where
  serving : Option Nat
  through : Nat
  epoch : Nat

/-- The acknowledgement step an event takes on the seat it meets. -/
def SeatEvent.ackStep (s : Seat) : SeatEvent → AckStep
  | .ack through epoch => ⟨s.serving, through, epoch⟩
  | _ => ⟨none, 0, 0⟩

/-- The acknowledgement steps of a run, one per event. -/
def Seat.trace : Seat → List SeatEvent → List AckStep
  | _, [] => []
  | s, ev :: evs => ev.ackStep s :: (s.step ev).trace evs

/-- `stages/publish_order.rs` `ConfirmedNow::acknowledge` on the writer of `epoch`: only a step the seat
serves under that epoch, for a group of that epoch, at or past the end, moves it. -/
def ackMove (epoch prior : Nat) (step : AckStep) : Nat :=
  if step.serving = some epoch ∧ step.epoch = epoch ∧ prior ≤ step.through then step.through else prior

/-- Verus `acked_end`: the writer of `epoch`'s acknowledged end after a run of steps. -/
def ackedEnd (start epoch : Nat) (run : List AckStep) : Nat := run.foldl (ackMove epoch) start

theorem ackMove_le (epoch prior : Nat) (step : AckStep) : prior ≤ ackMove epoch prior step := by
  unfold ackMove
  split
  · next h => exact h.2.2
  · exact Nat.le_refl _

theorem foldl_ackMove_le (epoch : Nat) :
    ∀ (run : List AckStep) (prior : Nat), prior ≤ run.foldl (ackMove epoch) prior
  | [], _ => Nat.le_refl _
  | step :: run, prior =>
    Nat.le_trans (ackMove_le epoch prior step) (foldl_ackMove_le epoch run (ackMove epoch prior step))

/-- Verus `acked_monotone`: the end only advances along a run. -/
theorem ackedEnd_take (start epoch : Nat) (run : List AckStep) (k : Nat) :
    ackedEnd start epoch (run.take k) ≤ ackedEnd start epoch run := by
  have split := List.take_append_drop k run
  calc ackedEnd start epoch (run.take k)
      ≤ (run.drop k).foldl (ackMove epoch) (ackedEnd start epoch (run.take k)) :=
        foldl_ackMove_le epoch _ _
    _ = ackedEnd start epoch run := by
        simp only [ackedEnd]
        rw [← List.foldl_append, split]

/-- Verus `acked_frozen`: steps under no epoch of the writer leave its end in place. -/
theorem ackedEnd_frozen (epoch : Nat) :
    ∀ (run : List AckStep) (prior : Nat),
      (∀ step ∈ run, step.serving ≠ some epoch) → run.foldl (ackMove epoch) prior = prior
  | [], _, _ => rfl
  | step :: run, prior, off => by
    have stay : ackMove epoch prior step = prior := by
      unfold ackMove
      rw [ite_eq_right]
      intro h
      exact off step (by simp) h.1
    show run.foldl (ackMove epoch) (ackMove epoch prior step) = prior
    rw [stay]
    exact ackedEnd_frozen epoch run prior (fun s m => off s (by simp [m]))

theorem Seat.trace_append :
    ∀ (s : Seat) (a b : List SeatEvent), s.trace (a ++ b) = s.trace a ++ (s.run a).trace b
  | _, [], _ => rfl
  | s, ev :: a, b => by
    show ev.ackStep s :: (s.step ev).trace (a ++ b)
      = ev.ackStep s :: ((s.step ev).trace a ++ ((s.step ev).run a).trace b)
    rw [Seat.trace_append (s.step ev) a b]

/-- Verus `seat_owned`: the serving writer's epoch is spent and held by no token, and every token's
epoch is spent. -/
structure Seat.Owned (s : Seat) : Prop where
  serving : ∀ e, s.serving = some e → s.marks.spent e ∧ s.held e = false
  held : ∀ e, s.held e = true → s.marks.spent e

theorem Seat.Owned.fresh : Seat.fresh.Owned :=
  ⟨fun _ h => by simp [Seat.fresh] at h, fun _ h => by simp [Seat.fresh] at h⟩

/-- Verus `seat_owned_step`. -/
theorem Seat.Owned.step {s : Seat} (inv : s.Owned) : ∀ ev, (s.step ev).Owned
  | .occupy e => by
    simp only [Seat.step]
    split
    · next c =>
      simp only [Bool.and_eq_true] at c
      have ad := c.2
      have occ : (s.marks.occupied e).spent e := by simp [SeatEpochs.occupied, ad, SeatEpochs.spent]
      have free : s.held e = false := by
        cases h : s.held e with
        | false => rfl
        | true =>
          rw [SeatEpochs.spent_not_admits (inv.held e h)] at ad
          cases ad
      refine ⟨fun x hx => ?_, fun x hx => SeatEpochs.spent_occupied (inv.held x hx)⟩
      obtain rfl : e = x := Option.some.inj hx
      exact ⟨occ, free⟩
    · exact inv
  | .withdraw => ⟨fun _ hx => by simp [Seat.step] at hx, fun x hx => inv.held x hx⟩
  | .take => by
    simp only [Seat.step]
    cases hs : s.serving with
    | none => exact inv
    | some e =>
      show Seat.Owned { s with serving := none, held := fun x => x == e || s.held x }
      have se := (inv.serving e hs).1
      refine ⟨fun _ hx => by simp at hx, fun x hx => ?_⟩
      simp only [Bool.or_eq_true, beq_iff_eq] at hx
      rcases hx with rfl | hx
      · exact se
      · exact inv.held x hx
  | .reoccupy e fits => by
    simp only [Seat.step]
    split
    · next h =>
      have se := inv.held e h
      show Seat.Owned { s with held := fun x => x != e && s.held x, serving := if fits && s.serving.isNone then some e else s.serving }
      refine ⟨fun x hx => ?_, fun x hx => ?_⟩
      · dsimp only at hx
        split at hx
        · obtain rfl : e = x := Option.some.inj hx
          exact ⟨se, by simp⟩
        · obtain ⟨sp, fr⟩ := inv.serving x hx
          exact ⟨sp, by simp [fr]⟩
      · dsimp only at hx
        simp only [Bool.and_eq_true] at hx
        exact inv.held x hx.2
    · exact inv
  | .ack _ _ => inv

theorem Seat.Owned.run : ∀ {s : Seat} (_ : s.Owned) (evs : List SeatEvent), (s.run evs).Owned
  | _, inv, [] => inv
  | _, inv, ev :: evs => Seat.Owned.run (Seat.Owned.step inv ev) evs

/-- Verus `seat_gone`: the writer of `epoch` is gone: its epoch is spent, no writer serves under it,
and no token holds it. -/
structure Seat.Gone (epoch : Nat) (s : Seat) : Prop where
  spent : s.marks.spent epoch
  off : s.serving ≠ some epoch
  untaken : s.held epoch = false

/-- Verus `seat_gone_step`: the mark admits no start at a spent epoch, a take moves only the serving
writer, and a reoccupy puts back only a token the seat holds. -/
theorem Seat.Gone.step {epoch : Nat} {s : Seat} (gone : s.Gone epoch) : ∀ ev, (s.step ev).Gone epoch
  | .occupy e => by
    simp only [Seat.step]
    split
    · next c =>
      simp only [Bool.and_eq_true] at c
      have ne : e ≠ epoch := by
        rintro rfl
        rw [SeatEpochs.spent_not_admits gone.spent] at c
        simp at c
      exact ⟨SeatEpochs.spent_occupied gone.spent, by simp [ne], gone.untaken⟩
    · exact gone
  | .withdraw => ⟨gone.spent, by simp [Seat.step], gone.untaken⟩
  | .take => by
    simp only [Seat.step]
    cases hs : s.serving with
    | none => exact gone
    | some e =>
      show Seat.Gone epoch { s with serving := none, held := fun x => x == e || s.held x }
      have ne : e ≠ epoch := fun h => gone.off (h ▸ hs)
      refine ⟨gone.spent, by simp, ?_⟩
      show (epoch == e || s.held epoch) = false
      simp [gone.untaken, Ne.symm ne]
  | .reoccupy e fits => by
    simp only [Seat.step]
    split
    · next h =>
      have ne : e ≠ epoch := by
        rintro rfl
        rw [gone.untaken] at h
        cases h
      show Seat.Gone epoch { s with held := fun x => x != e && s.held x, serving := if fits && s.serving.isNone then some e else s.serving }
      refine ⟨gone.spent, ?_, ?_⟩
      · show (if fits && s.serving.isNone then some e else s.serving) ≠ some epoch
        split
        · simp [ne]
        · exact gone.off
      · show (epoch != e && s.held epoch) = false
        simp [gone.untaken]
    · exact gone
  | .ack _ _ => gone

/-- Verus `seat_gone_after`: after the writer of `epoch` is gone, no later step is taken under its
epoch. -/
theorem Seat.Gone.trace (epoch : Nat) :
    ∀ {s : Seat} (_ : s.Gone epoch) (evs : List SeatEvent),
      ∀ step ∈ s.trace evs, step.serving ≠ some epoch
  | _, _, [] => fun _ m => by simp [Seat.trace] at m
  | s, gone, ev :: evs => by
    intro step m
    simp only [Seat.trace, List.mem_cons] at m
    rcases m with rfl | m
    · cases ev <;> simp [SeatEvent.ackStep, gone.off]
    · exact Seat.Gone.trace epoch (Seat.Gone.step gone ev) evs step m

/-- `Final` from the seat's own run (Verus `final_acknowledgement`): `before` is the seat's run from
its first open up to the withdrawal, with the writer of `epoch` serving. Every end that writer
acknowledged, over the whole history, is at most the end it held when it withdrew. No ownership
premise: the run shows the withdrawn epoch is spent and held by no token (`Seat.Owned`), so nothing
serves it again (`Seat.Gone`). -/
theorem final_acknowledgement (start epoch : Nat) (before after : List SeatEvent) (k : Nat)
    (serving : (Seat.fresh.run before).serving = some epoch) :
    ackedEnd start epoch ((Seat.fresh.trace (before ++ .withdraw :: after)).take k)
      ≤ ackedEnd start epoch (Seat.fresh.trace before) := by
  have inv := Seat.Owned.run Seat.Owned.fresh before
  obtain ⟨spent, untaken⟩ := inv.serving epoch serving
  have gone : ((Seat.fresh.run before).step .withdraw).Gone epoch :=
    ⟨spent, by simp [Seat.step], untaken⟩
  have off : ∀ step ∈ (Seat.fresh.run before).trace (.withdraw :: after),
      step.serving ≠ some epoch := by
    intro step m
    simp only [Seat.trace, List.mem_cons] at m
    rcases m with rfl | m
    · simp [SeatEvent.ackStep]
    · exact Seat.Gone.trace epoch gone after step m
  calc ackedEnd start epoch ((Seat.fresh.trace (before ++ .withdraw :: after)).take k)
      ≤ ackedEnd start epoch (Seat.fresh.trace (before ++ .withdraw :: after)) :=
        ackedEnd_take _ _ _ _
    _ = ackedEnd start epoch (Seat.fresh.trace before) := by
      rw [Seat.trace_append]
      simp only [ackedEnd, List.foldl_append]
      exact ackedEnd_frozen epoch _ _ off

/-- `Final` holds of every end the withdrawn writer acknowledged. -/
theorem Final.ofSeat (start epoch : Nat) (before after : List SeatEvent) (k : Nat)
    (serving : (Seat.fresh.run before).serving = some epoch) :
    Final (ackedEnd start epoch ((Seat.fresh.trace (before ++ .withdraw :: after)).take k))
      (some (ackedEnd start epoch (Seat.fresh.trace before))) :=
  final_acknowledgement start epoch before after k serving

/-- The mark refuses the withdrawn writer's epoch and admits a later one: not vacuous. -/
theorem seat_refuses_withdrawn :
    (Seat.fresh.run [.occupy 3, .withdraw, .occupy 3]).serving = none ∧
      (Seat.fresh.run [.occupy 3, .withdraw, .occupy 4]).serving = some 4 := by
  decide

/-- Without the withdrawal the bound fails: a writer still serving acknowledges past the end it
held. -/
theorem final_needs_withdrawal :
    ackedEnd 0 3 (Seat.fresh.trace [.occupy 3, .ack 5 3]) = 5 ∧
      ackedEnd 0 3 (Seat.fresh.trace [.occupy 3]) = 0 := by
  decide

/-! ## A move that fails

A writer fences its own segment before it hands its database over (`SeatLifecycle::fence_for_move`). A fence that was sent
can land at any later time, whatever the sender heard. `move_keeps_writer` decides whether the writer stays. -/

inductive FenceSent where
  | notSent | unconfirmed | confirmed
  deriving DecidableEq

/-- Whether the segment may be closed to its writer, now or later. -/
def FenceSent.mayClose : FenceSent → Bool
  | .notSent => false
  | .unconfirmed | .confirmed => true

/-- `move_keeps_writer`: `held` says that the writer still held its seat when the attempt ended. -/
def moveKeepsWriter (sent : FenceSent) (held : Bool) : Bool :=
  match sent with
  | .notSent => held
  | .unconfirmed => false
  | .confirmed => false

/-- What the attempt does to the seat. -/
def afterMove (sent : FenceSent) (held : Bool) : List SeatEvent :=
  if moveKeepsWriter sent held = true then [] else [.withdraw]

/-- **No writer stays on a segment that a fence may close.** -/
theorem a_fence_that_may_land_leaves_no_writer (s : Seat) {sent : FenceSent} (closes : sent.mayClose = true) :
    (s.run (afterMove sent s.serving.isSome)).serving = none := by
  cases sent with
  | notSent => simp [FenceSent.mayClose] at closes
  | unconfirmed => simp [afterMove, moveKeepsWriter, Seat.run, Seat.step]
  | confirmed => simp [afterMove, moveKeepsWriter, Seat.run, Seat.step]

/-- **A move that sent no fence costs nothing.** The seat and its writer are what they were. -/
theorem a_move_without_a_fence_keeps_its_writer (s : Seat) {sent : FenceSent} {epoch : Nat}
    (stays : sent.mayClose = false) (serving : s.serving = some epoch) :
    s.run (afterMove sent s.serving.isSome) = s := by
  cases sent with
  | notSent => simp [afterMove, moveKeepsWriter, Seat.run, serving]
  | unconfirmed => simp [FenceSent.mayClose] at stays
  | confirmed => simp [FenceSent.mayClose] at stays

/-- **Control.** Withdrawing only on a confirmed fence leaves a writer on a segment that a fence may close. -/
theorem keeping_a_writer_after_an_unknown_fence_leaves_it_on_a_closed_segment :
    FenceSent.unconfirmed.mayClose = true ∧
      (Seat.fresh.run (.occupy 3 :: if FenceSent.unconfirmed = .confirmed then [.withdraw] else [])).serving = some 3 := by
  decide

/-- **Control.** Withdrawing on every outcome, as the move did, loses a writer whose segment nothing closes. -/
theorem withdrawing_without_a_fence_loses_a_writer_on_an_open_segment :
    FenceSent.notSent.mayClose = false ∧ (Seat.fresh.run [.occupy 3, .withdraw]).serving = none ∧
      (Seat.fresh.run (.occupy 3 :: afterMove .notSent true)).serving = some 3 := by
  decide

/-- What a route established before it reached the seal: on the quarantine path, the reported
sent batch whose predecessor end bounds the writer's acknowledgements and which the held seal
reaches. The held End owes the bound itself. -/
def Admitted {M : Type} (r : Replacement M) : Route → Prop
  | .recoverHotAt held => ∃ sentPrevious,
      reachesAcknowledged held sentPrevious = true ∧ WriterBound r.acked sentPrevious
  | .sealHeldTerminalAt held => r.acked ≤ held
  | _ => True

/-- The quarantine route is admitted once the writer reported its held seal and the cell's check
passed. -/
theorem Admitted.ofReport {M : Type} {r : Replacement M} {held sentPrevious : Nat}
    {acknowledged : Option Nat} (final : Final r.acked acknowledged)
    (reported : reportsHeld acknowledged sentPrevious = true)
    (reaches : reachesAcknowledged held sentPrevious = true) : Admitted r (.recoverHotAt held) :=
  (⟨sentPrevious, reaches, writerBound final reported⟩ :
    ∃ sentPrevious, reachesAcknowledged held sentPrevious = true ∧ WriterBound r.acked sentPrevious)

/-- `ConsumerContract.onlySeal`. -/
theorem onlySeal (route : Route) : route.entry = .seal := by
  cases route <;> rfl

/-- `ConsumerContract.heldBound`. -/
theorem heldBound {M : Type} {r : Replacement M} {route : Route} (admitted : Admitted r route) :
    ∀ h, route.held = some h → r.acked ≤ h := by
  intro h held
  cases route with
  | recoverHotAt last =>
    simp only [Route.held, Option.some.injEq] at held
    subst held
    obtain ⟨sentPrevious, reaches, written⟩ := admitted
    exact Nat.le_trans written (of_decide_eq_true reaches)
  | sealHeldTerminalAt last =>
    simp only [Route.held, Option.some.injEq] at held
    subst held
    exact admitted
  | _ => simp [Route.held] at held

/-- RTDB satisfies Logkeeper's contract on every admitted route. -/
theorem contract {M : Type} {r : Replacement M} {route : Route} (admitted : Admitted r route) :
    ConsumerContract r route.held route.entry :=
  ⟨onlySeal route, heldBound admitted⟩

/-- With Logkeeper's seal obligations, every member an RTDB replacement repairs converges on one
end that loses no acknowledged append. -/
theorem converges {M : Type} {r : Replacement M} {route : Route}
    (lk : route.entry = .seal → SealObligations r route.held) (admitted : Admitted r route) :
    Converges r :=
  successor_converges lk (contract admitted)

/-- The quarantine check is not vacuous: a held seal ending before the sent batch's predecessor
end is refused. -/
theorem reachesAcknowledged_refuses : reachesAcknowledged 2 3 = false := by decide

def fenceFollows (applied recovered : Nat) (named : Bool) : Prop :=
  applied < recovered ∨ (applied = recovered ∧ named = true)

def fenceSent (confirmed seen : Bool) : FenceSent :=
  if confirmed then .confirmed else if seen then .unconfirmed else .notSent

theorem a_move_preserves_the_applied_prefix {applied recovered : Nat} {named : Bool}
    (valid : fenceFollows applied recovered named) :
    applied ≤ recovered ∧ (recovered = applied → named = true) := by
  rcases valid with later | ⟨same, bound⟩
  · exact ⟨Nat.le_of_lt later, fun eq => False.elim (Nat.ne_of_lt later eq.symm)⟩
  · exact ⟨Nat.le_of_eq same, fun _ => bound⟩

theorem a_seen_or_confirmed_fence_withdraws (s : Seat) (confirmed seen : Bool)
    (sent : confirmed = true ∨ seen = true) :
    (s.run (afterMove (fenceSent confirmed seen) s.serving.isSome)).serving = none := by
  apply a_fence_that_may_land_leaves_no_writer
  cases confirmed <;> cases seen <;> simp [fenceSent, FenceSent.mayClose] at sent ⊢

end RTDB.System.SuccessorCut
