import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 §6 (§6.3 steps 1, 2, 5, 6, §6.6, §6.8, V1, V5, V9, O-M2): home's slot ledger, the participant hold and the
installed end.

(a) Every participant's stream holds its `Slot` at `v` above every lower version of that stream and below every later
one (V1): home appends a frame of a stream only above that stream's last frame and at a version still outstanding to it
(`admit_batch`), so every stream's frames land in increasing version order
(`landing_keeps_the_stream_increasing`, `a_slot_lies_between_its_stream_s_lower_and_later_frames`); and home builds a
participant's `Slot` only once no lower version of its stream is outstanding (`behalf_batch`), so the `Slot` strands no
lower granted frame, which the stream would refuse once the `Slot` landed (`a_due_slot_strands_no_lower_frame`,
`a_lower_frame_after_the_slot_is_refused`).
(b) A committed `Settle{v + 1}` is admitted only from the slot's coordinator, under the epoch its Slots name, at the
version after the slot, while the slot is undecided, and once every participant's `Slot` landed and none failed
(`SlotLedger::admit`; `a_committed_settle_is_its_coordinator_s_after_every_slot`). A participant's `Slot` that is
refused, or whose append's outcome was lost, fails the slot (`SlotLedger::refused`), so it can only be voided.
(c) Each participant gets one ending of each of its slots (exactly one: `RTDB.Multi.LostEnding`), an `Apply` of its
share iff the slot's end is committed and the `Settle` named a share for it, else a `Void`
(`an_apply_iff_committed_with_a_share`). The end is decided once, by the first of: the coordinator's `Settle` landing,
the installed end, a home reseat (`the_end_is_the_first_decision`, `the_end_never_changes`); so an `Apply` is written iff
the log holds a committed `Settle` before the coordinator's installed end. A participant whose share the committed
`Settle` does not name gets a `Void`, which folds nothing, as an empty share would. Its endings land in slot order
(`SlotLedger::may_end`; `ending_in_slot_order_keeps_the_order`, `opening_a_later_slot_keeps_the_order`).
(d) A participant is granted no version while one of its slots has not ended (`SlotLedger::holds` in
`Home::{grant_for, grant_slot_for}`; `RTDB.Multi.SlotHold.a_held_participant_is_granted_nothing`). Its slot version is
fresh, above every version it was granted before, and its `Slot` waits for every lower one ((a)), so when its ending
lands every transaction of its stream lies below the slot, and the `Apply`'s fold at `v` is admitted
(`every_run_keeps_the_hold`, `the_apply_folds_above_every_transaction_of_its_participant`).
(d') Home's own records take versions of home's stream through `begin_record`, which grants by home's sequencer, not
`grant_for`. Since 9ee84c9a10 a `Place` or a `Restored` section begun with `after_slot` is refused `HOME_SLOT_HELD`
(Busy) under home's state lock while `SlotLedger::holds(HOME)`, and `Home::place` and `fork::restore`
(`begin_global_after_slot`) wait through `begin_waiting`, retrying on `globals_committed`, which the slot's ending bumps;
so a restore or placement never lands inside a slot that holds home: while home's slot at `v` is open, every such record
lies below `v`, and one begun later takes a fresh version above it once the ending landed
(`a_held_home_refuses_a_restore_or_placement`, `every_home_run_keeps_its_records_out_of_its_slot`,
`a_restore_or_placement_never_lands_inside_a_slot_that_holds_home`,
`after_the_ending_a_waiting_record_lands_above_the_slot`). Census sections, `recover_lost` markers and a `RootPublish`
fold nothing and still take their version at once. The fence is exempt (`place_record(.., false)`, only in
`Home::fence`, `shells/fence-place.json`, ca6ee2403a): the slot its dead coordinator never settled ends only by the
fence's own `install_end`, so a waiting fence would never end it (`the_fence_s_place_is_not_held`,
`the_fence_ends_a_slot_that_holds_home`); that the fence's `Place` moves no place, only the epoch, is a premise.
(e) A participant is complete through `x ≥ v` only once its ending of the slot at `v` landed (`open_through` in
`Home::{complete_through, completeness}`; `a_participant_is_complete_through_its_slot_only_once_its_ending_landed`).
(f) After a fence of the coordinator (`Home::fence` then `install_end`) every undecided slot of its fenced epochs is
voided, after the `Settle`s its stream holds are read back and folded first, so a `Settle` that landed with its outcome
lost still decides its slot (`a_committed_settle_read_back_decides_the_installed_end`); after it no `Settle` of the
fenced epoch is admitted (`no_settle_is_admitted_once_decided`, and `admit_batch`'s epoch check, V9). A reseated home is
its own installed end: `SlotLedger::resumed` decides a slot by the `Settle` its log holds and voids every other one
(`a_reseat_voids_every_slot_its_log_holds_no_settle_for`, `a_reseat_keeps_a_committed_settle_its_log_holds`).

Premises, bound in the shell, not modelled: a `Slot` lands only on its participant's behalf (a writer's own `Slot` is
refused by `SlotLedger::admit`), so the landed `Slot`s are a subset of the participants and `slotted.len() ==
holds.len()` means every participant's `Slot` landed, which the model states per participant; home is its log's one
appender, so the stream read back once a later append of home's committed is final (as in `RTDB.Multi.LostEnding`).

Production correspondence (`shells/xact-ledger.json`; `SlotLedger::holds`, the grant wait and (d')'s home hold
(`Home::{begin_record, begin_waiting, begin_global_after_slot, place, place_record}`, `fork::restore`) are also bound in
`shells/xact-hold.json`, `take_granted`'s fold of the pushed frames in `shells/xact-hold.json` and
`shells/global-gate.json`):
- `rust/crates/shard/src/multi/xacts.rs`: `XactLedger::{open, may_end, record, admit, landed, decide, refused,
  installed, open_through, resumed}`.
- `rust/crates/shard/src/multi/home.rs`: `Home::{behalf_batch, admit_batch, append_group, fence, install_end,
  complete_through, grant_for, grant_slot_for}`, `<Home as ShardPort>::completeness`, `HomeResume::of_frames`.
- `rust/crates/shard/src/multi/lane.rs`: `drive` (an idle participant folds what home appended on its behalf).
-/

namespace RTDB.Multi.SlotLedger

/-! ## (a) A participant's `Slot` in its stream's order -/

/-- `admit_batch` on one stream: a frame lands only above every frame the stream holds and at a version still
outstanding to the stream. -/
def admits (stream outstanding : List Nat) (v : Nat) : Bool :=
  stream.all (fun w => decide (w < v)) && decide (v ∈ outstanding)

theorem an_admitted_frame_keeps_the_stream_increasing {stream outstanding : List Nat} {v : Nat}
    (increasing : stream.Pairwise (· < ·)) (admitted : admits stream outstanding v = true) :
    (stream ++ [v]).Pairwise (· < ·) := by
  unfold admits at admitted
  rw [Bool.and_eq_true, List.all_eq_true] at admitted
  rw [List.pairwise_append]
  refine ⟨increasing, List.pairwise_singleton _ _, ?_⟩
  intro a ha b hb
  rw [List.mem_singleton] at hb
  rw [hb]
  exact of_decide_eq_true (admitted.1 a ha)

/-- A frame offered to the stream with what is outstanding to it then: it lands iff `admit_batch` admits it. -/
def land (stream : List Nat) (offer : List Nat × Nat) : List Nat :=
  if admits stream offer.1 offer.2 then stream ++ [offer.2] else stream

theorem landing_keeps_the_stream_increasing :
    ∀ (offers : List (List Nat × Nat)) (stream : List Nat), stream.Pairwise (· < ·) →
      (offers.foldl land stream).Pairwise (· < ·)
  | [], _, increasing => increasing
  | offer :: rest, stream, increasing => by
    show (rest.foldl land (land stream offer)).Pairwise (· < ·)
    apply landing_keeps_the_stream_increasing rest
    unfold land
    by_cases admitted : admits stream offer.1 offer.2 = true
    · rw [ite_eq_left admitted]
      exact an_admitted_frame_keeps_the_stream_increasing increasing admitted
    · rw [ite_eq_right admitted]
      exact increasing

/-- (a) In an increasing stream, the `Slot` at `v` lies above every frame before it and below every frame after it. -/
theorem a_slot_lies_between_its_stream_s_lower_and_later_frames {before after : List Nat} {v : Nat}
    (increasing : (before ++ v :: after).Pairwise (· < ·)) :
    (∀ w ∈ before, w < v) ∧ (∀ w ∈ after, v < w) := by
  rw [List.pairwise_append] at increasing
  obtain ⟨_, tail, across⟩ := increasing
  refine ⟨fun w hw => across w hw v (List.mem_cons_self ..), ?_⟩
  exact (List.pairwise_cons.mp tail).1

/-- `behalf_batch` for a `Slot` at `v`: due only once no lower version of the participant's stream is outstanding. -/
def slotDue (outstanding : List Nat) (v : Nat) : Bool := outstanding.all (fun w => !decide (w < v))

/-- (a) A due `Slot` strands no lower granted frame: everything still outstanding to its stream lies at or above it. -/
theorem a_due_slot_strands_no_lower_frame {outstanding : List Nat} {v : Nat} (due : slotDue outstanding v = true) :
    ∀ w ∈ outstanding, v ≤ w := by
  intro w hw
  unfold slotDue at due
  rw [List.all_eq_true] at due
  have lower := due w hw
  cases h : decide (w < v)
  · exact Nat.not_lt.mp (of_decide_eq_false h)
  · rw [h] at lower
    exact absurd lower Bool.false_ne_true

/-- (a) Once the `Slot` at `v` landed, a lower frame of its stream is refused: had the `Slot` gone while it was
outstanding, the frame would be lost. -/
theorem a_lower_frame_after_the_slot_is_refused (stream outstanding : List Nat) {v w : Nat} (lower : w < v) :
    admits (stream ++ [v]) outstanding w = false := by
  have above : ¬ v < w := Nat.not_lt.mpr (Nat.le_of_lt lower)
  simp [admits, List.all_append, above]

/-! ## (b) The coordinator's `Settle` -/

/-- One participant of an open slot: whether its `Slot` landed, whether it ended the slot, and whether the committed
`Settle` named a share for it. -/
structure Participant where
  shard : Nat
  slotted : Bool
  ended : Bool
  share : Bool
  deriving DecidableEq

inductive End where
  | committed
  | voided
  deriving DecidableEq

/-- An open slot of home's ledger. -/
structure Slot where
  version : Nat
  coordinator : Nat
  epoch : Nat
  participants : List Participant
  /-- A participant's `Slot` will never land: refused, or its append's outcome lost. -/
  failed : Bool
  decided : Option End
  deriving DecidableEq

/-- `SlotLedger::admit` for a `Settle` of `slot` from `shard` under `epoch` at `version`: the slot is open and
undecided, the `Settle` is its coordinator's under the epoch its Slots name, at the version after it, and a committed
one needs every participant's `Slot` landed, none failed, and shares for participants only (`sharesKnown`). -/
def admitSettle (slot : Slot) (shard epoch version : Nat) (committed sharesKnown : Bool) : Bool :=
  slot.decided.isNone && (decide (shard = slot.coordinator) && (decide (epoch = slot.epoch)
    && (decide (version = slot.version + 1)
    && (!committed || (!slot.failed && (slot.participants.all (·.slotted) && sharesKnown))))))

/-- (b) A committed `Settle` lands only from the slot's coordinator, under the epoch its Slots name, at `v + 1`, while
the slot is undecided, after every participant's `Slot` landed and none failed. -/
theorem a_committed_settle_is_its_coordinator_s_after_every_slot {slot : Slot} {shard epoch version : Nat}
    {sharesKnown : Bool} (admitted : admitSettle slot shard epoch version true sharesKnown = true) :
    shard = slot.coordinator ∧ epoch = slot.epoch ∧ version = slot.version + 1 ∧ slot.decided = none ∧
      slot.failed = false ∧ ∀ p ∈ slot.participants, p.slotted = true := by
  unfold admitSettle at admitted
  rw [Bool.and_eq_true] at admitted
  obtain ⟨undecided, admitted⟩ := admitted
  rw [Bool.and_eq_true] at admitted
  obtain ⟨coordinator, admitted⟩ := admitted
  rw [Bool.and_eq_true] at admitted
  obtain ⟨sameEpoch, admitted⟩ := admitted
  rw [Bool.and_eq_true] at admitted
  obtain ⟨after, ready⟩ := admitted
  have ready' : (!slot.failed && (slot.participants.all (·.slotted) && sharesKnown)) = true := ready
  rw [Bool.and_eq_true, Bool.and_eq_true, List.all_eq_true] at ready'
  obtain ⟨notFailed, slotted, _⟩ := ready'
  refine ⟨of_decide_eq_true coordinator, of_decide_eq_true sameEpoch, of_decide_eq_true after,
    Option.isNone_iff_eq_none.mp undecided, ?_, slotted⟩
  cases h : slot.failed
  · rfl
  · rw [h] at notFailed
    exact absurd notFailed Bool.false_ne_true

/-! ## (c), (f) The end, decided once -/

/-- `SlotLedger::decide`: the first decision sticks (`filter(|open| open.end.is_none())`). -/
def decideOnce (slot : Slot) (e : End) : Slot :=
  if slot.decided = none then { slot with decided := some e } else slot

theorem decideOnce_first {slot : Slot} (e : End) (undecided : slot.decided = none) :
    (decideOnce slot e).decided = some e := by
  simp [decideOnce, undecided]

theorem decideOnce_keeps {slot : Slot} {x : End} (e : End) (decided : slot.decided = some x) :
    (decideOnce slot e).decided = some x := by
  simp [decideOnce, decided]

/-- What decides a slot: its coordinator's `Settle` landing (`landed`, committed or refused), the installed end of a
fence (`installed`), or a home reseat (`resumed`). -/
inductive Event where
  | settleLands (committed : Bool)
  | installed
  | resumed
  deriving DecidableEq

def endOf : Event → End
  | .settleLands true => .committed
  | _ => .voided

def onEvent (slot : Slot) (event : Event) : Slot := decideOnce slot (endOf event)

theorem the_end_never_changes {x : End} : ∀ (events : List Event) (slot : Slot), slot.decided = some x →
    (events.foldl onEvent slot).decided = some x
  | [], _, decided => decided
  | event :: rest, slot, decided =>
    the_end_never_changes rest (onEvent slot event) (decideOnce_keeps (endOf event) decided)

/-- (c) The end is the first decision: committed iff the first is a committed `Settle`. -/
theorem the_end_is_the_first_decision (event : Event) (rest : List Event) {slot : Slot}
    (undecided : slot.decided = none) : ((event :: rest).foldl onEvent slot).decided = some (endOf event) :=
  the_end_never_changes rest (onEvent slot event) (decideOnce_first (endOf event) undecided)

inductive Ending where
  | applyShare
  | void
  deriving DecidableEq

/-- `SlotLedger::record` for a participant's ending. -/
def ending (slot : Slot) (p : Participant) : Ending :=
  if slot.decided = some .committed ∧ p.share = true then .applyShare else .void

/-- (c) A participant's ending is an `Apply` of its share iff the slot ended committed and the `Settle` named its
share; otherwise a `Void`. -/
theorem an_apply_iff_committed_with_a_share (slot : Slot) (p : Participant) :
    ending slot p = .applyShare ↔ (slot.decided = some .committed ∧ p.share = true) := by
  unfold ending
  by_cases h : slot.decided = some .committed ∧ p.share = true
  · rw [ite_eq_left h]
    exact ⟨fun _ => h, fun _ => rfl⟩
  · rw [ite_eq_right h]
    exact ⟨fun e => (by cases e), fun c => absurd c h⟩

/-- (f) A decided slot admits no `Settle`: after the installed end none of the fenced epoch lands. -/
theorem no_settle_is_admitted_once_decided {slot : Slot} {x : End} (decided : slot.decided = some x)
    (shard epoch version : Nat) (committed sharesKnown : Bool) :
    admitSettle slot shard epoch version committed sharesKnown = false := by
  unfold admitSettle
  simp [decided]

/-- `SlotLedger::installed(coordinator, epoch)`: every undecided slot `coordinator` coordinates under an epoch below
`epoch` is voided. -/
def install (coordinator epoch : Nat) (slot : Slot) : Slot :=
  if slot.coordinator = coordinator ∧ slot.epoch < epoch then decideOnce slot .voided else slot

theorem install_keeps {slot : Slot} {x : End} (coordinator epoch : Nat) (decided : slot.decided = some x) :
    (install coordinator epoch slot).decided = some x := by
  unfold install
  by_cases fenced : slot.coordinator = coordinator ∧ slot.epoch < epoch
  · rw [ite_eq_left fenced]
    exact decideOnce_keeps _ decided
  · rw [ite_eq_right fenced]
    exact decided

/-- (f) The installed end decides every slot of the fenced epochs. -/
theorem the_installed_end_decides_every_slot_of_the_fenced_epochs {slot : Slot} {coordinator epoch : Nat}
    (fenced : slot.coordinator = coordinator ∧ slot.epoch < epoch) :
    ∃ x, (install coordinator epoch slot).decided = some x := by
  unfold install
  rw [ite_eq_left fenced]
  cases h : slot.decided with
  | none => exact ⟨.voided, decideOnce_first _ h⟩
  | some x => exact ⟨x, decideOnce_keeps _ h⟩

/-- `Home::install_end`: the coordinator's `Settle`s read back from its stream are folded first (`landed`), then the
fenced epochs' undecided slots are voided (`installed`). -/
def installEnd (readBack : List Bool) (coordinator epoch : Nat) (slot : Slot) : Slot :=
  install coordinator epoch ((readBack.map Event.settleLands).foldl onEvent slot)

/-- (f) A committed `Settle` whose append's outcome was lost, read back from the coordinator's stream, decides the
installed end committed. -/
theorem a_committed_settle_read_back_decides_the_installed_end {slot : Slot} {coordinator epoch : Nat}
    (rest : List Bool) (undecided : slot.decided = none) :
    (installEnd (true :: rest) coordinator epoch slot).decided = some .committed := by
  unfold installEnd
  exact install_keeps coordinator epoch
    (the_end_is_the_first_decision (.settleLands true) (rest.map Event.settleLands) undecided)

/-- `SlotLedger::resumed`: a slot is decided by the `Settle` its log holds, and every other open slot is voided. -/
def resume (logged : List Bool) (slot : Slot) : Slot :=
  decideOnce ((logged.map Event.settleLands).foldl onEvent slot) .voided

theorem a_reseat_voids_every_slot_its_log_holds_no_settle_for {slot : Slot} (undecided : slot.decided = none) :
    (resume [] slot).decided = some .voided :=
  decideOnce_first (slot := slot) .voided undecided

theorem a_reseat_keeps_a_committed_settle_its_log_holds {slot : Slot} (rest : List Bool)
    (undecided : slot.decided = none) : (resume (true :: rest) slot).decided = some .committed :=
  decideOnce_keeps .voided (the_end_is_the_first_decision (.settleLands true) (rest.map Event.settleLands) undecided)

/-! ## (c) Endings in slot order -/

/-- One slot a participant holds: its version, whether it is decided, and whether its ending landed on the
participant. -/
structure Held where
  version : Nat
  decided : Bool
  ended : Bool
  deriving DecidableEq

/-- `SlotLedger::may_end`: the slot is decided and every lower slot the participant holds has ended on it. -/
def mayEnd (slots : List Held) (s : Held) : Bool :=
  s.decided && slots.all (fun o => !decide (o.version < s.version) || o.ended)

/-- In slot order: below a slot ended on the participant, every slot it holds has ended. -/
def InOrder (slots : List Held) : Prop :=
  ∀ s ∈ slots, s.ended = true → ∀ o ∈ slots, o.version < s.version → o.ended = true

/-- `landed` of an ending of the slot at `v`. -/
def endAt (v : Nat) (o : Held) : Held := if o.version = v then { o with ended := true } else o

theorem endAt_version (v : Nat) (o : Held) : (endAt v o).version = o.version := by
  unfold endAt
  by_cases h : o.version = v
  · rw [ite_eq_left h]
  · rw [ite_eq_right h]

/-- (c) An ending that `may_end` lets go keeps the participant's endings in slot order. -/
theorem ending_in_slot_order_keeps_the_order {slots : List Held} {s : Held} (order : InOrder slots)
    (due : mayEnd slots s = true) : InOrder (slots.map (endAt s.version)) := by
  intro t' ht' ended' o' ho' lower'
  obtain ⟨t, ht, rfl⟩ := List.mem_map.mp ht'
  obtain ⟨o, ho, rfl⟩ := List.mem_map.mp ho'
  rw [endAt_version, endAt_version] at lower'
  unfold mayEnd at due
  rw [Bool.and_eq_true, List.all_eq_true] at due
  by_cases oAt : o.version = s.version
  · unfold endAt
    rw [ite_eq_left oAt]
  · have oSame : endAt s.version o = o := by
      unfold endAt
      rw [ite_eq_right oAt]
    rw [oSame]
    by_cases tAt : t.version = s.version
    · have below := due.2 o ho
      rw [tAt] at lower'
      simpa [lower'] using below
    · have tSame : endAt s.version t = t := by
        unfold endAt
        rw [ite_eq_right tAt]
      rw [tSame] at ended'
      exact order t ht ended' o ho lower'

/-- (c) A new slot opens at a fresh version, above every slot the participant holds, and not ended: the order holds. -/
theorem opening_a_later_slot_keeps_the_order {slots : List Held} {new : Held} (order : InOrder slots)
    (fresh : ∀ o ∈ slots, o.version < new.version) (pending : new.ended = false) : InOrder (slots ++ [new]) := by
  intro t ht ended o ho lower
  rw [List.mem_append, List.mem_singleton] at ht
  rw [List.mem_append, List.mem_singleton] at ho
  rcases ht with ht | isNew
  · rcases ho with ho | oNew
    · exact order t ht ended o ho lower
    · rw [oNew] at lower
      exact absurd lower (Nat.lt_asymm (fresh t ht))
  · rw [isNew, pending] at ended
    exact absurd ended Bool.false_ne_true

/-! ## (d) The participant hold and the `Apply`'s fold -/

/-- One participant: the sequencer's next fresh version, the versions of its stream's transactions, and its open slot
it has not ended. -/
structure Part where
  next : Nat
  txs : List Nat
  slot : Option Nat

inductive Step where
  /-- `grant_for` / `grant_slot_for` to the participant: only while no open slot holds it (`held`). -/
  | grant
  /-- `grant_slot_for` opens a slot naming it at a fresh version. -/
  | openSlot
  /-- Its ending lands (`landed`): the hold is released. -/
  | ending

def step (p : Part) : Step → Part
  | .grant => if p.slot = none then { p with txs := p.next :: p.txs, next := p.next + 1 } else p
  | .openSlot => if p.slot = none then { p with slot := some p.next, next := p.next + 1 } else p
  | .ending => { p with slot := none }

/-- Every transaction is below the next fresh version, and an open slot lies below it and above every transaction. -/
def Inv (p : Part) : Prop :=
  (∀ w ∈ p.txs, w < p.next) ∧ ∀ v, p.slot = some v → v < p.next ∧ ∀ w ∈ p.txs, w < v

theorem a_step_keeps_the_hold (p : Part) (s : Step) (inv : Inv p) : Inv (step p s) := by
  unfold Inv at inv ⊢
  obtain ⟨below, slotted⟩ := inv
  cases s with
  | grant =>
    by_cases free : p.slot = none
    · have stepped : step p .grant = { p with txs := p.next :: p.txs, next := p.next + 1 } := by
        simp [step, free]
      rw [stepped]
      refine ⟨?_, ?_⟩
      · intro w hw
        rcases List.mem_cons.mp hw with same | earlier
        · rw [same]
          exact Nat.lt_succ_self _
        · exact Nat.lt_succ_of_lt (below w earlier)
      · intro v hv
        have slotIs : p.slot = some v := hv
        rw [free] at slotIs
        exact absurd slotIs (by simp)
    · have stepped : step p .grant = p := by
        simp [step, free]
      rw [stepped]
      exact ⟨below, slotted⟩
  | openSlot =>
    by_cases free : p.slot = none
    · have stepped : step p .openSlot = { p with slot := some p.next, next := p.next + 1 } := by
        simp [step, free]
      rw [stepped]
      refine ⟨fun w hw => Nat.lt_succ_of_lt (below w hw), ?_⟩
      intro v hv
      have same : p.next = v := Option.some.inj hv
      rw [← same]
      exact ⟨Nat.lt_succ_self _, below⟩
    · have stepped : step p .openSlot = p := by
        simp [step, free]
      rw [stepped]
      exact ⟨below, slotted⟩
  | ending =>
    refine ⟨below, ?_⟩
    intro v hv
    have slotIs : (none : Option Nat) = some v := hv
    exact absurd slotIs (by simp)

theorem every_run_keeps_the_hold : ∀ (steps : List Step) (p : Part), Inv p → Inv (steps.foldl step p)
  | [], _, inv => inv
  | s :: rest, p, inv => every_run_keeps_the_hold rest (step p s) (a_step_keeps_the_hold p s inv)

theorem a_new_participant_holds_the_invariant (next : Nat) : Inv ⟨next, [], none⟩ := by
  unfold Inv
  exact ⟨fun w hw => by simp at hw, fun v hv => by simp at hv⟩

/-- Today's fold admits the `Apply`'s share at `v` only above every transaction the participant's state holds. -/
def applyAdmitted (txs : List Nat) (v : Nat) : Bool := txs.all (fun w => decide (w < v))

/-- (d) While its slot at `v` is open, every transaction of the participant lies below `v`: the `Apply` folds there. -/
theorem the_apply_folds_above_every_transaction_of_its_participant {p : Part} {v : Nat} (inv : Inv p)
    (opened : p.slot = some v) : applyAdmitted p.txs v = true := by
  unfold Inv at inv
  unfold applyAdmitted
  rw [List.all_eq_true]
  intro w hw
  exact decide_eq_true ((inv.2 v opened).2 w hw)

/-! ## (d') Home's restore and placement records wait on a slot that holds home (9ee84c9a10) -/

/-- What a frame of home's own stream that `begin_record` versions carries. -/
inductive Kind where
  | restored
  | place
  | census
  | marker
  | rootPublish
  deriving DecidableEq

/-- A `Restored` section (a restore cap) or a `Place` changes what an `Apply` at `v` folds its effects against; census
sections, `recover_lost` markers and a `RootPublish` change no fold state. -/
def Kind.movesFold : Kind → Bool
  | .restored => true
  | .place => true
  | _ => false

/-- Home as a participant: its sequencer's next fresh version, the versions of the restore and placement records it
began with `after_slot`, and its open slot it has not ended. -/
structure HomePart where
  fresh : Nat
  changes : List Nat
  slot : Option Nat
  deriving DecidableEq

inductive HomeStep where
  /-- `grant_slot_for` opens a slot naming home at a fresh version, only while no open slot holds it. -/
  | openSlot
  /-- Home's ending of the slot lands (`landed`, or the installed end voids it): the hold is released. -/
  | ending
  /-- `begin_record(record, sections, gate, after_slot)` for a frame of `kind`. -/
  | record (kind : Kind) (afterSlot : Bool)

/-- `begin_record` refuses `HOME_SLOT_HELD` (Busy) for a `Place` or a `Restored` section begun with `after_slot` while
`SlotLedger::holds(HOME)`, under home's state lock, before it takes a version. -/
def refuses (p : HomePart) (kind : Kind) (afterSlot : Bool) : Bool :=
  afterSlot && kind.movesFold && p.slot.isSome

def homeStep (p : HomePart) : HomeStep → HomePart
  | .openSlot => if p.slot = none then { p with slot := some p.fresh, fresh := p.fresh + 1 } else p
  | .ending => { p with slot := none }
  | .record kind afterSlot =>
    if refuses p kind afterSlot then p
    else if afterSlot && kind.movesFold then { p with changes := p.fresh :: p.changes, fresh := p.fresh + 1 }
    else { p with fresh := p.fresh + 1 }

/-- Every record taken lies below the next fresh version, and an open slot lies below it and above every restore or
placement record begun with `after_slot`. -/
def HomeInv (p : HomePart) : Prop :=
  (∀ w ∈ p.changes, w < p.fresh) ∧ ∀ v, p.slot = some v → v < p.fresh ∧ ∀ w ∈ p.changes, w < v

/-- A refused record leaves home as it was: no version is taken. -/
theorem a_held_home_refuses_a_restore_or_placement {p : HomePart} {kind : Kind} {v : Nat} (moves : kind.movesFold = true)
    (opened : p.slot = some v) : homeStep p (.record kind true) = p := by
  have refused : refuses p kind true = true := by
    simp only [refuses, moves, opened, Option.isSome_some, Bool.and_self]
  simp only [homeStep]
  rw [ite_eq_left refused]

theorem a_home_step_keeps_its_records_out_of_its_slot (p : HomePart) (s : HomeStep) (inv : HomeInv p) :
    HomeInv (homeStep p s) := by
  unfold HomeInv at inv ⊢
  obtain ⟨below, slotted⟩ := inv
  cases s with
  | openSlot =>
    by_cases free : p.slot = none
    · have stepped : homeStep p .openSlot = { p with slot := some p.fresh, fresh := p.fresh + 1 } := by
        simp only [homeStep]
        rw [ite_eq_left free]
      rw [stepped]
      refine ⟨fun w hw => Nat.lt_succ_of_lt (below w hw), ?_⟩
      intro v hv
      have same : p.fresh = v := Option.some.inj hv
      rw [← same]
      exact ⟨Nat.lt_succ_self _, below⟩
    · have stepped : homeStep p .openSlot = p := by
        simp only [homeStep]
        rw [ite_eq_right free]
      rw [stepped]
      exact ⟨below, slotted⟩
  | ending =>
    refine ⟨below, ?_⟩
    intro v hv
    have slotIs : (none : Option Nat) = some v := hv
    exact absurd slotIs (by simp)
  | record kind afterSlot =>
    by_cases refused : refuses p kind afterSlot = true
    · have stepped : homeStep p (.record kind afterSlot) = p := by
        simp only [homeStep]
        rw [ite_eq_left refused]
      rw [stepped]
      exact ⟨below, slotted⟩
    · by_cases moving : (afterSlot && kind.movesFold) = true
      · have free : p.slot = none := by
          cases hs : p.slot with
          | none => rfl
          | some v =>
            exfalso
            apply refused
            simp only [refuses, moving, hs, Option.isSome_some, Bool.and_self]
        have stepped : homeStep p (.record kind afterSlot) =
            { p with changes := p.fresh :: p.changes, fresh := p.fresh + 1 } := by
          simp only [homeStep]
          rw [ite_eq_right refused, ite_eq_left moving]
        rw [stepped]
        refine ⟨?_, ?_⟩
        · intro w hw
          rcases List.mem_cons.mp hw with same | earlier
          · rw [same]
            exact Nat.lt_succ_self _
          · exact Nat.lt_succ_of_lt (below w earlier)
        · intro v hv
          have slotIs : p.slot = some v := hv
          rw [free] at slotIs
          exact absurd slotIs (by simp)
      · have stepped : homeStep p (.record kind afterSlot) = { p with fresh := p.fresh + 1 } := by
          simp only [homeStep]
          rw [ite_eq_right refused, ite_eq_right moving]
        rw [stepped]
        refine ⟨fun w hw => Nat.lt_succ_of_lt (below w hw), ?_⟩
        intro v hv
        have slotIs : p.slot = some v := hv
        exact ⟨Nat.lt_succ_of_lt (slotted v slotIs).1, (slotted v slotIs).2⟩

theorem every_home_run_keeps_its_records_out_of_its_slot :
    ∀ (steps : List HomeStep) (p : HomePart), HomeInv p → HomeInv (steps.foldl homeStep p)
  | [], _, inv => inv
  | s :: rest, p, inv =>
    every_home_run_keeps_its_records_out_of_its_slot rest (homeStep p s) (a_home_step_keeps_its_records_out_of_its_slot p s inv)

theorem a_fresh_home_holds_the_invariant (fresh : Nat) : HomeInv ⟨fresh, [], none⟩ := by
  unfold HomeInv
  exact ⟨fun w hw => by simp at hw, fun v hv => by simp at hv⟩

/-- (d') A restore or placement never lands inside a slot that holds home: while home's slot at `v` is open, every
`Restored` or `Place` record begun with `after_slot` lies below `v`, and one begun after it waits for the ending
(`a_held_home_refuses_a_restore_or_placement`), then takes a fresh version above `v`. With (a), each record below `v`
lands on home's stream before home's `Slot` at `v`, so home's `Apply` at `v` folds its share against the state and
placement its slot began under. -/
theorem a_restore_or_placement_never_lands_inside_a_slot_that_holds_home {p : HomePart} {v : Nat} (inv : HomeInv p)
    (opened : p.slot = some v) : ∀ w ∈ p.changes, w < v := by
  unfold HomeInv at inv
  exact fun w hw => (inv.2 v opened).2 w hw

/-- (d') Once home's ending lands, a waiting restore or placement record takes a version above the slot it waited on
(`begin_waiting` retries on `globals_committed`, which the ending bumps). -/
theorem after_the_ending_a_waiting_record_lands_above_the_slot {p : HomePart} {kind : Kind} {v : Nat}
    (inv : HomeInv p) (opened : p.slot = some v) (moves : kind.movesFold = true) :
    (homeStep (homeStep p .ending) (.record kind true)).changes = p.fresh :: p.changes ∧ v < p.fresh := by
  unfold HomeInv at inv
  refine ⟨?_, (inv.2 v opened).1⟩
  simp [homeStep, refuses, moves]

/-- The fence is exempt (`place_record(.., false)`, only in `Home::fence`, rule `shells/fence-place.json`,
ca6ee2403a): its `Place` takes its version while a slot holds home, since the slot its dead coordinator never settled
ends only by the fence's own `install_end`. It moves no place, only the epoch, so it changes nothing an `Apply` folds
against; that is a premise from the code, not modelled. -/
theorem the_fence_s_place_is_not_held (p : HomePart) : refuses p .place false = false := rfl

/-- The fence: its `Place` lands, then its installed end voids the dead coordinator's slots, home's included. With
`wait`, the `Place` is begun with `after_slot`. -/
def fence (wait : Bool) (p : HomePart) : HomePart :=
  if refuses p .place wait then p else homeStep (homeStep p (.record .place wait)) .ending

theorem the_fence_ends_a_slot_that_holds_home (p : HomePart) : (fence false p).slot = none := rfl

/-! ## (e) Completeness waits for the ending -/

/-- `SlotLedger::open_through(shard, x)`: a slot at or below `x` the participant holds and has not ended. -/
def openThrough (slots : List Held) (x : Nat) : Bool :=
  slots.any (fun o => decide (o.version ≤ x) && !o.ended)

/-- `completeness` / `complete_through`: nothing at or below `x` outstanding, and no slot open through `x`. -/
def complete (outstandingThrough : Bool) (slots : List Held) (x : Nat) : Bool :=
  !outstandingThrough && !openThrough slots x

/-- (e) A participant is complete through `x ≥ v` only once its ending of the slot at `v` landed. -/
theorem a_participant_is_complete_through_its_slot_only_once_its_ending_landed {outstandingThrough : Bool}
    {slots : List Held} {s : Held} {x : Nat} (member : s ∈ slots) (within : s.version ≤ x)
    (whole : complete outstandingThrough slots x = true) : s.ended = true := by
  unfold complete openThrough at whole
  rw [Bool.and_eq_true] at whole
  have notAny : slots.any (fun o => decide (o.version ≤ x) && !o.ended) = false := by
    cases hAny : slots.any (fun o => decide (o.version ≤ x) && !o.ended)
    · rfl
    · have d := whole.2
      rw [hAny] at d
      exact absurd d Bool.false_ne_true
  rw [List.any_eq_false] at notAny
  have notOpen := notAny s member
  cases h : s.ended
  · simp [within, h] at notOpen
  · rfl

/-! ## Controls -/

namespace Controls

/-- Mutation: a participant's `Slot` appended while a lower version of its stream is outstanding: that lower frame is
then refused, below the `Slot`. -/
theorem a_slot_ahead_of_a_lower_outstanding_frame_strands_it :
    slotDue [3, 5] 5 = false ∧ admits [5] [3] 3 = false ∧ admits [] [3] 3 = true := by
  decide

def unfinished : Slot := ⟨5, 1, 7, [⟨1, true, false, true⟩, ⟨2, false, false, true⟩], false, none⟩

/-- Mutation: a committed `Settle` admitted with a `Slot` owed. -/
def admitSettleWithSlotsOwed (slot : Slot) (shard epoch version : Nat) (committed sharesKnown : Bool) : Bool :=
  slot.decided.isNone && (decide (shard = slot.coordinator) && (decide (epoch = slot.epoch)
    && (decide (version = slot.version + 1) && (!committed || (!slot.failed && sharesKnown)))))

theorem admitting_a_committed_settle_with_a_slot_owed :
    admitSettleWithSlotsOwed unfinished 1 7 6 true true = true ∧ admitSettle unfinished 1 7 6 true true = false := by
  decide

/-- Mutation: a fenced coordinator's slot decided without reading its stream back: its committed `Settle`, which
landed with its outcome lost, is voided, and the participants void what the coordinator answered committed. -/
theorem installing_without_the_read_back_voids_a_landed_commit :
    (install 1 8 unfinished).decided = some .voided ∧ (installEnd [true] 1 8 unfinished).decided = some .committed := by
  decide

/-- Mutation: a participant's grant passes its open slot: a later transaction then lies above the slot, and the
`Apply` folds below it, which today's fold refuses. -/
def stepPassingTheHold (p : Part) : Step → Part
  | .grant => { p with txs := p.next :: p.txs, next := p.next + 1 }
  | s => step p s

theorem passing_the_hold_refuses_the_apply :
    applyAdmitted ([Step.openSlot, .grant].foldl stepPassingTheHold ⟨0, [], none⟩).txs 0 = false ∧
      applyAdmitted ([Step.openSlot, .grant].foldl step ⟨0, [], none⟩).txs 0 = true := by
  decide

/-- Mutation: a higher slot ended on a participant before a lower one. -/
def mayEndOutOfOrder (slots : List Held) (s : Held) : Bool := s.decided

theorem ending_a_higher_slot_first_breaks_the_order :
    mayEndOutOfOrder [⟨1, true, false⟩, ⟨2, true, false⟩] ⟨2, true, false⟩ = true ∧
      mayEnd [⟨1, true, false⟩, ⟨2, true, false⟩] ⟨2, true, false⟩ = false ∧
      ¬ InOrder ([⟨1, true, false⟩, ⟨2, true, false⟩].map (endAt 2)) := by
  refine ⟨rfl, by decide, ?_⟩
  intro order
  have early := order ⟨2, true, true⟩ (by decide) rfl ⟨1, true, false⟩ (by decide) (by decide)
  exact absurd early Bool.false_ne_true

/-- Mutation: completeness that ignores the open slot. -/
def completeIgnoringSlots (outstandingThrough : Bool) (slots : List Held) (x : Nat) : Bool := !outstandingThrough

theorem completeness_without_the_slot_passes_an_unended_participant :
    completeIgnoringSlots false [⟨5, true, false⟩] 6 = true ∧ complete false [⟨5, true, false⟩] 6 = false := by
  decide

/-- Mutation: `begin_record` without the hold check (before 9ee84c9a10): a `Place` begun while home's slot at 0 is open
takes version 1, inside the slot. -/
def homeStepUnheld (p : HomePart) : HomeStep → HomePart
  | .record kind afterSlot =>
    if afterSlot && kind.movesFold then { p with changes := p.fresh :: p.changes, fresh := p.fresh + 1 }
    else { p with fresh := p.fresh + 1 }
  | s => homeStep p s

theorem a_place_without_the_hold_lands_inside_the_slot :
    [HomeStep.openSlot, .record .place true].foldl homeStepUnheld ⟨0, [], none⟩ = ⟨2, [1], some 0⟩ ∧
      [HomeStep.openSlot, .record .place true].foldl homeStep ⟨0, [], none⟩ = ⟨1, [], some 0⟩ := by
  decide

/-- Mutation: the hold checked for a `Place` only: a `Restored` section lands inside the slot. -/
def homeStepPlaceOnly (p : HomePart) : HomeStep → HomePart
  | .record .restored true => { p with changes := p.fresh :: p.changes, fresh := p.fresh + 1 }
  | s => homeStep p s

theorem a_restore_without_the_hold_lands_inside_the_slot :
    [HomeStep.openSlot, .record .restored true].foldl homeStepPlaceOnly ⟨0, [], none⟩ = ⟨2, [1], some 0⟩ ∧
      [HomeStep.openSlot, .record .restored true].foldl homeStep ⟨0, [], none⟩ = ⟨1, [], some 0⟩ := by
  decide

/-- Mutation: the fence waits on home's slot: the dead coordinator's slot that holds home is never ended. -/
theorem a_fence_waiting_on_the_slot_never_ends_it :
    (fence true ⟨1, [], some 0⟩).slot = some 0 ∧ (fence false ⟨1, [], some 0⟩).slot = none := by
  decide

end Controls

end RTDB.Multi.SlotLedger
