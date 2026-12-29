import RTDB.Core.History.Time
import RTDB.Log.StreamBasis

/-!
`grant_aligned_is_reserve` (SHARD-v1 §3 step 2, §5, §10 and §11 F1, F13; engine audit A2, A3, A27): the home
sequencer's aligned grant at N = 1 is today's reservation.

Source, bound step by step in `shells/funded-clock-range.json`:
- `writer/src/pipeline/sequencer.rs`: `Sequencer::{grant, batch, took, resume}`, `home` and `issue`.
  Production uses the aligned line, the owner gate and one observed floor per batch.
  `witnessed_batch` and `witnessed_iff` derive the grants before checking the parallel path's
  signed id and time limits. `parallel_iff` derives those checks from every assigned key.
  A single decision may still receive a grant whose clock refuses.
  Framed, heterogeneous and gated requests below are reference cases only.
  `verification/verus/system_time` checks the parallel cursor, both traversals and its endpoint checks.
- `writer/src/pipeline.rs`: `Speculation::{grant_at_floor, grant_batch_at_floor, after_grant, take_grant}`.
  `decide_group` in `pipeline/writer/decisions.rs` attempts `try_parallel_adapter_wave` with single-slot requests.
  Advancing inside the returned batch does not take a grant.
- `writer/src/pipeline/writer.rs`: the `Sequencer::resume` of `recover_writer`'s reload and replay resume and of
  `begin_write_recovery`, and `install_writer`'s `sequencer::home` at the selected version. `decide_terminal`'s `Refuse`
  was an instance until the two-record timed protocol was deleted (Pass E, 9d2d9492d5); no live caller frees versions
  by a `Refuse` any more.
- `writer/src/speculation.rs`: `SpeculativeHead::grant_predecessor_time` combines the selected
  speculative cut with the durable witness and restore times and the latest inherited erase. `granted_cut_iff` gives the exact
  condition for equivalence to a decision over the cut alone at the same floor.
- `tx/src/transact/decide.rs`: `decide_request`'s `match time` over `Input::time`, which `tx/src/decide.rs` takes from
  the decision context's `Frame::time`; with no grant it observes `now` (the funded receiver time and the workload and
  funded resolvers were retired with 3006f24173).
- `tx-contract/src/system_time.rs` `assign`, modelled by `RTDB.Core.History.Time.assign`.
- `history/src/frame_header/coordinates.rs`: `FrameCoordinates::{version, lsn, own_lsn, check_aligned}` at an aligned offset `d ≥ 0`.

Versions and log positions are `u64`s, with `checkedAdd = none` on overflow.
The coordinate model covers nonnegative offsets of the signed Rust stream.
-/

namespace RTDB.Writer.Sequencer

open RTDB.Core.History.Time

/-- The `u64` range. -/
def wordLimit : Nat := 2 ^ 64

/-- `u64::checked_add`. -/
def checkedAdd (a b : Nat) : Option Nat :=
  if a + b < wordLimit then some (a + b) else none

theorem checkedAdd_some {a b : Nat} (fits : a + b < wordLimit) : checkedAdd a b = some (a + b) := by
  unfold checkedAdd
  rw [ite_eq_left fits]

theorem checkedAdd_eq {a b c : Nat} (sum : checkedAdd a b = some c) : a + b = c := by
  unfold checkedAdd at sum
  split at sum
  · exact Option.some.inj sum
  · cases sum

/-- A transaction's own version and the optional adjacent terminal of the general model.
The writer specializes this choice to `.one`. -/
inductive Slots where
  | one
  | framed
  deriving DecidableEq, Repr

/-- Required width in the layout specification, independent of the grant algorithm. -/
def Slots.count : Slots → Nat
  | .one => 1
  | .framed => 2

/-- `Slots::of`. -/
def Slots.ofTerminal (terminal : Bool) : Slots :=
  if terminal then .framed else .one

/-- The terminal version a grant at `version` names. -/
def Slots.terminalAt : Slots → Nat → Option Nat
  | .one, _ => none
  | .framed, version => some (version + 1)

/-- A general ask. The writer takes the observed time and imposes no lead bound. -/
structure Request where
  floor : Int
  time : TimeReq
  slots : Slots

/-- The writer issues this ask with `terminal = false`. -/
def Request.observed (floor : Int) (terminal : Bool) : Request :=
  ⟨floor, .observed floor, Slots.ofTerminal terminal⟩

/-- A request that takes the observed time. -/
def Observed (request : Request) : Prop :=
  ∃ observation, request.time = .observed observation

/-- `observed_at`: the request, observing its batch's floor. The production `TimeReq` has only `Observed` and `Hint`
(the explicit arm is retired with e8fb8ba837); the reference type's `.explicit`, which no production request builds, is
kept unchanged here so the map stays total. -/
def observedAt : TimeReq → Int → TimeReq
  | .observed _, floor => .observed floor
  | .hint hint _, floor => .hint hint floor
  | .explicit requested observation, _ => .explicit requested observation

/-- `Grant`, without its seat: `(v, v + 1?, t)`. -/
structure Grant where
  version : Nat
  terminal : Option Nat
  time : Except TimeRefusal Int

/-- The version of the last record in a general grant. -/
def Grant.last (granted : Grant) : Nat :=
  granted.terminal.getD granted.version

/-- `GlobalGate`. -/
inductive Gate where
  | owner
  | shard (uncommitted : Option Nat)

/-- `GlobalGate::ceiling`. -/
def Gate.ceiling : Gate → Option Nat
  | .owner => none
  | .shard none => none
  | .shard (some global) => some (global - 1)

/-- `gate.ceiling().is_some_and(|ceiling| last > ceiling)`. -/
def Gate.passes (gate : Gate) (last : Nat) : Bool :=
  match gate.ceiling with
  | none => false
  | some ceiling => decide (ceiling < last)

/-- `Line`. -/
inductive Line where
  | aligned
  | multiplexed
  deriving DecidableEq

/-- The anomalies a grant raises: `exhausted()`, `version-unmapped`, `stream-misaligned` and the gate's
`transaction-order` fault. -/
inductive Fault where
  | exhausted
  | unmapped
  | misaligned
  | passesGlobal
  deriving DecidableEq, Repr

/-- The terminal of a request at `version`: `Slots::One => None`, `Slots::Framed => Some(version.checked_add(1)?)`. -/
def terminalOf : Slots → Nat → Option (Option Nat)
  | .one, _ => some none
  | .framed, version =>
    match checkedAdd version 1 with
    | some terminal => some (some terminal)
    | none => none

theorem terminalOf_some {slots : Slots} {version : Nat} {terminal : Option Nat}
    (found : terminalOf slots version = some terminal) : terminal = slots.terminalAt version := by
  cases slots with
  | one =>
    simp [terminalOf] at found
    subst found
    rfl
  | framed =>
    cases sum : checkedAdd version 1 with
    | none => simp [terminalOf, sum] at found
    | some bumped =>
      simp [terminalOf, sum] at found
      subst found
      simp [Slots.terminalAt, checkedAdd_eq sum]

/-- The time the sequencer follows after a grant: `if let Ok(time) = time { previous = Some(time) }`. -/
def advance (previous : Option Int) : Except TimeRefusal Int → Option Int
  | .ok t => some t
  | .error _ => previous

/-- One pass of `grant_on`'s loop body, up to the push. -/
def grantOne (line : Line) (coordinates : StreamBasis) (gate : Gate) (floor : Int) (version lsn : Nat)
    (previous : Option Int) (request : Request) : Except Fault Grant :=
  if line = .aligned ∧ coordinates.version lsn ≠ some version then .error .misaligned else
  match terminalOf request.slots version with
  | none => .error .exhausted
  | some terminal =>
    if gate.passes (terminal.getD version) then .error .passesGlobal else
    .ok ⟨version, terminal, assign none previous (observedAt request.time floor)⟩

/-- The batch cursor follows the same endpoint as `Speculation::after_grant`.
Only a nonfinal grant needs a successor, checked before advancing the log position. -/
def grantLoop (line : Line) (coordinates : StreamBasis) (gate : Gate) (floor : Int) :
    Nat → Nat → Option Int → List Request → Except Fault (List Grant)
  | _, _, _, [] => .ok []
  | version, lsn, previous, request :: rest =>
    match grantOne line coordinates gate floor version lsn previous request with
    | .error fault => .error fault
    | .ok granted =>
      if rest.isEmpty then .ok [granted] else
      match checkedAdd granted.last 1 with
      | none => .error .exhausted
      | some version' =>
        match checkedAdd lsn (version' - granted.version) with
        | none => .error .exhausted
        | some lsn' =>
          match grantLoop line coordinates gate floor version' lsn' (advance previous granted.time) rest with
          | .ok grants => .ok (granted :: grants)
          | .error fault => .error fault

/-- `batch.iter().map(|request| request.floor).max()`. -/
def maxFloor : List Request → Option Int
  | [] => none
  | request :: rest =>
    match maxFloor rest with
    | none => some request.floor
    | some floor => some (max request.floor floor)

/-- `Predecessor`: the next log position and the predecessor's time. -/
structure Predecessor where
  nextLsn : Nat
  time : Option Int

/-- `Sequencer::grant_on` for a sequencer whose highest taken version is `last`. -/
def grantOn (line : Line) (last : Nat) (coordinates : StreamBasis) (after : Predecessor) (gate : Gate)
    (batch : List Request) : Except Fault (List Grant) :=
  match maxFloor batch with
  | none => .ok []
  | some floor =>
    match checkedAdd last 1, coordinates.version after.nextLsn with
    | none, _ => .error .exhausted
    | some _, none => .error .unmapped
    | some above, some atNext =>
      grantLoop line coordinates gate floor (max above atNext) after.nextLsn after.time batch

/-- `Sequencer::grant`: home's own aligned grant. -/
def grant (last : Nat) : StreamBasis → Predecessor → Gate → List Request → Except Fault (List Grant) :=
  grantOn .aligned last

/-- Today's reservation, before the sequencer: `Writer::frame` took the version of the writer's next log position (and
the next version for a terminal), and the decision assigned its time against the predecessor at its floor. -/
def reservation (coordinates : StreamBasis) (after : Predecessor) (floor : Int) (terminal : Bool) : Grant :=
  ⟨after.nextLsn + coordinates.offset,
    if terminal then some (after.nextLsn + coordinates.offset + 1) else none,
    assign none after.time (.observed floor)⟩

theorem the_owner_has_no_ceiling : Gate.owner.ceiling = none := rfl

theorem the_owner_gate_never_stops_a_grant (last : Nat) : Gate.owner.passes last = false := rfl

/-- `grant_aligned_is_reserve`: with `last + 1 ≤ next_lsn + d`, one observed request's grant is today's reservation:
version `stream.version(next_lsn)`, a terminal at `version + 1` exactly when it is framed, and the time `assign(None,
time, Observed(floor))`. -/
theorem grant_aligned_is_reserve {last : Nat} {coordinates : StreamBasis} {after : Predecessor} {floor : Int}
    {terminal : Bool}
    (behind : last + 1 ≤ after.nextLsn + coordinates.offset)
    (room : after.nextLsn + coordinates.offset + 1 < wordLimit) :
    grant last coordinates after .owner [Request.observed floor terminal] =
      .ok [reservation coordinates after floor terminal] := by
  have above : checkedAdd last 1 = some (last + 1) := checkedAdd_some (by omega)
  have atNext : coordinates.version after.nextLsn = some (after.nextLsn + coordinates.offset) :=
    StreamBasis.version_some (by unfold wordLimit at room; omega)
  have fits : checkedAdd (after.nextLsn + coordinates.offset) 1 = some (after.nextLsn + coordinates.offset + 1) :=
    checkedAdd_some room
  have start : max (last + 1) (after.nextLsn + coordinates.offset) = after.nextLsn + coordinates.offset :=
    Nat.max_eq_right behind
  unfold grant grantOn
  cases terminal <;>
    simp [maxFloor, above, atNext, start, grantLoop, grantOne, terminalOf, fits, Gate.passes, Gate.ceiling,
      Request.observed, Slots.ofTerminal, observedAt, reservation]

theorem maxFloor_cons (request : Request) (rest : List Request) :
    ∃ floor, maxFloor (request :: rest) = some floor := by
  cases restFloor : maxFloor rest with
  | none => exact ⟨request.floor, by simp [maxFloor, restFloor]⟩
  | some restMax => exact ⟨max request.floor restMax, by simp [maxFloor, restFloor]⟩

/-- A grant whose first version would lie above the next log position's version is refused as misaligned: at N = 1
such a version is a hole. -/
theorem a_grant_above_the_next_log_position_is_refused {last : Nat} {coordinates : StreamBasis}
    {after : Predecessor} {gate : Gate} {request : Request} {rest : List Request}
    (ahead : after.nextLsn + coordinates.offset < last + 1) (room : last + 1 < wordLimit) :
    grant last coordinates after gate (request :: rest) = .error .misaligned := by
  have above : checkedAdd last 1 = some (last + 1) := checkedAdd_some room
  have atNext : coordinates.version after.nextLsn = some (after.nextLsn + coordinates.offset) :=
    StreamBasis.version_some (by unfold wordLimit at room; omega)
  have start : max (last + 1) (after.nextLsn + coordinates.offset) = last + 1 :=
    Nat.max_eq_left (Nat.le_of_lt ahead)
  have differ : coordinates.version after.nextLsn ≠ some (last + 1) := by
    rw [atNext]
    intro same
    have := Option.some.inj same
    omega
  obtain ⟨floor, found⟩ := maxFloor_cons request rest
  unfold grant grantOn
  simp only [found, above, atNext, start, grantLoop]
  simp [grantOne, differ]

/-- Single-slot decisions at one witnessed floor. A failed time assignment
    still returns a grant, without changing the next predecessor. -/
def witnessed (floor : Int) : Nat → Option Int → Nat → List Grant
  | _, _, 0 => []
  | first, previous, n + 1 =>
    let t := assign none previous (.observed floor)
    ⟨first, none, t⟩ :: witnessed floor (first + 1) (advance previous t) n

private theorem floor_replicate (floor : Int) (n : Nat) :
    maxFloor (List.replicate (n + 1) (.observed floor false)) = some floor := by
  induction n with
  | zero => rfl
  | succ n ih =>
    rw [List.replicate_succ, maxFloor, ih]
    simp [Request.observed]

private theorem loop_replicate {b : StreamBasis} {floor : Int} {previous : Option Int}
    {p v : Nat} (mapped : b.version p = some v) (n : Nat) :
    grantLoop .aligned b .owner floor v p previous
      (List.replicate (n + 1) (.observed floor false)) =
    if v + n < wordLimit then .ok (witnessed floor v previous (n + 1))
    else .error .exhausted := by
  induction n generalizing p v previous with
  | zero =>
    have fits : v < wordLimit := (StreamBasis.version_iff.mp mapped).2
    simp [grantLoop, grantOne, mapped, Request.observed, Slots.ofTerminal, terminalOf,
      Gate.passes, Gate.ceiling, observedAt, fits, witnessed]
  | succ n ih =>
    obtain ⟨aligned, _⟩ := StreamBasis.version_iff.mp mapped
    have single : grantOne .aligned b .owner floor v p previous (.observed floor false) =
        .ok ⟨v, none, assign none previous (.observed floor)⟩ := by
      simp [grantOne, mapped, Request.observed, Slots.ofTerminal, terminalOf,
        Gate.passes, Gate.ceiling, observedAt]
    rw [List.replicate_succ, grantLoop, single]
    have more : (List.replicate (n + 1) (Request.observed floor false)).isEmpty = false := by
      rw [List.replicate_succ]
      rfl
    by_cases room : v + 1 < wordLimit
    · have step := checkedAdd_some room
      have move : checkedAdd p 1 = some (p + 1) := checkedAdd_some (by omega)
      have next : b.version (p+1) = some (v+1) := StreamBasis.version_iff.mpr ⟨by omega, room⟩
      simp only [more, Bool.false_eq_true, ite_false, Grant.last, Option.getD_none, step,
        Nat.add_sub_cancel_left, move, ih next]
      rw [show v + 1 + n = v + (n + 1) by omega]
      by_cases fits : v + (n + 1) < wordLimit <;> simp only [fits, ite_true, ite_false] <;> rfl
    · have exhausted : checkedAdd v 1 = none := by simp [checkedAdd, room]
      simp [more, Grant.last, exhausted, show ¬v + (n + 1) < wordLimit by omega]

/-- The production specialization of the general aligned grant for one sampled
    floor. The interval ends at the *last* record. No extra slot is required. -/
theorem witnessed_batch {b : StreamBasis} {after : Predecessor} {last first : Nat}
    (mapped : b.version after.nextLsn = some first) (ahead : last < first)
    (floor : Int) (count : Nat) :
    grant last b after .owner (List.replicate count (.observed floor false)) =
      if first + count ≤ wordLimit then .ok (witnessed floor first after.time count)
      else .error .exhausted := by
  have fits : first < wordLimit := (StreamBasis.version_iff.mp mapped).2
  cases count with
  | zero =>
    rw [ite_eq_left (by omega)]
    rfl
  | succ n =>
    have above : checkedAdd last 1 = some (last + 1) := checkedAdd_some (by omega)
    simp only [grant, grantOn, floor_replicate, above, mapped, Nat.max_eq_right ahead,
      loop_replicate mapped, show first + (n+1) ≤ wordLimit ↔ first + n < wordLimit by omega]

/-- Admission at the Home writer includes the caller's check against earlier
    reservations. An empty batch answers without observing the frontier. -/
theorem witnessed_iff {b : StreamBasis} {after : Predecessor} {last count : Nat}
    {floor : Int} {grants : List Grant} :
    grant last b after .owner (List.replicate count (.observed floor false)) = .ok grants ↔
    (count = 0 ∨ (last < after.nextLsn + b.offset ∧
      after.nextLsn + b.offset + count ≤ wordLimit)) ∧
      grants = witnessed floor (after.nextLsn + b.offset) after.time count := by
  cases count with
  | zero => simp [grant, grantOn, maxFloor, witnessed, eq_comm]
  | succ n =>
    by_cases ahead : last < after.nextLsn + b.offset
    · by_cases fits : after.nextLsn + b.offset < wordLimit
      · rw [witnessed_batch (StreamBasis.version_some fits) ahead]
        split <;> simp_all [eq_comm] <;> omega
      · have tooMany : ¬after.nextLsn + b.offset + (n+1) ≤ wordLimit := by omega
        have missing : b.version after.nextLsn = none := by
          unfold StreamBasis.version
          unfold wordLimit at fits
          rw [ite_eq_right (by omega)]
        simp only [grant, grantOn, floor_replicate, missing]
        cases checkedAdd last 1 <;> simp [tooMany]
    · by_cases room : last + 1 < wordLimit
      · rw [List.replicate_succ, a_grant_above_the_next_log_position_is_refused (by omega) room]
        simp [ahead]
      · have exhausted : checkedAdd last 1 = none := by simp [checkedAdd, room]
        simp [grant, grantOn, floor_replicate, exhausted, ahead]

theorem witnessed_versions (floor : Int) (first : Nat) (previous : Option Int) (count : Nat) :
    (witnessed floor first previous count).map Grant.version = List.range' first count := by
  induction count generalizing first previous with
  | zero => rfl
  | succ n ih => simp [witnessed, ih, List.range']

section
open RTDB.Core

/-- The extra work required before launching a parallel wave. The grant
    must have an assignment and its version must fit the signed id. -/
def Grant.transactionKey (g : Grant) : Option (Nat × Int) :=
  if g.version < 2 ^ 63 then g.time.toOption.map (g.version, ·) else none

/-- The two passes over the native batch observe these same keys. -/
def parallelKeys (first : Nat) (atTime : Int) (count : Nat) : List (Nat × Int) :=
  (List.range count).map fun i => (first + i, atTime + i)

private theorem parallelKeys_succ (first n : Nat) (t : Int) :
    parallelKeys first t (n + 1) = (first, t) :: parallelKeys (first + 1) (t + 1) n := by
  simp only [parallelKeys, List.range_succ_eq_map, List.map_cons, List.map_map,
    Function.comp_def, Nat.add_zero, Int.natCast_zero, Int.add_zero]
  congr 1
  apply List.map_congr_left
  intro i _
  exact Prod.ext (by dsimp; omega) (by dsimp; omega)

/-- Check each key of an arbitrary batch, including the first failed
    assignment and the first out-of-range version. Both endpoints suffice. -/
theorem witnessed_keys (first : Nat) (previous : Option Int) (floor : Int) (count : Nat) :
    (witnessed floor first previous count).mapM Grant.transactionKey =
    let t := stepPast previous floor
    if count = 0 ∨ (first + count ≤ 2 ^ 63 ∧ tMin ≤ t ∧ t + count ≤ tMax)
    then some (parallelKeys first t count) else none := by
  induction count generalizing first previous with
  | zero => rfl
  | succ n ih =>
    let t := stepPast previous floor
    have low : floor ≤ t := by
      cases previous with
      | none => exact Int.le_refl _
      | some p => exact Int.le_max_left _ _
    have after : stepPast (some t) floor = t + 1 := Int.max_eq_right (by omega)
    dsimp only
    rw [witnessed, List.mapM_cons, parallelKeys_succ]
    by_cases good : tMin ≤ t ∧ t < tMax
    · have granted : assign none previous (.observed floor) = .ok t := finish_ok.mpr ⟨good, rfl⟩
      simp only [granted, advance, ih, after, Grant.transactionKey, Except.toOption, Option.map_some,
        Option.bind_eq_bind, Nat.succ_ne_zero, false_or]
      grind
    · have refused : assign none previous (.observed floor) = .error .exhausted := by
        simp [assign, finish, show ¬ (tMin ≤ stepPast previous floor ∧ stepPast previous floor < tMax) from good]
      simp only [refused, Grant.transactionKey, Except.toOption, Option.map_none, ite_self]
      grind

theorem witnessed_keys_iff {first count : Nat} {previous : Option Int} {floor : Int}
    {out : List (Nat × Int)} :
    (witnessed floor first previous count).mapM Grant.transactionKey = some out ↔
    let t := stepPast previous floor
    (count = 0 ∨ (first + count ≤ 2 ^ 63 ∧ tMin ≤ t ∧ t + count ≤ tMax)) ∧
    out = parallelKeys first t count := by
  rw [witnessed_keys]
  dsimp only
  split <;> grind

/-- Exactly when all scalar grants can be used as parallel transaction keys.
    At a nonnegative offset the signed version bound already gives room for
    the physical successor, even for the last usable transaction id. -/
theorem parallel_iff {b : StreamBasis} {after : Predecessor} {last count : Nat}
    {floor : Int} {grants : List Grant} {out : List (Nat × Int)} :
    (grant last b after .owner (List.replicate count (.observed floor false)) = .ok grants ∧
      grants.mapM Grant.transactionKey = some out) ↔
    let first := after.nextLsn + b.offset
    let t := stepPast after.time floor
    (count = 0 ∨ (last < first ∧ first + count ≤ 2 ^ 63 ∧ tMin ≤ t ∧ t + count ≤ tMax)) ∧
    grants = witnessed floor first after.time count ∧ out = parallelKeys first t count := by
  dsimp only
  rw [witnessed_iff]
  constructor
  · rintro ⟨⟨ordered, rfl⟩, converted⟩
    rw [witnessed_keys_iff] at converted
    exact ⟨by grind, rfl, converted.2⟩
  · rintro ⟨valid, rfl, rfl⟩
    refine ⟨⟨?_, rfl⟩, witnessed_keys_iff.mpr ⟨?_, rfl⟩⟩
    · unfold wordLimit
      omega
    · grind

/-- The test `Sequencer::batch` makes of a parallel batch before it consumes an input. Its Verus contract states it in these
terms (link area `sequencer`), beside the physical limit, which a nonnegative offset implies. -/
def launches (last first : Nat) (previous : Option Int) (floor : Int) (count : Nat) : Prop :=
  count = 0 ∨ (last < first ∧ first + count ≤ 2 ^ 63 ∧ stepPast previous floor + count ≤ tMax)

/-- On a floor of the signed clock, `launches` is the condition of `parallel_iff`. -/
theorem launches_iff {last first count : Nat} {previous : Option Int} {floor : Int} (clock : tMin ≤ floor) :
    launches last first previous floor count ↔
      (count = 0 ∨ (last < first ∧ first + count ≤ 2 ^ 63 ∧ tMin ≤ stepPast previous floor ∧
        stepPast previous floor + count ≤ tMax)) := by
  have low : floor ≤ stepPast previous floor := by
    cases previous with
    | none => exact Int.le_refl _
    | some p => exact Int.le_max_left _ _
  have start : tMin ≤ stepPast previous floor := Int.le_trans clock low
  unfold launches
  constructor
  · rintro (empty | ⟨above, small, time⟩)
    · exact .inl empty
    · exact .inr ⟨above, small, start, time⟩
  · rintro (empty | ⟨above, small, _, time⟩)
    · exact .inl empty
    · exact .inr ⟨above, small, time⟩

end

/-- One request's grant on the aligned line checks its version against its log position and names its terminal and
its time. -/
theorem grantOne_ok {coordinates : StreamBasis} {gate : Gate} {floor : Int} {version lsn : Nat}
    {previous : Option Int} {request : Request} {granted : Grant}
    (one : grantOne .aligned coordinates gate floor version lsn previous request = .ok granted) :
    coordinates.version lsn = some version ∧ granted.version = version ∧
      granted.terminal = request.slots.terminalAt version ∧
      granted.time = assign none previous (observedAt request.time floor) := by
  unfold grantOne at one
  by_cases atLsn : coordinates.version lsn = some version
  · cases found : terminalOf request.slots version with
    | none => simp [atLsn, found] at one
    | some terminal =>
      cases gated : gate.passes (terminal.getD version) with
      | true => simp [atLsn, found, gated] at one
      | false =>
        simp [atLsn, found, gated] at one
        subst one
        exact ⟨atLsn, rfl, terminalOf_some found, rfl⟩
  · simp [atLsn] at one

/-- A loop that grants a nonempty batch granted its first request, and either stopped there or granted the rest from
the advanced version and log position. -/
theorem grantLoop_cons_ok {line : Line} {coordinates : StreamBasis} {gate : Gate} {floor : Int}
    {version lsn : Nat} {previous : Option Int} {request : Request} {rest : List Request} {grants : List Grant}
    (granted : grantLoop line coordinates gate floor version lsn previous (request :: rest) = .ok grants) :
    ∃ head tail, grantOne line coordinates gate floor version lsn previous request = .ok head ∧
      grants = head :: tail ∧
      ((rest = [] ∧ tail = []) ∨
        ∃ version' lsn', checkedAdd head.last 1 = some version' ∧
          checkedAdd lsn (version' - head.version) = some lsn' ∧
          grantLoop line coordinates gate floor version' lsn' (advance previous head.time) rest = .ok tail) := by
  simp only [grantLoop] at granted
  cases one : grantOne line coordinates gate floor version lsn previous request with
  | error _ => simp [one] at granted
  | ok head =>
    simp only [one] at granted
    cases rest with
    | nil =>
      simp at granted
      subst granted
      exact ⟨head, [], by simp, rfl, Or.inl ⟨rfl, rfl⟩⟩
    | cons following more =>
      cases versionStep : checkedAdd head.last 1 with
      | none => simp [versionStep] at granted
      | some version' =>
        cases lsnStep : checkedAdd lsn (version' - head.version) with
        | none => simp [versionStep, lsnStep] at granted
        | some lsn' =>
          cases inner : grantLoop line coordinates gate floor version' lsn' (advance previous head.time)
              (following :: more) with
          | error _ => simp [versionStep, lsnStep, inner] at granted
          | ok tail =>
            simp [versionStep, lsnStep, inner] at granted
            subst granted
            exact ⟨head, tail, by simp, rfl,
              Or.inr ⟨version', lsn', versionStep, lsnStep, inner⟩⟩

/-- The issued endpoint gives exactly the required successor, including exhaustion.
This uses only the grant shape and does not depend on the stream offset. -/
theorem checked_grant_successor {head : Grant} {slots : Slots}
    (terminal : head.terminal = slots.terminalAt head.version) :
    checkedAdd head.last 1 = checkedAdd head.version slots.count := by
  unfold Grant.last
  rw [terminal]
  cases slots <;> rfl

/-- After the successor check the Rust subtraction is safe and gives the required log distance. -/
theorem grant_successor {coordinates : StreamBasis} {gate : Gate} {floor : Int} {version lsn successor : Nat}
    {previous : Option Int} {request : Request} {head : Grant}
    (one : grantOne .aligned coordinates gate floor version lsn previous request = .ok head)
    (step : checkedAdd head.last 1 = some successor) :
    version + request.slots.count = successor ∧ head.version < successor ∧
      successor - head.version = request.slots.count := by
  obtain ⟨_, first, terminal, _⟩ := grantOne_ok one
  rw [← first] at terminal
  rw [checked_grant_successor terminal] at step
  have endpoint := checkedAdd_eq step
  have positive : 0 < request.slots.count := by cases request.slots <;> decide
  omega

/-- The grants of a batch from `version` at `lsn` on: each at its own version, that version its log position plus
the offset (`check_aligned`), its terminal exactly when it is framed, and the next request's version and log position
advanced by the required slot count. -/
def Laid (coordinates : StreamBasis) : Nat → Nat → List Request → List Grant → Prop
  | _, _, [], grants => grants = []
  | version, lsn, request :: rest, grants =>
    ∃ head tail, grants = head :: tail ∧ head.version = version ∧ version = lsn + coordinates.offset ∧
      head.terminal = request.slots.terminalAt version ∧
      Laid coordinates (version + request.slots.count) (lsn + request.slots.count) rest tail

theorem loop_laid {coordinates : StreamBasis} {gate : Gate} {floor : Int} (batch : List Request) :
    ∀ (version lsn : Nat) (previous : Option Int) (grants : List Grant),
      grantLoop .aligned coordinates gate floor version lsn previous batch = .ok grants →
      Laid coordinates version lsn batch grants := by
  induction batch with
  | nil =>
    intro version lsn previous grants granted
    simp only [grantLoop] at granted
    cases granted
    simp [Laid]
  | cons request rest ih =>
    intro version lsn previous grants granted
    obtain ⟨head, tail, one, rfl, more⟩ := grantLoop_cons_ok granted
    obtain ⟨atLsn, sameVersion, sameTerminal, _⟩ := grantOne_ok one
    simp only [Laid]
    refine ⟨head, tail, rfl, sameVersion, (StreamBasis.version_eq atLsn).symm, sameTerminal, ?_⟩
    rcases more with ⟨rfl, rfl⟩ | ⟨version', lsn', versionStep, lsnStep, inner⟩
    · simp [Laid]
    · obtain ⟨nextVersion, _, width⟩ := grant_successor one versionStep
      rw [width] at lsnStep
      rw [nextVersion, checkedAdd_eq lsnStep]
      exact ih _ _ _ _ inner

/-- `t` lies above the time a grant follows. -/
def Above (previous : Option Int) (t : Int) : Prop :=
  ∀ p, previous = some p → p < t

/-- Two grants' assigned times in their order. -/
def Increasing (earlier later : Grant) : Prop :=
  ∀ te tl, earlier.time = .ok te → later.time = .ok tl → te < tl

theorem loop_times {coordinates : StreamBasis} {gate : Gate} {floor : Int} (batch : List Request) :
    ∀ (version lsn : Nat) (previous : Option Int) (grants : List Grant),
      grantLoop .aligned coordinates gate floor version lsn previous batch = .ok grants →
      (∀ granted ∈ grants, ∀ t, granted.time = .ok t → Above previous t) ∧ grants.Pairwise Increasing := by
  induction batch with
  | nil =>
    intro version lsn previous grants granted
    simp only [grantLoop] at granted
    cases granted
    exact ⟨fun _ member => (by cases member), List.Pairwise.nil⟩
  | cons request rest ih =>
    intro version lsn previous grants granted
    obtain ⟨head, tail, one, rfl, more⟩ := grantLoop_cons_ok granted
    obtain ⟨_, _, _, timeIs⟩ := grantOne_ok one
    have headAbove : ∀ t, head.time = .ok t → Above previous t := by
      intro t assigned p isPrevious
      subst isPrevious
      rw [timeIs] at assigned
      exact assign_strict assigned
    have tailFacts : (∀ granted ∈ tail, ∀ t, granted.time = .ok t → Above (advance previous head.time) t) ∧
        tail.Pairwise Increasing := by
      rcases more with ⟨_, rfl⟩ | ⟨version', lsn', _, _, inner⟩
      · exact ⟨fun _ member => (by cases member), List.Pairwise.nil⟩
      · exact ih _ _ _ _ inner
    refine ⟨?_, List.pairwise_cons.mpr ⟨?_, tailFacts.2⟩⟩
    · intro member memberIn t assigned
      rcases List.mem_cons.mp memberIn with rfl | inTail
      · exact headAbove t assigned
      · intro p isPrevious
        have tailAbove := tailFacts.1 member inTail t assigned
        cases headTime : head.time with
        | ok th =>
          have below := headAbove th headTime p isPrevious
          have beyond := tailAbove th (by simp [advance, headTime])
          exact Int.lt_trans below beyond
        | error _ =>
          exact tailAbove p (by simp [advance, headTime, isPrevious])
    · intro member memberIn te tl earlierTime laterTime
      exact tailFacts.1 member memberIn tl laterTime te (by simp [advance, earlierTime])

theorem observed_time_reaches_floor {lead : Option Nat} {previous : Option Int} {floor t observation : Int}
    (assigned : assign lead previous (observedAt (.observed observation) floor) = .ok t) : floor ≤ t := by
  simp only [observedAt, assign] at assigned
  obtain ⟨_, rfl⟩ := finish_ok.mp assigned
  cases previous with
  | none => exact Int.le_refl floor
  | some p => exact Int.le_max_left floor (p + 1)

theorem loop_floor {coordinates : StreamBasis} {gate : Gate} {floor : Int} (batch : List Request) :
    ∀ (version lsn : Nat) (previous : Option Int) (grants : List Grant),
      (∀ request ∈ batch, Observed request) →
      grantLoop .aligned coordinates gate floor version lsn previous batch = .ok grants →
      ∀ granted ∈ grants, ∀ t, granted.time = .ok t → floor ≤ t := by
  induction batch with
  | nil =>
    intro version lsn previous grants _ granted
    simp only [grantLoop] at granted
    cases granted
    intro _ member
    cases member
  | cons request rest ih =>
    intro version lsn previous grants observed granted
    obtain ⟨head, tail, one, rfl, more⟩ := grantLoop_cons_ok granted
    obtain ⟨_, _, _, timeIs⟩ := grantOne_ok one
    obtain ⟨observation, isObserved⟩ := observed request (List.mem_cons.mpr (Or.inl rfl))
    intro member memberIn t assigned
    rcases List.mem_cons.mp memberIn with rfl | inTail
    · rw [timeIs, isObserved] at assigned
      exact observed_time_reaches_floor assigned
    · rcases more with ⟨_, rfl⟩ | ⟨version', lsn', _, _, inner⟩
      · cases inTail
      · exact ih _ _ _ _ (fun later inRest => observed later (List.mem_cons.mpr (Or.inr inRest))) inner
          member inTail t assigned

theorem maxFloor_none {batch : List Request} (found : maxFloor batch = none) : batch = [] := by
  cases batch with
  | nil => rfl
  | cons request rest =>
    cases restFloor : maxFloor rest with
    | none => simp [maxFloor, restFloor] at found
    | some _ => simp [maxFloor, restFloor] at found

theorem maxFloor_bounds (batch : List Request) :
    ∀ floor, maxFloor batch = some floor → ∀ request ∈ batch, request.floor ≤ floor := by
  induction batch with
  | nil =>
    intro floor _ request member
    cases member
  | cons top rest ih =>
    intro floor found request member
    cases restFloor : maxFloor rest with
    | none =>
      have key : top.floor = floor := by simpa [maxFloor, restFloor] using found
      have empty := maxFloor_none restFloor
      subst empty
      rcases List.mem_cons.mp member with rfl | inRest
      · omega
      · cases inRest
    | some restMax =>
      have key : max top.floor restMax = floor := by simpa [maxFloor, restFloor] using found
      rcases List.mem_cons.mp member with rfl | inRest
      · rw [← key]
        exact Int.le_max_left _ _
      · rw [← key]
        exact Int.le_trans (ih restMax restFloor request inRest) (Int.le_max_right _ _)

/-- A batch's aligned grant under `last + 1 ≤ next_lsn + d`: its versions start at `stream.version(next_lsn)`, are
contiguous by the required slot count and each is its log position plus `d`; its assigned times strictly increase; and every
assigned time of an observed batch is at least the batch's maximum floor. -/
theorem a_batch_takes_contiguous_versions_and_increasing_times_from_its_maximum_floor {last : Nat}
    {coordinates : StreamBasis} {after : Predecessor} {gate : Gate} {batch : List Request} {grants : List Grant}
    (behind : last + 1 ≤ after.nextLsn + coordinates.offset)
    (granted : grant last coordinates after gate batch = .ok grants) :
    Laid coordinates (after.nextLsn + coordinates.offset) after.nextLsn batch grants ∧
      grants.Pairwise Increasing ∧
      ((∀ request ∈ batch, Observed request) →
        ∀ head ∈ grants, ∀ t, head.time = .ok t → ∀ request ∈ batch, request.floor ≤ t) := by
  unfold grant grantOn at granted
  cases found : maxFloor batch with
  | none =>
    simp only [found] at granted
    cases granted
    have empty := maxFloor_none found
    subst empty
    exact ⟨by simp [Laid], List.Pairwise.nil, fun _ _ member => by cases member⟩
  | some floor =>
    simp only [found] at granted
    cases above : checkedAdd last 1 with
    | none => simp [above] at granted
    | some aboveLast =>
      cases atNext : coordinates.version after.nextLsn with
      | none => simp [above, atNext] at granted
      | some atNextVersion =>
        simp only [above, atNext] at granted
        have aboveIs := checkedAdd_eq above
        have atNextIs := StreamBasis.version_eq atNext
        rw [← aboveIs, ← atNextIs, Nat.max_eq_right behind] at granted
        refine ⟨loop_laid batch _ _ _ _ granted, (loop_times batch _ _ _ _ granted).2, ?_⟩
        intro observed head member t assigned request inBatch
        exact Int.le_trans (maxFloor_bounds batch floor found request inBatch)
          (loop_floor batch _ _ _ _ observed granted head member t assigned)

/-- The home writer's counters: the sequencer's `last` and `Speculation::next`. -/
structure Home where
  last : Nat
  nextLsn : Nat

/-- The grant precondition, `last + 1 ≤ next_lsn + d`. -/
def Aligned (coordinates : StreamBasis) (home : Home) : Prop :=
  home.last + 1 ≤ home.nextLsn + coordinates.offset

/-- The reference advance for a decision that appends. It computes the
successor of the last slot of a general grant. -/
def took (coordinates : StreamBasis) (home : Home) (granted : Grant) : Option Home :=
  if coordinates.version home.nextLsn = some granted.version then
    match coordinates.position granted.last with
    | some lsn =>
      (match checkedAdd lsn 1 with
      | some nextLsn => some ⟨max home.last granted.last, nextLsn⟩
      | none => none)
    | none => none
  else none

/-- A one-slot grant needs no inverse conversion after checking its
    position. An exhausted physical successor still prevents staging. -/
theorem took_witnessed {b : StreamBasis} {home : Home} {granted : Grant}
    (one : granted.terminal = none) :
    took b home granted =
      if b.version home.nextLsn = some granted.version then
        (checkedAdd home.nextLsn 1).map (fun next => ⟨max home.last granted.version, next⟩)
      else none := by
  unfold took
  split
  · rename_i mapped
    have old := (b.position_iff home.nextLsn granted.version).mpr mapped
    have same : granted.last = granted.version := by simp [Grant.last, one]
    simp only [same, old]
    cases checkedAdd home.nextLsn 1 <;> rfl
  · rfl

/-- Folding all one-slot takes needs a *physical* successor, even
    though granting the batch only needs its inclusive endpoints.
    This is the cursor transition when each decision stages an append. -/
theorem witnessed_stage {b : StreamBasis} {next last n : Nat} {floor : Int} {previous : Option Int}
    (ordered : last < next + b.offset) (space : next + b.offset + (n + 1) ≤ wordLimit) :
    (witnessed floor (next + b.offset) previous (n + 1)).foldlM (took b) ⟨last, next⟩ =
      if next + (n + 1) < wordLimit then
        some ⟨next + b.offset + n, next + (n + 1)⟩
      else none := by
  induction n generalizing next last previous with
  | zero =>
    have mapped : b.version next = some (next + b.offset) := StreamBasis.version_some
      (by unfold wordLimit at space; omega)
    rw [witnessed, List.foldlM_cons, took_witnessed rfl]
    simp [mapped, checkedAdd, Nat.max_eq_right (Nat.le_of_lt ordered), witnessed]
  | succ n ih =>
    have mapped : b.version next = some (next + b.offset) := StreamBasis.version_some
      (by unfold wordLimit at space; omega)
    have step := checkedAdd_some (a := next) (b := 1) (by omega)
    rw [witnessed, List.foldlM_cons, took_witnessed rfl]
    simp only [mapped, ite_true, step, Option.map_some, Nat.max_eq_right (Nat.le_of_lt ordered),
      Option.bind_some, Option.bind_eq_bind]
    rw [show next + b.offset + 1 = next + 1 + b.offset by omega]
    rw [ih (last := next + b.offset) (next := next + 1) (by omega) (by omega)]
    rw [show next + 1 + b.offset + n = next + b.offset + (n + 1) by omega,
      show next + 1 + (n + 1) = next + (n + 1 + 1) by omega]

theorem grant_and_take_iff {b : StreamBasis} {after : Predecessor} {last n : Nat}
    {floor : Int} {grants : List Grant} {taken : Home} :
    (grant last b after .owner (List.replicate (n + 1) (.observed floor false)) = .ok grants ∧
      grants.foldlM (took b) ⟨last, after.nextLsn⟩ = some taken) ↔
    last < after.nextLsn + b.offset ∧
    after.nextLsn + b.offset + (n + 1) ≤ wordLimit ∧
    after.nextLsn + (n + 1) < wordLimit ∧
    grants = witnessed floor (after.nextLsn + b.offset) after.time (n + 1) ∧
    taken = ⟨after.nextLsn + b.offset + n, after.nextLsn + (n + 1)⟩ := by
  rw [witnessed_iff]
  simp only [Nat.succ_ne_zero, false_or]
  constructor
  · rintro ⟨⟨⟨ordered, bound⟩, rfl⟩, stages⟩
    rw [witnessed_stage ordered bound] at stages
    split at stages
    · exact ⟨ordered, bound, by assumption, rfl, (Option.some.inj stages).symm⟩
    · cases stages
  · rintro ⟨ordered, bound, room, rfl, rfl⟩
    exact ⟨⟨⟨ordered, bound⟩, rfl⟩, by rw [witnessed_stage ordered bound, ite_eq_left room]⟩

/-- Taking the grant restores alignment with equality. -/
theorem took_realigns {coordinates : StreamBasis} {home taken : Home} {granted : Grant}
    (behind : Aligned coordinates home) (grows : granted.version ≤ granted.last)
    (taking : took coordinates home granted = some taken) :
    taken.last = granted.last ∧ taken.last + 1 = taken.nextLsn + coordinates.offset := by
  unfold took at taking
  by_cases atNext : coordinates.version home.nextLsn = some granted.version
  · rw [ite_eq_left atNext] at taking
    have sameVersion := StreamBasis.version_eq atNext
    cases lsnIs : coordinates.position granted.last with
    | none => simp [lsnIs] at taking
    | some lsn =>
      cases bump : checkedAdd lsn 1 with
      | none => simp [lsnIs, bump] at taking
      | some nextLsn =>
        simp only [lsnIs, bump] at taking
        cases taking
        have lsnOf := StreamBasis.position_eq lsnIs
        have bumped := checkedAdd_eq bump
        unfold Aligned at behind
        have keep : max home.last granted.last = granted.last := Nat.max_eq_right (by omega)
        show max home.last granted.last = granted.last ∧
          max home.last granted.last + 1 = nextLsn + coordinates.offset
        rw [keep]
        exact ⟨rfl, by omega⟩
  · rw [ite_eq_right atNext] at taking
    cases taking

theorem a_reservation_takes_its_own_version_first {coordinates : StreamBasis} {after : Predecessor} {floor : Int}
    {terminal : Bool} :
    (reservation coordinates after floor terminal).version ≤ (reservation coordinates after floor terminal).last := by
  cases terminal <;> simp [reservation, Grant.last] <;> omega

/-- `Speculation::reserve` for a record that is not a decision (`Pin`, `Beacon`, …): it takes the next log position
and keeps the precondition. -/
def reserve (home : Home) : Option Home :=
  match checkedAdd home.nextLsn 1 with
  | some nextLsn => some ⟨home.last, nextLsn⟩
  | none => none

theorem a_control_record_keeps_the_precondition {coordinates : StreamBasis} {home reserved : Home}
    (behind : Aligned coordinates home) (reserving : reserve home = some reserved) :
    Aligned coordinates reserved := by
  unfold reserve at reserving
  cases bump : checkedAdd home.nextLsn 1 with
  | none => simp [bump] at reserving
  | some nextLsn =>
    simp only [bump] at reserving
    cases reserving
    have bumped := checkedAdd_eq bump
    unfold Aligned at behind
    show home.last + 1 ≤ nextLsn + coordinates.offset
    omega

/-- A resumed writer can use the final representable version for an ordinary
    grant. Only a framed grant needs a second version. -/
theorem resumed_reservation {coordinates : StreamBasis} {head through last next : Nat}
    (resumed : coordinates.resume head through = some (last, next))
    {previous : Option Int} {floor : Int} {terminal : Bool} :
    grant last coordinates ⟨next, previous⟩ .owner [.observed floor terminal] =
      if terminal = true ∧ wordLimit ≤ last + 2 then .error .exhausted
      else .ok [reservation coordinates ⟨next, previous⟩ floor terminal] := by
  obtain ⟨_, room, aligned⟩ := coordinates.resume_iff.mp resumed
  have above : checkedAdd last 1 = some (last + 1) :=
    checkedAdd_some (by unfold wordLimit; omega)
  have atNext := (coordinates.resume_exact resumed).2.2
  unfold grant grantOn
  cases terminal
  · simp [maxFloor, above, atNext, aligned, grantLoop, grantOne, terminalOf, Gate.passes, Gate.ceiling,
      Request.observed, Slots.ofTerminal, observedAt, reservation]
  · by_cases exhausted : wordLimit ≤ last + 2
    · have failed : checkedAdd (last + 1) 1 = none := by
        unfold checkedAdd
        rw [ite_eq_right (by omega)]
      simp [maxFloor, above, atNext, failed, exhausted, grantLoop, grantOne, terminalOf,
        Request.observed, Slots.ofTerminal]
    · have final := checkedAdd_some (a := last + 1) (b := 1) (by omega)
      simp [maxFloor, above, atNext, aligned, final, exhausted, grantLoop, grantOne, terminalOf,
        Gate.passes, Gate.ceiling, Request.observed, Slots.ofTerminal, observedAt, reservation]

/-- Skipping `Sequencer::resume` when `next` returns to `own_lsn(position) + 1` below a version the writer took (as
`begin_write_recovery` does after withdrawing staged decisions it had taken; formerly also a `Refuse` that freed the
versions after `position`) leaves `last` past it: the next grant is refused as misaligned. -/
theorem a_refuse_without_resume_is_misaligned {coordinates : StreamBasis} {taken position lsn : Nat}
    {time : Option Int} {gate : Gate} {request : Request} {rest : List Request}
    (refused : coordinates.position position = some lsn) (freed : position < taken) (room : taken + 1 < wordLimit) :
    grant taken coordinates ⟨lsn + 1, time⟩ gate (request :: rest) = .error .misaligned := by
  have lsnOf := StreamBasis.position_eq refused
  exact a_grant_above_the_next_log_position_is_refused
    (show lsn + 1 + coordinates.offset < taken + 1 by omega) room

/-- A cut: its basis position and its system time. -/
structure Cut where
  position : Nat
  time : Int

/-- `(cut.basis.position() > 0).then_some(cut.system_time)`. -/
def previousOf (cut : Cut) : Option Int :=
  if 0 < cut.position then some cut.time else none

/-- `decide_request`'s cut for an appending decision at `receipt_position`, over `Input::time`. -/
def decidedCut (head : Cut) (receiptPosition : Nat) (time : Option (Except TimeRefusal Int)) (now : Int) :
    Except TimeRefusal Cut :=
  match time with
  | some granted => granted.map fun t => ⟨receiptPosition, t⟩
  | none => (assign none (previousOf head) (.observed now)).map fun t => ⟨receiptPosition, t⟩

open RTDB.Core

/-- Durable evidence survives both staging and a loss of speculative work.
    A genesis cut has no assigned predecessor. Its witness and restore
    marker still contribute independently. -/
def grantPredecessor (head : Cut) (witnessedLo lastRestore : Option Int) : Option Int :=
  max (max (previousOf head) witnessedLo) lastRestore

private theorem finish_cut_iff {x y : Int} (position : Nat)
    (hx : tMin ≤ x ∧ x ≤ tMax) (hy : tMin ≤ y ∧ y ≤ tMax) :
    (finish x).map (fun t => Cut.mk position t) = (finish y).map (fun t => Cut.mk position t) ↔ x = y := by
  unfold finish
  simp only [Except.map]
  grind

/-- Compare the actual grant with the ungranted decision at the same
    observation. The two coincide exactly when neither durable bound
    forces a later tick or changes a successful assignment to exhaustion. -/
theorem granted_cut_iff (head : Cut) (witnessedLo lastRestore : Option Int)
    (coordinates : StreamBasis) (nextLsn receiptPosition : Nat) (now : Int)
    (signed : tMin ≤ now ∧ now ≤ tMax) :
    decidedCut head receiptPosition
        (some (reservation coordinates ⟨nextLsn, grantPredecessor head witnessedLo lastRestore⟩ now false).time) now =
      decidedCut head receiptPosition none now ↔
    max (earliest witnessedLo) (earliest lastRestore) ≤ max now (earliest (previousOf head)) := by
  have room (p : Option Int) : tMin ≤ max now (earliest p) ∧ max now (earliest p) ≤ tMax := by
    have := earliest_range p
    grind
  simp only [decidedCut, reservation, assign, finish_step signed.1]
  rw [finish_cut_iff _ (room _) (room _), grantPredecessor, earliest_max, earliest_max]
  grind

/-- A grant can differ even when the ordinary time has room. Either
    durable bound advances it, and a final marker exhausts the clock. -/
theorem durable_clocks_matter :
    let basis : StreamBasis := ⟨0, by decide⟩
    let head : Cut := ⟨7, 10⟩
    let granted := fun lo marker =>
      decidedCut head 8
        (some (reservation basis ⟨8, grantPredecessor head lo marker⟩ 25 false).time) 25
    decidedCut head 8 none 25 = .ok ⟨8, 25⟩ ∧
    granted (some 30) none = .ok ⟨8, 31⟩ ∧
    granted none (some 30) = .ok ⟨8, 31⟩ ∧
    granted none (some (tMax - 1)) = .error .exhausted := by
  exact ⟨rfl, rfl, rfl, rfl⟩

end RTDB.Writer.Sequencer
