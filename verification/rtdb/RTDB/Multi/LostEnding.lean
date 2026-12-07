import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 §6 (§6.3 step 6, §6.6, V1, V5, V9): a lost or refused cross-shard ending.

One participant's ending of one slot, as home's `SlotLedger` keeps it:
(a) The participant gets exactly one ending, whether home loses an ending's append answer or not: every run of the
ledger keeps the count of landed endings at one once it has ended, or while a lost append it does not know landed did
land, and at zero otherwise (`the_landings_follow_the_ledger`), so never two (`a_participant_never_gets_two_endings`).
(b) A lost ending is owed again only after home's marker `Beacon` committed (a later append of home's, so the log's
end is final) and the participant's stream, read back above its head before the lost group, holds no ending of the
slot: every frame of the lost group lies above that head, so a landed ending is found (`a_landed_ending_is_found`).
(c) The participant takes no version while its ending is lost: only a landed ending ends the slot on it (`holds`).
(d) A refused ending is owed again (at a fresh version under the participant's epoch then, bound in the shell) and
retried at once at most `IMMEDIATE_RETRIES` times in a row.

Production correspondence (`shells/lost-ending.json`):
- `writer/src/multi/shard/slots.rs`: `SlotLedger::{refused, not_landed, holds, landed}`, `IMMEDIATE_RETRIES`.
- `writer/src/multi/shard/home.rs`: `Home::{append_group, recover_lost, behalf_batch}`.
-/

namespace RTDB.Multi.LostEnding

/-! ## (a), (c) Exactly one ending -/

/-- One participant's ending of one slot. A lost append carries whether it in fact landed, which home does not know. -/
inductive Ending where
  | owed
  | inFlight
  | lost (landed : Bool)
  | ended
  deriving DecidableEq

structure State where
  ending : Ending
  /-- The endings of the slot the participant's stream holds. -/
  landings : Nat
  deriving DecidableEq

inductive Event where
  /-- Home appends the owed ending (`behalf_batch`). -/
  | append
  /-- The append landed (`landed`). -/
  | lands
  /-- The append was refused: nothing of it landed (`refused(.., None)`). -/
  | refused
  /-- The append's outcome was lost (`refused(.., Some(after))`); it landed or not. -/
  | unknown (landed : Bool)
  /-- After the marker committed, the stream read back above the head before the lost group (`recover_lost`):
  `landed` for an ending found, `not_landed` otherwise. The read back finds exactly what landed (`a_landed_ending_is_found`). -/
  | readBack

def step : State → Event → State
  | ⟨.owed, n⟩, .append => ⟨.inFlight, n⟩
  | ⟨.inFlight, n⟩, .lands => ⟨.ended, n + 1⟩
  | ⟨.inFlight, n⟩, .refused => ⟨.owed, n⟩
  | ⟨.inFlight, n⟩, .unknown true => ⟨.lost true, n + 1⟩
  | ⟨.inFlight, n⟩, .unknown false => ⟨.lost false, n⟩
  | ⟨.lost true, n⟩, .readBack => ⟨.ended, n⟩
  | ⟨.lost false, n⟩, .readBack => ⟨.owed, n⟩
  | s, _ => s

/-- The landings the ledger's state accounts for. -/
def accounted : Ending → Nat
  | .ended => 1
  | .lost true => 1
  | _ => 0

def Accounts (s : State) : Prop := s.landings = accounted s.ending

theorem a_step_keeps_the_account (s : State) (e : Event) (h : Accounts s) : Accounts (step s e) := by
  rcases s with ⟨ending, n⟩
  unfold Accounts at h ⊢
  dsimp only at h
  subst h
  rcases ending with _ | _ | (_ | _) | _ <;> rcases e with _ | _ | _ | (_ | _) | _ <;> decide

def run (s : State) (events : List Event) : State := events.foldl step s

/-- (a) In every run from an owed ending, the stream holds one ending once it ended or while a landed append is lost,
and none otherwise. -/
theorem the_landings_follow_the_ledger : ∀ (events : List Event) (s : State), Accounts s → Accounts (run s events)
  | [], s, h => h
  | e :: rest, s, h => the_landings_follow_the_ledger rest (step s e) (a_step_keeps_the_account s e h)

theorem a_participant_never_gets_two_endings (events : List Event) :
    (run ⟨.owed, 0⟩ events).landings ≤ 1 ∧
      ((run ⟨.owed, 0⟩ events).ending = .ended → (run ⟨.owed, 0⟩ events).landings = 1) := by
  have h := the_landings_follow_the_ledger events ⟨.owed, 0⟩ rfl
  unfold Accounts at h
  rw [h]
  constructor
  · cases (run ⟨.owed, 0⟩ events).ending with
    | lost landed => cases landed <;> decide
    | _ => decide
  · intro ended
    simp [ended, accounted]

/-- `holds`: the participant takes no version until its ending ended the slot on it. -/
def holds (e : Ending) : Bool := e != .ended

/-- (c) A lost ending holds its participant, whether or not it landed. -/
theorem a_lost_ending_holds_its_participant (landed : Bool) : holds (.lost landed) = true := by
  cases landed <;> decide

/-! ## (b) The read back -/

/-- A frame of the participant's stream: its version and whether it is an ending of the slot. -/
structure Frame where
  version : Nat
  endsSlot : Bool
  deriving DecidableEq

/-- `stream_end(shard, after)` then the search for the slot's ending. -/
def foundAbove (stream : List Frame) (after : Nat) : Bool :=
  stream.any fun f => decide (after < f.version) && f.endsSlot

/-- (b) The lost group's frames lie above the stream's head before it, so an ending that landed in it is found by the
read back from that head, and one that did not land is not (the log's end is final once the marker committed, so
nothing lands later). -/
theorem a_landed_ending_is_found (stream : List Frame) (after : Nat) (ending : Frame) (landed : ending ∈ stream)
    (isEnding : ending.endsSlot = true) (aboveHead : after < ending.version) : foundAbove stream after = true := by
  unfold foundAbove
  rw [List.any_eq_true]
  exact ⟨ending, landed, by simp [aboveHead, isEnding]⟩

theorem no_ending_is_found_where_nothingEndslanded (stream : List Frame) (after : Nat)
    (nothingEnds : ∀ f ∈ stream, f.endsSlot = false) : foundAbove stream after = false := by
  unfold foundAbove
  rw [List.any_eq_false]
  intro f member
  simp [nothingEnds f member]

/-! ## (d) Refused endings -/

def immediateRetries : Nat := 4

/-- `refused(.., None)`: the count of refusals in a row grows, and the ending is retried at once while it is within
`IMMEDIATE_RETRIES`. -/
def refusedAgain (count : Nat) : Nat × Bool := (count + 1, decide (count + 1 ≤ immediateRetries))

/-- (d) A refusal retried at once is at most the `IMMEDIATE_RETRIES`-th in a row. -/
theorem an_immediate_retry_is_bounded (count : Nat) (atOnce : (refusedAgain count).2 = true) :
    count < immediateRetries := by
  simp only [refusedAgain, decide_eq_true_eq] at atOnce
  omega

/-- The immediate retries of `k` refusals in a row from none. -/
def atOnce : Nat → Nat → Nat
  | _, 0 => 0
  | count, k + 1 => (if (refusedAgain count).2 then 1 else 0) + atOnce (count + 1) k

theorem at_most_immediate_retries_in_a_row : ∀ (k count : Nat), atOnce count k ≤ immediateRetries - count
  | 0, _ => Nat.zero_le _
  | k + 1, count => by
    have rest := at_most_immediate_retries_in_a_row k (count + 1)
    simp only [atOnce]
    by_cases within : count + 1 ≤ immediateRetries
    · have flag : (refusedAgain count).2 = true := by simp [refusedAgain, within]
      rw [if_pos flag]
      omega
    · have flag : ¬ (refusedAgain count).2 = true := by simp [refusedAgain, within]
      rw [if_neg flag]
      have : immediateRetries - (count + 1) = 0 := by omega
      omega

/-! ## Controls -/

namespace Controls

/-- Mutation: a lost ending owed again before the marker committed and the read back ran (it had landed): the stream
then holds two endings of the slot. -/
def stepEagerly : State → Event → State
  | ⟨.lost _, n⟩, .append => ⟨.inFlight, n⟩
  | s, e => step s e

theorem owing_a_lost_ending_again_at_once_folds_the_share_twice :
    ([Event.append, .unknown true, .append, .lands].foldl stepEagerly ⟨.owed, 0⟩).landings = 2 := by
  decide

/-- Mutation: the read back from the stream's head after the lost group, which the group raised past its own
versions: the ending at 7 is missed and owed again. -/
theorem reading_back_from_the_head_after_the_group_misses_the_ending :
    foundAbove [⟨7, true⟩] 7 = false ∧ foundAbove [⟨7, true⟩] 5 = true := by
  decide

/-- Mutation: a lost ending releases its participant's hold. -/
def holdsUnlessLost : Ending → Bool
  | .lost _ => false
  | e => holds e

theorem releasing_a_lost_ending_s_hold_lets_the_participant_take_a_version :
    holdsUnlessLost (.lost true) = false ∧ holds (.lost true) = true := by
  decide

/-- Mutation: a refused ending retried at once without bound. -/
theorem retrying_without_bound_passes_the_budget :
    (refusedAgain 4).2 = false ∧ atOnce 0 10 = 4 := by
  decide

end Controls

end RTDB.Multi.LostEnding
