import RTDB.Reclaim.Kernel

set_option autoImplicit false

/-!
When a dropped database may be destroyed although nothing certifies part of its log.

`Kernel.unreadStep` is `kernel_step::unread_step`, and `Kernel.verdict` is the one decision that destroys anything.
This file proves what an exemption needs, and gives a history for each condition in which leaving it out loses data.
The storage reads that supply the observations are premises. `ClosedMark` covers `MaskingMarkRegisters::close`,
`Keepers` covers the `StoredNowhere` answer of `DatabaseLog::account_uncovered`, `Orders` covers the hold decision an
order carries, and `Records` covers `DisposedUnread::record`.
-/

namespace RTDB.Reclaim.UnreadDisposal

open Kernel (Evidence FamilyReaders Unread UnreadStep unreadStep unreadOf verdict Db)

/-- An exemption is a drop's only, and needs every condition. -/
theorem excused_needs {dropped staging : Bool} {u : Unread} (h : unreadStep dropped staging u = .excused) :
    dropped = true ∧ staging = false ∧ u.noHold = true ∧ u.recorded = true ∧ u.readers ≠ .unknown ∧
      (u.readers = .living → u.accounted = true) := by
  obtain ⟨recorded, noHold, readers, accounted⟩ := u
  cases dropped <;> cases staging <;> cases recorded <;> cases noHold <;> cases readers <;> cases accounted <;>
    first
      | exact absurd h (by decide)
      | decide

/-- The keys of a database with an uncertified range are destroyed only under every condition of its exemption. -/
theorem an_uncovered_range_is_destroyed_only_when_excused {e : Evidence} {d : Db} (gone : verdict e = .gone d)
    (uncovered : Kernel.coverageKnown e.coverage = false) (owes : Kernel.endingSkipsCoverage e.ending = false) :
    Kernel.isDropped e.ending.kind = true ∧ e.hasForkStagingWriters = false ∧ e.unread.noHold = true ∧
      e.unread.recorded = true ∧ e.unread.readers ≠ .unknown ∧
      (e.unread.readers = .living → e.unread.accounted = true) := by
  rcases (Kernel.gone_only_with_complete_evidence gone).2.2.2.1 with known | skips | excused
  · rw [uncovered] at known
    cases known
  · rw [owes] at skips
    cases skips
  · exact excused_needs excused

/-- The first destructive step, the retirement, needs the same. -/
theorem an_uncovered_range_is_retired_only_when_excused {e : Evidence} {p : Kernel.Plan} (retire : verdict e = .retire p)
    (uncovered : Kernel.coverageKnown e.coverage = false) (owes : Kernel.endingSkipsCoverage e.ending = false) :
    Kernel.isDropped e.ending.kind = true ∧ e.hasForkStagingWriters = false ∧ e.unread.noHold = true ∧
      e.unread.recorded = true ∧ e.unread.readers ≠ .unknown ∧
      (e.unread.readers = .living → e.unread.accounted = true) := by
  rcases (Kernel.retireStep_retire (Kernel.retire_cases retire).2.2.2).1 with known | skips | excused
  · rw [uncovered] at known
    cases known
  · rw [owes] at skips
    cases skips
  · exact excused_needs excused

/-! ## One missing condition at a time -/

/-- A drop with an uncertified range, a living relative and every condition met. -/
def excusedDrop : Evidence :=
  { Kernel.Controls.uncertifiedDrop with unread := ⟨true, true, .living, true⟩ }

theorem every_condition_is_needed :
    verdict excusedDrop = .retire ⟨1, false, some none⟩ ∧
      verdict { excusedDrop with unread := ⟨true, false, .living, true⟩ } = .await .uncertifiedCoverage ∧
      verdict { excusedDrop with unread := ⟨false, true, .living, true⟩ } = .recordUnread 1 ∧
      verdict { excusedDrop with unread := ⟨true, true, .unknown, true⟩ } = .await .uncertifiedCoverage ∧
      verdict { excusedDrop with unread := ⟨true, true, .living, false⟩ } = .await .uncertifiedCoverage ∧
      verdict { excusedDrop with unread := ⟨true, true, .nobody, false⟩ } = .retire ⟨1, false, some none⟩ ∧
      verdict { excusedDrop with hasForkStagingWriters := true } = .await .uncertifiedCoverage ∧
      verdict { excusedDrop with ending := ⟨1, 5, .lost 2⟩ } = .await .uncertifiedCoverage ∧
      verdict { excusedDrop with issuedInstance := true } = .await .holdInstanceStands := by
  decide

/-! ## An empty list of holds is an answer only when it is complete -/

namespace Orders

/-- What the owner of the holds read: the holds it saw, and whether it knows that it saw them all. -/
structure Listing where
  seen : List Nat
  complete : Bool

/-- The owner's rule for `HoldDecision::NoneStands`. RTDB receives only the answer, so `complete` is the owner's duty. -/
def noneStands (l : Listing) : Bool := l.complete && l.seen.isEmpty

/-- `complete` means that every standing hold was seen. Then the answer is true. -/
theorem no_hold_stands {l : Listing} {standing : List Nat} (answer : noneStands l = true)
    (sound : l.complete = true → ∀ hold, hold ∈ standing → hold ∈ l.seen) : ∀ hold, hold ∉ standing := by
  intro hold stands
  obtain ⟨seen, complete⟩ := l
  cases complete with
  | false => cases answer
  | true =>
    have found := sound rfl hold stands
    cases seen with
    | nil => cases found
    | cons => cases answer

/-- An archive that lacks its last entry lists nothing while a hold stands. Read as an answer, it destroys held data. -/
theorem a_partial_empty_list_hides_a_hold :
    let archive : Listing := ⟨[], false⟩
    let standing := [7]
    archive.seen.isEmpty = true ∧ 7 ∈ standing ∧ noneStands archive = false := by
  decide

end Orders

/-! ## The masking mark closes before the instances are judged -/

namespace ClosedMark

/-- The register of one database: the last published erase, 0 for none. -/
structure Mark where
  erase : Nat
  closed : Bool

/-- `advance_masking_mark`; a refused raise leaves the register. -/
def raise (m : Mark) (to : Nat) : Mark :=
  if to ≤ m.erase then m else if m.closed then m else { m with erase := to }

/-- `MaskingMarkRegisters::close`. -/
def close (m : Mark) : Mark := { m with closed := true }

theorem raise_closed {m : Mark} (h : m.closed = true) (to : Nat) : raise m to = m := by
  unfold raise
  split
  · rfl
  · rw [if_pos h]

theorem closed_is_final {m : Mark} (h : m.closed = true) (later : List Nat) : later.foldl raise m = m := by
  induction later with
  | nil => rfl
  | cons to rest ih =>
    rw [List.foldl_cons, raise_closed h to]
    exact ih

/-- An erase judged after the close has landed, or no delayed publisher can ever land it. Either way its fence instance
protects nothing any more. -/
theorem an_instance_judged_after_the_close_is_settled (m : Mark) (position : Nat) :
    position ≤ (close m).erase ∨ ∀ later : List Nat, ¬ position ≤ (later.foldl raise (close m)).erase := by
  by_cases landed : position ≤ (close m).erase
  · exact .inl landed
  · refine .inr fun later => ?_
    rw [closed_is_final (m := close m) rfl later]
    exact landed

/-- Judged on the open mark, the erase at 8 looks dead, its instance is removed, a relative writes the held unit, and the
delayed raise then hides that write. -/
theorem an_open_mark_can_still_rise :
    let m : Mark := ⟨7, false⟩
    ¬ 8 ≤ m.erase ∧ 8 ≤ ([8].foldl raise m).erase := by
  decide

end ClosedMark

/-! ## Every keeper answers for itself -/

namespace Keepers

inductive Reply where
  | empty
  | holds
  | silent
  deriving DecidableEq

/-- One member of a segment's genesis: whether its store has the segment, and whether it answers now. -/
structure Member where
  stored : Bool
  answers : Bool
  deriving DecidableEq

def Member.reply (m : Member) : Reply :=
  if m.answers then (if m.stored then .holds else .empty) else .silent

/-- `stored_nowhere`. A silent member whose exact store an operator recorded as destroyed enters as one that holds
nothing, on the operator's word. A member that answers is judged by its answer alone (`settled_members`). -/
def StoredNowhere (members : List Member) : Prop := ∀ m, m ∈ members → m.reply = .empty

/-- After every member answered, no return of any of them can serve the segment. `kept` is the premise on Logkeeper: a
member without the segment does not get it back after the log ended. -/
theorem nobody_serves_again {members later : List Member} (nowhere : StoredNowhere members)
    (kept : later.map Member.stored = members.map Member.stored) :
    ∀ m, m ∈ later → m.stored = false := by
  intro m mem
  have named : m.stored ∈ later.map Member.stored := List.mem_map.mpr ⟨m, mem, rfl⟩
  rw [kept] at named
  obtain ⟨before, there, same⟩ := List.mem_map.mp named
  have empty := nowhere before there
  rw [← same]
  obtain ⟨stored, answers⟩ := before
  cases stored
  · rfl
  · cases answers <;> exact absurd empty (by decide)

/-- Two of three members hold nothing, which is all that a `QuorumMissing` answer says. The silent third returns and
serves the segment, so a quorum never proves that a range is lost. -/
theorem a_silent_member_can_return :
    let members : List Member := [⟨false, true⟩, ⟨false, true⟩, ⟨true, false⟩]
    let returned : List Member := [⟨false, true⟩, ⟨false, true⟩, ⟨true, true⟩]
    (members.filter (fun m => decide (m.reply = .empty))).length = 2 ∧
      returned.map Member.stored = members.map Member.stored ∧
      returned.any (fun m => decide (m.reply = .holds)) = true := by
  decide

end Keepers

/-! ## The incident is stored last -/

namespace Records

inductive Write where
  | flag (relative : Db)
  | incident
  deriving DecidableEq

/-- `DisposedUnread::record`. -/
def writes (relatives : List Db) : List Write := relatives.map Write.flag ++ [.incident]

/-- Wherever the process stops, a stored incident means that every living relative is flagged. -/
theorem an_incident_proves_the_flags (relatives : List Db) (n : Nat) (seen : Write.incident ∈ (writes relatives).take n) :
    ∀ r, r ∈ relatives → Write.flag r ∈ (writes relatives).take n := by
  intro r mem
  unfold writes at seen ⊢
  by_cases short : n ≤ (relatives.map Write.flag).length
  · rw [List.take_append_of_le_length short] at seen
    obtain ⟨_, _, same⟩ := List.mem_map.mp (List.mem_of_mem_take seen)
    cases same
  · have whole : (relatives.map Write.flag ++ [Write.incident]).length ≤ n := by
      rw [List.length_append, List.length_singleton]
      omega
    rw [List.take_of_length_le whole]
    exact List.mem_append.mpr (.inl (List.mem_map.mpr ⟨r, mem, rfl⟩))

/-- The other order can stop after the incident, and the destruction goes on with a relative nobody flagged. -/
theorem an_incident_stored_first_proves_no_flag :
    Write.incident ∈ ([Write.incident, .flag 2] : List Write).take 1 ∧
      Write.flag 2 ∉ ([Write.incident, .flag 2] : List Write).take 1 := by
  decide

end Records

end RTDB.Reclaim.UnreadDisposal
