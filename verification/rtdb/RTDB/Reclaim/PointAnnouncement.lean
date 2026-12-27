import RTDB.Reclaim.ProbedReading

set_option autoImplicit false

/-!
# A deletion and the shipment of a recovery point

A recovery point says that the recovery region holds every object that its root names. The root object is sent last, and
the send can stop for any time and arrive after the root was replaced. A pass that deletes must not take an object of such
a point.

The sender announces the root object, reads that its root is still the newest, and only then sends. The pass reads the
register, then the announcements. It keeps that answer for the later decisions of the pass while `answerCovers` holds.
Every read and write here is one step of a register that orders all of them, or a listing that names each entry present
throughout it.

`answerCovers` and `claimsBeside` are the contracts of `erasure/src/passes/collection/announcement.rs`, by the link area
`point_announcement`. The order of the steps is `shells/shared-reach.json`.
-/

namespace RTDB.Reclaim.PointAnnouncement

open RTDB.Reclaim.ProbedReading

def superseded (reached root : Bool) : Prop := reached = false ∧ root = false

inductive Withdrawal where
  | hold
  | withdraw
  | collect

def withdrawal (late waits released claimed : Bool) : Withdrawal :=
  if late && waits && released then
    if claimed then .withdraw else .collect
  else .hold

theorem a_late_erase_collects_only_after_release (late waits released claimed : Bool) :
    withdrawal late waits released claimed = .collect ↔
      late = true ∧ waits = true ∧ released = true ∧ claimed = false := by
  cases late <;> cases waits <;> cases released <;> cases claimed <;> simp [withdrawal]

theorem a_live_or_root_object_never_authorizes_withdrawal
    {reached root : Bool} (protectedObject : reached = true ∨ root = true)
    {waits : Bool} (required : waits = true → superseded reached root)
    (late released claimed : Bool) : withdrawal late waits released claimed = .hold := by
  cases waits with
  | false => simp [withdrawal]
  | true =>
    obtain ⟨dead, ordinary⟩ := required rfl
    simp [dead, ordinary] at protectedObject

/-- An answer that was read for the newest root at `read_for` counts for a decision that found it at `newest`. -/
def answerCovers (read_for : Int) (same : Bool) (newest : Int) : Prop :=
  newest < read_for ∨ (newest = read_for ∧ same = true)

/-- A point claims something only if no complete point is newer. -/
def claimsBeside (point : Int) (complete : Option Int) : Prop :=
  match complete with
  | some whole => whole ≤ point
  | none => True

/-- Unread catalogs keep every object. -/
def pointHolds (named : Option Bool) : Prop := named ≠ some false

/-- An empty search discharges the unclaimed premise of a deletion, provided each negative reading is sound. -/
theorem unclaimed_of_misses {Root : Type} (found names : Root → Prop) (position : Root → Int)
    (complete : Option Int) (read : Root → Option Bool)
    (sound : ∀ root, read root = some false → ¬ names root)
    (free : ∀ root, found root → claimsBeside (position root) complete → ¬ pointHolds (read root)) :
    ∀ root, found root → claimsBeside (position root) complete → ¬ names root := by
  intro root seen eligible
  exact sound root (by simpa [pointHolds] using free root seen eligible)

/-- The newest root of one database over time. -/
structure Register (Root : Type) where
  newest : Nat → Root
  position : Root → Int
  grows : ∀ a b, a ≤ b → position (newest a) ≤ position (newest b)
  /-- A root that was replaced is never the newest again. -/
  stays : ∀ a b c, a ≤ b → b ≤ c → newest a = newest c → newest b = newest a

/-- Where a sender stopped. -/
inductive Reached
  | nothing
  | announced
  | read
  | sent

structure Sender {Root : Type} (register : Register Root) where
  root : Root
  announce : Nat
  reread : Nat
  reached : Reached
  order : announce < reread
  still : reached = .sent → register.newest reread = root

/-- A pass that closed the name of an object. What it does afterwards, or whether it stops there, changes nothing: a closed
name takes no protection again. -/
structure Deletion {Root : Type} (register : Register Root) (names : Root → Prop) (name : Name) where
  (asked listed probe since judged close : Nat)
  /-- The announced roots whose copies are not withdrawn. -/
  found : Root → Prop
  complete : Option Int
  same : Bool
  order : asked < listed
  same_root : same = true → register.newest asked = register.newest judged
  covers : answerCovers (register.position (register.newest asked)) same (register.position (register.newest judged))
  unclaimed : ∀ root, found root → claimsBeside (register.position root) complete → ¬ names root
  unread : ¬ names (register.newest judged)
  follows : probe < since
  free : Unnamed name since judged
  unmoved : name.revision close = name.revision probe
  closed : ∀ t, close ≤ t → ¬ name.held t

variable {Root : Type} {register : Register Root} {names : Root → Prop} {name : Name}

/-- A root that was the newest after the register was asked, and that was published before the decision, is the root that
the decision read. -/
theorem read_by_the_decision (deletion : Deletion register names name) {root : Root} {published reread : Nat}
    (starts : register.newest published = root) (still : register.newest reread = root)
    (later : deletion.asked ≤ reread) (known : published ≤ deletion.judged) :
    register.newest deletion.judged = root := by
  rcases deletion.covers with less | ⟨_, same⟩
  · have first := register.grows _ _ known
    have last := register.grows _ _ later
    rw [starts] at first
    rw [still] at last
    omega
  · have equal := deletion.same_root same
    by_cases before : published ≤ deletion.asked
    · rw [← equal, register.stays _ _ _ before later (starts.trans still.symm), starts]
    · rw [← equal, ← register.stays _ _ _ (by omega) known equal, starts]

/-- **No deletion takes an object of a point that arrives**, unless a newer point is complete. `published` is when the root
entered the register, and from then on it protects what it names. -/
theorem a_sent_point_keeps_its_objects (writers : Guarded name) (deletion : Deletion register names name)
    (sender : Sender register) (sent : sender.reached = .sent)
    (seen : sender.announce ≤ deletion.listed → deletion.found sender.root)
    (newest : claimsBeside (register.position sender.root) deletion.complete)
    {published : Nat} (starts : register.newest published = sender.root)
    (protects : names sender.root → name.held published) : ¬ names sender.root := by
  intro named
  by_cases early : sender.announce ≤ deletion.listed
  · exact deletion.unclaimed _ (seen early) newest named
  have asked := deletion.order
  have reread := sender.order
  by_cases known : published ≤ deletion.judged
  · have root := read_by_the_decision deletion starts (sender.still sent) (by omega) known
    exact deletion.unread (root ▸ named)
  by_cases open_then : published ≤ deletion.close
  · have reading := deletion.free
    have moved := writers.moved _ _ (by have := reading.before; omega) reading.free (protects named)
    have base := writers.grows deletion.probe reading.time (by have := deletion.follows; have := reading.after; omega)
    have grew := writers.grows _ _ open_then
    have unmoved := deletion.unmoved
    omega
  · exact deletion.closed published (by omega) (protects named)

/-! ### Controls -/

/-- Root 0 is replaced at time 3. -/
def newestAt (t : Nat) : Int := if t < 3 then 0 else 1

def replaced : Register Int where
  newest := newestAt
  position := fun root => root
  grows := by
    intro a b ordered
    show newestAt a ≤ newestAt b
    unfold newestAt
    split <;> split <;> omega
  stays := by
    intro a b c first second equal
    by_cases x : a < 3 <;> by_cases y : b < 3 <;> by_cases z : c < 3 <;>
      simp [newestAt, x, y, z] at equal ⊢ <;> omega

/-- A sender that reads before it announces can send a replaced root that no pass finds, as a build without announcements
does. -/
theorem reading_before_announcing_hides_the_point :
    ∃ reread asked listed announce : Nat, reread < asked ∧ asked < listed ∧ listed < announce ∧
      replaced.newest reread = 0 ∧ replaced.newest asked = 1 :=
  ⟨2, 3, 4, 5, by decide, by decide, by decide, by decide, by decide⟩

/-- A pass that lists the announcements before it asks the register misses the sender too. -/
theorem listing_before_asking_hides_the_point :
    ∃ listed announce reread asked : Nat, listed < announce ∧ announce < reread ∧ reread < asked ∧
      replaced.newest reread = 0 ∧ replaced.newest asked = 1 :=
  ⟨0, 1, 2, 3, by decide, by decide, by decide, by decide, by decide⟩

def NeedsPoints (history exclusive : Bool) : Prop :=
  history = true ∧ exclusive = false

end RTDB.Reclaim.PointAnnouncement
