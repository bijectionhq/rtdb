import Std

/-!
# A moved head fences the superseded deadline index

An erased row's key stays in the pages of the deadline index that the head no longer names. Deleting such a page is safe
only if no publication can name it afterwards. `clear_ended_copies` lists the stored objects, reads the head, and moves it
by one compare and swap. It then deletes what it listed and the moved head does not reach.
`PageSweep` does the same in rounds: it remembers the version of the head after its listing, and deletes only below a head
of a later version, whoever moved it.

Three facts of the code are premises here, and each has a control below that loses a live page without it.
1. No page name is used twice. `RowDeadlineIndex` takes a random allocation for each handle and counts from there, and a
   root names its page. A name taken from the bytes would be reused.
2. The listing comes before the head is read, so a listed page was staged over that head or an older one.
3. The version of the one head is the only condition of a publication, in every pool. A pool move raises it. A trim of the
   checkpoints that a flush prepared (`DeadlineTrim::over`) carries it too.

An ended database has no later review. So its last listing waits until no request of its last writer can still land.
-/

namespace RTDB.Erase.DeadlineSweep

structure Head where
  version : Nat
  reaches : Nat → Prop

/-- A staged transition: the version it was staged over, and the objects it wrote. -/
structure Publication where
  base : Nat
  adds : Nat → Prop

/-- One compare and swap: only a publication of the current version lands, and it reaches nothing the head it replaces
did not reach except what it wrote. -/
structure Lands (before after : Head) (p : Publication) : Prop where
  current : p.base = before.version
  advances : after.version = before.version + 1
  sources : ∀ object, after.reaches object → before.reaches object ∨ p.adds object

/-- The heads after a fence, where every publication that wrote a listed object was staged below the fence. -/
inductive Run (listed : Nat → Prop) (fence : Nat) (first : Head) : Head → Prop where
  | here : Run listed fence first first
  | next {before after : Head} {p : Publication} (rest : Run listed fence first before)
      (lands : Lands before after p) (staged : ∀ object, listed object → p.adds object → p.base < fence) :
      Run listed fence first after

theorem a_listed_unreached_object_is_never_reached {listed : Nat → Prop} {moved later : Head} {object : Nat}
    (run : Run listed moved.version moved later) (known : listed object) (unreached : ¬ moved.reaches object) :
    moved.version ≤ later.version ∧ ¬ later.reaches object := by
  induction run with
  | here => exact ⟨Nat.le_refl _, unreached⟩
  | next _ lands staged ih =>
      obtain ⟨ordered, absent⟩ := ih
      refine ⟨by rw [lands.advances]; omega, fun reached => ?_⟩
      rcases lands.sources object reached with held | added
      · exact absent held
      · have below := staged object known added
        have equal := lands.current
        omega

/-- `fences_publication`: without the move, a transition staged over the head that was read still lands, and reaches an
object the sweep would have deleted. -/
theorem an_unmoved_head_fences_nothing :
    ∃ (head after : Head) (p : Publication), p.base ≤ head.version ∧ ¬ head.reaches 7 ∧ Lands head after p ∧ after.reaches 7 := by
  refine ⟨⟨4, fun _ => False⟩, ⟨5, fun object => object = 7⟩, ⟨4, fun object => object = 7⟩, Nat.le_refl _, id, ⟨rfl, rfl, ?_⟩, rfl⟩
  intro object reached
  exact Or.inr reached

/-- What gives `Run` its premise: a stager reads the head and then creates the page, once, and the listing that finds the
page comes before the head is read and moved. -/
theorem a_listed_page_was_staged_below (version : Nat → Nat) (rises : ∀ a b, a ≤ b → version a ≤ version b)
    {read create list judged moved : Nat} (reads : read ≤ create) (once : create ≤ list) (first : list ≤ judged)
    (moves : version judged < moved) : version read < moved := by
  have below := rises read judged (by omega)
  omega

/-- Control 1. A name that is created again after the listing can be staged over the moved head. -/
theorem content_names_lose_a_live_page :
    ∃ (version : Nat → Nat) (create list judged again : Nat), (∀ a b, a ≤ b → version a ≤ version b) ∧
      create ≤ list ∧ list ≤ judged ∧ judged < again ∧ version judged < version again ∧ ¬ version again < version (judged + 1) :=
  ⟨id, 0, 1, 2, 3, fun _ _ h => h, by decide, by decide, by decide, by decide, by decide⟩

/-- Control 2. A listing after the move finds a page that was staged over the moved head. -/
theorem a_listing_after_the_move_loses_a_live_page :
    ∃ (version : Nat → Nat) (read create list judged moved : Nat), (∀ a b, a ≤ b → version a ≤ version b) ∧
      read ≤ create ∧ create ≤ list ∧ judged < list ∧ version judged < moved ∧ ¬ version read < moved :=
  ⟨id, 2, 3, 4, 1, 2, fun _ _ h => h, by decide, by decide, by decide, by decide, by decide⟩

/-- Control 3. Without the version as its condition, a publication from below the fence reaches a listed page. -/
theorem a_publication_without_the_version_loses_a_live_page :
    ∃ (moved after : Head) (p : Publication), p.base < moved.version ∧ after.version = moved.version + 1 ∧
      (∀ object, after.reaches object → moved.reaches object ∨ p.adds object) ∧ ¬ moved.reaches 7 ∧ after.reaches 7 :=
  ⟨⟨5, fun _ => False⟩, ⟨6, fun object => object = 7⟩, ⟨4, fun object => object = 7⟩, by decide, rfl,
    fun _ reached => Or.inr reached, id, rfl⟩

/-- The last listing of an ended database finds every page, when it comes after the time at which the last writer loses its
keys and after the longest flight of a request (`WitnessedDeadline::after_late_writes`). -/
theorem the_last_listing_finds_every_page {stops flight create list : Nat} (sent : create ≤ stops + flight)
    (waits : stops + flight < list) : create < list := by omega

theorem a_listing_at_the_end_misses_a_late_page : ∃ stops flight create list : Nat,
    create ≤ stops + flight ∧ stops < list ∧ ¬ create < list := ⟨0, 2, 2, 1, by decide, by decide, by decide⟩

/-- No wait covers a process that was suspended before it sent its request. -/
theorem a_suspended_writer_has_no_bound (list : Nat) : ∃ create, list < create := ⟨list + 1, by omega⟩

end RTDB.Erase.DeadlineSweep
