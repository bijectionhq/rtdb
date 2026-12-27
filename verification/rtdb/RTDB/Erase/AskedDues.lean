import Std

/-!
# What a request for dues can do in the pool that it is sent to

A node may write only its own pool's queue, so it asks the pool that holds a database to arm a due of it
(`rtdb_cell::maintenance::asked_dues`, `Seats::arm_asked_dues`). The request names the database, the database it is made for and
the work. It names no time and no payload, so `serve` has no such argument.

* A request never removes, delays or replaces an item of the queue (`a_request_only_adds`), and what it adds is what the
  records of the asked pool owe, at their time (`what_a_request_adds_is_owed`). So wrong or stolen credentials can at
  worst cause runs that find nothing to do, and `one_window_is_bounded` says how many one node accepts. A window opens
  with its first request, so a node can accept twice the share within one window's length across the edge of two.
* Four may ask: the pool that a database left, and the holder of a relative as the writer of a fork, as the birth of a
  fork and as the issuer of a hold. Each has its control.
* `Ok` means that the due is armed, or that a record says that none is owed (`done_means_armed_or_not_owed`).
* A request that a move overtook is judged where it arrives. It is refused where the database is not. Its old answer
  takes nothing that the asker armed since, because the asker removes by the generation that it read before it asked
  (`an_old_answer_takes_no_later_due`). Each request has a channel of its own, so an answer cannot be taken for another's.

Trust that remains: a wrong node of the pool that HOLDS the database can answer that all is armed. It could as well drop
the due from its own queue. A pool that does not hold the database is never asked.
-/

namespace RTDB.Erase.AskedDues

/-- What the records of the asked pool say about one work. -/
inductive Owed where
  | due (time : Nat)
  | nothing
  | unknown

structure Item where
  time : Nat
  generation : Nat

abbrev Queue := Nat → Option Item

/-- The pool's own arm (`arm_database_due`): an item that stands keeps its generation and is never put off. -/
def arm (q : Queue) (work time fresh : Nat) : Queue := fun w =>
  if w = work then
    match q work with
    | some i => some ⟨min i.time time, i.generation⟩
    | none => some ⟨time, fresh⟩
  else q w

structure Answer where
  queue : Queue
  done : Bool

/-- `entitled`: the records give the asker the right. `here`: the pool holds the database, before and after the write. -/
def serve (entitled here : Bool) (owed : Nat → Owed) (q : Queue) (work fresh : Nat) : Answer :=
  if (entitled && here) = true then
    match owed work with
    | .due time => ⟨arm q work time fresh, true⟩
    | .nothing => ⟨q, true⟩
    | .unknown => ⟨q, false⟩
  else ⟨q, false⟩

theorem arm_keeps (q : Queue) (work time fresh w : Nat) (i : Item) (held : q w = some i) :
    ∃ j, arm q work time fresh w = some j ∧ j.time ≤ i.time ∧ j.generation = i.generation := by
  by_cases same : w = work
  · subst same
    refine ⟨⟨min i.time time, i.generation⟩, ?_, Nat.min_le_left _ _, rfl⟩
    simp [arm, held]
  · exact ⟨i, by simp [arm, same, held], Nat.le_refl _, rfl⟩

/-- Whoever asks, whatever for: every item that stood still stands, under its generation, and no later. -/
theorem a_request_only_adds (entitled here : Bool) (owed : Nat → Owed) (q : Queue) (work fresh w : Nat) (i : Item)
    (held : q w = some i) :
    ∃ j, (serve entitled here owed q work fresh).queue w = some j ∧ j.time ≤ i.time ∧ j.generation = i.generation := by
  have same : ∃ j, q w = some j ∧ j.time ≤ i.time ∧ j.generation = i.generation := ⟨i, held, Nat.le_refl _, rfl⟩
  unfold serve
  split
  · split
    · exact arm_keeps q work _ fresh w i held
    · exact same
    · exact same
  · exact same

/-- A new item is one that the records owe, at their time, for an asker with the right, where the database is. -/
theorem what_a_request_adds_is_owed (entitled here : Bool) (owed : Nat → Owed) (q : Queue) (work fresh w : Nat) (j : Item)
    (absent : q w = none) (added : (serve entitled here owed q work fresh).queue w = some j) :
    entitled = true ∧ here = true ∧ owed w = .due j.time := by
  unfold serve at added
  split at added
  · rename_i right
    have both : entitled = true ∧ here = true := by simpa using right
    split at added
    · rename_i time isDue
      by_cases same : w = work
      · subst same
        simp [arm, absent] at added
        refine ⟨both.1, both.2, ?_⟩
        rw [← added]
        exact isDue
      · simp [arm, same, absent] at added
    · simp [absent] at added
    · simp [absent] at added
  · simp [absent] at added

/-- What the asker relies on when it removes its own copy. -/
theorem done_means_armed_or_not_owed (entitled here : Bool) (owed : Nat → Owed) (q : Queue) (work fresh : Nat)
    (done : (serve entitled here owed q work fresh).done = true) :
    here = true ∧ (owed work = .nothing ∨ ∃ j, (serve entitled here owed q work fresh).queue work = some j) := by
  by_cases right : (entitled && here) = true
  · have both : entitled = true ∧ here = true := by simpa using right
    refine ⟨both.2, ?_⟩
    cases state : owed work with
    | due time => exact Or.inr (by cases held : q work <;> simp [serve, both.1, both.2, state, arm, held])
    | nothing => exact Or.inl rfl
    | unknown => simp [serve, both.1, both.2, state] at done
  · rw [serve, ite_eq_right right] at done
    exact absurd done (by simp)

/-- A request that arrives where the database is not changes nothing and is refused. -/
theorem a_request_elsewhere_is_refused (entitled : Bool) (owed : Nat → Owed) (q : Queue) (work fresh : Nat) :
    serve entitled false owed q work fresh = ⟨q, false⟩ := by simp [serve]

/-- Control 1. A request whose time is taken puts off work that stands. -/
def armTold (q : Queue) (work told fresh : Nat) : Queue := fun w => if w = work then some ⟨told, fresh⟩ else q w

theorem a_time_in_the_request_can_put_off_the_work :
    ∃ (q : Queue) (told : Nat) (i : Item), q 0 = some i ∧ ∀ j, armTold q 0 told 1 0 = some j → i.time < j.time := by
  refine ⟨fun _ => some ⟨0, 0⟩, 5, ⟨0, 0⟩, rfl, ?_⟩
  intro j told
  simp [armTold] at told
  rw [← told]
  decide

/-- Control 2. A record that could not be read, taken for one that owes nothing, ends the asker's due with none armed. -/
def lenient : Owed → Owed
  | .unknown => .nothing
  | known => known

theorem an_unread_record_taken_for_nothing_drops_the_due :
    ∃ owed : Nat → Owed, owed 0 = .unknown ∧
      (serve true true (fun w => lenient (owed w)) (fun _ => none) 0 0).done = true ∧
      (serve true true (fun w => lenient (owed w)) (fun _ => none) 0 0).queue 0 = none :=
  ⟨fun _ => .unknown, rfl, rfl, rfl⟩

/-! ## Who may ask -/

def remoteRequest (ownPool : Bool) (works limit : Nat) : Bool :=
  !ownPool && decide (0 < works) && decide (works ≤ limit)

theorem completed_remote_work_is_bounded (ownPool entitled here : Bool) (works limit : Nat)
    (owed : Nat → Owed) (q : Queue) (work fresh : Nat)
    (done : (serve (remoteRequest ownPool works limit && entitled) here owed q work fresh).done = true) :
    ownPool = false ∧ 0 < works ∧ works ≤ limit := by
  cases request : remoteRequest ownPool works limit with
  | false => simp [serve, request] at done
  | true => simpa [remoteRequest, and_assoc] using request

def localEnd (own terminal : Bool) : Bool := own && terminal

def disposed (birthAfterLocalEnd : Option Bool) : Bool := birthAfterLocalEnd == some false

theorem disposal_needs_a_local_end_and_a_missing_birth (own terminal birth : Bool) :
    disposed (if localEnd own terminal then some birth else none) = true ↔
      own = true ∧ terminal = true ∧ birth = false := by
  cases own <;> cases terminal <;> cases birth <;> decide

/-- The record used to judge another member's frame review after a written erase. -/
inductive Review where
  | covered
  | family (same : Bool)
  | withoutBirth (terminal : Option Bool)

def mayReview : Review → Bool
  | .covered => true
  | .family same => same
  | .withoutBirth terminal => terminal == some true

theorem an_unjustified_frame_review_is_never_acknowledged (evidence : Review)
    (q : Queue) (work time fresh : Nat)
    (done : (serve true true (fun _ => if mayReview evidence then .due time else .unknown)
      q work fresh).done = true) :
    evidence = .covered ∨ evidence = .family true ∨ evidence = .withoutBirth (some true) := by
  cases evidence with
  | covered => exact Or.inl rfl
  | family same => cases same <;> simp [serve, mayReview] at done ⊢
  | withoutBirth terminal =>
    cases terminal with
    | none => simp [serve, mayReview] at done
    | some ended => cases ended <;> simp [serve, mayReview] at done ⊢

/-- What the records of the asked pool say. A certificate names the pool that asks. -/
structure Records where
  /-- The route of the database left this pool, or this pool gave the fork to another one that attached it. -/
  departed : Nat → Nat → Bool
  /-- The database has no route, and its head is an End here. -/
  endedHere : Nat → Bool
  /-- The head of the database is in this pool. -/
  holds : Nat → Nat → Bool
  family : Nat → Nat

/-- `asked_step::may_ask` over `Seats::asker`. -/
def entitled (r : Records) (pool asker database : Nat) : Bool :=
  if asker = database then r.departed pool database || r.endedHere database
  else r.holds pool asker && (r.family asker == r.family database)

def otherDatabase (asker database : Nat) : Prop := asker ≠ database

def sharedFounder (first second : Nat) : Prop := first = second

def forkHandoff (attaching attached : Bool) : Bool := attaching || attached

def leftPool (moved handoff : Bool) : Bool := moved || handoff

theorem a_different_asker_needs_the_same_founder (r : Records) (pool asker database : Nat)
    (other : otherDatabase asker database) :
    entitled r pool asker database = true ↔
      r.holds pool asker = true ∧ sharedFounder (r.family asker) (r.family database) := by
  unfold otherDatabase at other
  simp [entitled, other, sharedFounder]

theorem a_move_short_circuits_fork_inspection (moved attaching attached : Bool) :
    leftPool moved (!moved && forkHandoff attaching attached) = true ↔
      moved = true ∨ attaching = true ∨ attached = true := by
  cases moved <;> cases attaching <;> cases attached <;> decide

/-- The head is read for an end only in the absence of a route. -/
def selfEnd (unroutedEnd : Option Bool) : Bool := unroutedEnd == some true

theorem skipping_departure_preserves_entitlement (r : Records) (pool database : Nat)
    (observed : Option Bool) (endRead : r.endedHere database = selfEnd observed) :
    (if selfEnd observed then true else r.departed pool database) = entitled r pool database database := by
  cases h : selfEnd observed <;> simp [entitled, endRead, h]

/-- A disposed database owes nothing. A live one requires an actual comparison of founders. -/
def familyPermits (disposed same : Bool) : Bool := disposed || same

theorem held_relative_needs_kinship_until_disposal (r : Records) (pool asker database : Nat)
    (other : asker ≠ database) :
    (r.holds pool asker && familyPermits false (r.family asker == r.family database)) =
      entitled r pool asker database := by
  simp [entitled, other, familyPermits]

theorem disposal_needs_no_founder_and_adds_no_work (held same : Bool) (q : Queue) (work fresh : Nat) :
    serve (held && familyPermits true same) true (fun _ => .nothing) q work fresh = ⟨q, held⟩ := by
  cases held <;> simp [serve, familyPermits]

theorem the_pool_it_left_may_ask (r : Records) (pool database : Nat) (left : r.departed pool database = true) :
    entitled r pool database database = true := by simp [entitled, left]

theorem the_writer_of_a_fork_may_ask (r : Records) (pool fork ancestor : Nat) (other : fork ≠ ancestor)
    (held : r.holds pool fork = true) (kin : r.family fork = r.family ancestor) :
    entitled r pool fork ancestor = true := by simp [entitled, other, held, kin]

/-- A birth asks as the parent, whose head the preparing pool holds: the child has no head yet. -/
theorem the_birth_of_a_fork_may_ask_as_its_parent (r : Records) (pool parent ancestor : Nat) (other : parent ≠ ancestor)
    (held : r.holds pool parent = true) (kin : r.family parent = r.family ancestor) :
    entitled r pool parent ancestor = true := the_writer_of_a_fork_may_ask r pool parent ancestor other held kin

theorem the_issuer_of_a_hold_may_ask (r : Records) (pool issuer standing : Nat) (other : issuer ≠ standing)
    (held : r.holds pool issuer = true) (kin : r.family issuer = r.family standing) :
    entitled r pool issuer standing = true := the_writer_of_a_fork_may_ask r pool issuer standing other held kin

/-- Control 3, the former pool: a rule without the departure admits a pool that never had the database. -/
def withoutDeparture (r : Records) (pool asker database : Nat) : Bool := asker == database || entitled r pool asker database

/-- Control 4, the writer of a fork: a rule without the head admits a pool that only names a relative. -/
def withoutHead (r : Records) (asker database : Nat) : Bool := r.family asker == r.family database

/-- Control 6, the issuer of a hold: a rule without the family admits the holder of any database. -/
def withoutFamily (r : Records) (pool asker : Nat) : Bool := r.holds pool asker

theorem a_pool_that_it_never_left_is_refused :
    ∃ r : Records, withoutDeparture r 1 7 7 = true ∧ entitled r 1 7 7 = false :=
  ⟨⟨fun _ _ => false, fun _ => false, fun _ _ => false, fun _ => 0⟩, by decide, by decide⟩

theorem a_pool_that_does_not_hold_the_fork_is_refused :
    ∃ r : Records, withoutHead r 8 7 = true ∧ entitled r 1 8 7 = false :=
  ⟨⟨fun _ _ => false, fun _ => false, fun _ _ => false, fun _ => 0⟩, by decide, by decide⟩

/-- Control 5, the birth of a fork: asked as the child, which has no head, it is refused. -/
theorem a_birth_that_asks_as_the_child_is_refused (r : Records) (pool child ancestor : Nat) (other : child ≠ ancestor)
    (unborn : r.holds pool child = false) : entitled r pool child ancestor = false := by simp [entitled, other, unborn]

theorem an_issuer_of_another_family_is_refused :
    ∃ r : Records, withoutFamily r 1 8 = true ∧ entitled r 1 8 7 = false :=
  ⟨⟨fun _ _ => false, fun _ => false, fun _ _ => true, fun d => d⟩, by decide, by decide⟩

/-! ## How many -/

/-- What one window counts after the requests of `asked`, each whole or not at all (`asked_step::take`). -/
def spentAfter (share : Nat) : Nat → List Nat → Nat
  | spent, [] => spent
  | spent, works :: rest => spentAfter share (if spent + works ≤ share then spent + works else spent) rest

theorem one_window_is_bounded (share : Nat) (asked : List Nat) :
    ∀ spent, spent ≤ share → spentAfter share spent asked ≤ share := by
  induction asked with
  | nil => intro spent fits; exact fits
  | cons works rest ih =>
      intro spent fits
      unfold spentAfter
      apply ih
      split <;> omega

/-! ## The asker's own copy -/

/-- One due in the asker's queue, by its generation, and the generation that the asker read before it asked. -/
structure Exchange where
  source : Option Nat
  next : Nat
  asked : Option Nat

def Exchange.arm (e : Exchange) : Exchange :=
  match e.source with
  | some _ => e
  | none => { e with source := some e.next, next := e.next + 1 }

/-- `clear_left`, and the settlement of a hand-over: the answer removes the generation that was read before the request. -/
def Exchange.answered (e : Exchange) : Exchange :=
  { e with source := if e.source = e.asked then none else e.source, asked := none }

/-- The request was overtaken, its due ended here, and the same work was armed anew. The old answer leaves that one. -/
theorem an_old_answer_takes_no_later_due (e : Exchange) (read : Nat) (asked : e.asked = some read) (older : read < e.next)
    (ended : e.source = none) : e.arm.answered.source = some e.next := by
  have other : ¬ e.next = read := by omega
  simp [Exchange.arm, Exchange.answered, ended, asked, other]

/-- Control 7. An asker that removes whatever it holds when the answer comes takes the later due. -/
def Exchange.answeredForAny (e : Exchange) : Exchange := { e with source := none, asked := none }

theorem an_answer_for_whatever_stands_takes_a_later_due :
    ∃ e : Exchange, e.asked = some 0 ∧ e.arm.source = some 1 ∧ e.arm.answeredForAny.source = none :=
  ⟨⟨none, 1, some 0⟩, rfl, rfl, rfl⟩

end RTDB.Erase.AskedDues
