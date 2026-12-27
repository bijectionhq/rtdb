import Std

set_option autoImplicit false

/-!
# RTDB.Read.BatchOrder

What a change feed says about one entity when a batch writes it more than once.

A write reports an instant it covers unless a later write of the batch covers it
too. So the last write that covers an instant is the only one to report it
(`reporters_newest`), no instant is closed or opened twice (`one_report`), and a
mirror that applies the reports holds what a read after the batch holds
(`reports_give_the_state_after`).

`covers` is that of `rtdb_adapter_feeds::feeds::batch_order`, linked by the area
`batch_order`. The Rust contract of `superseded` is the `any` below. That
`BatchOrder::after` hands it exactly the writes with a greater precedence, in a
batch whose precedences are distinct, uses a sort and a `partition_point` over
the same keys through `NewestEvent::covers`.
The change-feed shell checks the projections into both operations.
-/

namespace RTDB.Read.BatchOrder

def covers (from_ to_ at_ : Int) : Bool := decide (from_ ≤ at_) && decide (at_ < to_)

/-- One write: its valid time and the image it leaves, none for a delete. -/
structure Write (V : Type) where
  from_ : Int
  to_ : Int
  image : Option V

variable {V : Type}

def Write.at (w : Write V) (t : Int) : Bool := covers w.from_ w.to_ t

/-- The writes that report `t`, in the order of the batch. -/
def reporters : List (Write V) → Int → List (Write V)
  | [], _ => []
  | w :: later, t => (if w.at t && !(later.any (fun l => l.at t)) then [w] else []) ++ reporters later t

/-- The last write that covers `t`. -/
def newest : List (Write V) → Int → Option (Write V)
  | [], _ => none
  | w :: later, t => match newest later t with
    | some l => some l
    | none => if w.at t then some w else none

theorem newest_isSome (ws : List (Write V)) (t : Int) :
    (newest ws t).isSome = ws.any (fun l => l.at t) := by
  induction ws with
  | nil => rfl
  | cons w later ih =>
    simp only [newest, List.any_cons, ← ih]
    cases newest later t <;> cases w.at t <;> simp

/-- The last covering write is the one that reports. -/
theorem reporters_newest (ws : List (Write V)) (t : Int) : reporters ws t = (newest ws t).toList := by
  induction ws with
  | nil => rfl
  | cons w later ih =>
    have some_iff := newest_isSome later t
    simp only [reporters, newest, ih, ← some_iff]
    cases newest later t <;> cases w.at t <;> simp

/-- No instant is reported twice. -/
theorem one_report (ws : List (Write V)) (t : Int) : (reporters ws t).length ≤ 1 := by
  rw [reporters_newest]
  cases newest ws t <;> simp

/-- What the entity holds at each instant after one write. -/
def step (held : Int → Option V) (w : Write V) (t : Int) : Option V := if w.at t then w.image else held t

theorem state_after (ws : List (Write V)) (held : Int → Option V) (t : Int) :
    ws.foldl step held t = match newest ws t with
      | some w => w.image
      | none => held t := by
  induction ws generalizing held with
  | nil => rfl
  | cons w later ih =>
    simp only [List.foldl_cons, ih, newest, step]
    cases newest later t <;> cases w.at t <;> simp

/-- A mirror that replaces its image at `t` by that of each report holds what a read after the batch holds. -/
theorem reports_give_the_state_after (ws : List (Write V)) (held : Int → Option V) (t : Int) :
    (reporters ws t).foldl (fun _ w => w.image) (held t) = ws.foldl step held t := by
  rw [reporters_newest, state_after]
  cases newest ws t <;> rfl

/-- A delete sends a close even when the previous image is unavailable. -/
def closes (previous current : Bool) : Bool := if current then previous else true

/-- A mirror clears the prior image on a close and then installs any opening image. -/
def applyReport (held : Option V) (w : Write V) : Option V :=
  let cleared := if closes held.isSome w.image.isSome then none else held
  match w.image with
  | some value => some value
  | none => cleared

theorem close_then_open_gives_the_state_after (ws : List (Write V)) (held : Int → Option V) (t : Int) :
    (reporters ws t).foldl applyReport (held t) = ws.foldl step held t := by
  rw [reporters_newest, state_after]
  cases newest ws t with
  | none => rfl
  | some w => cases h : w.image <;> simp [applyReport, h, closes]

theorem replacement_closes_before_opening (previous : Bool) : closes previous true = previous := by
  cases previous <;> rfl

/-- Expiry is consulted only for a requested previous image. -/
def checkBefore (previous requested : Bool) : Prop :=
  requested = true ∧ previous = true

theorem withholding_preserves_the_close (current : Bool) :
    closes true current = true ∧ ¬ checkBefore true false := by
  cases current <;> simp [closes, checkBefore]

theorem checking_an_image_requires_a_close (previous current requested : Bool)
    (check : checkBefore previous requested) : closes previous current = true := by
  cases current <;> simp [closes, check.2]

end RTDB.Read.BatchOrder
