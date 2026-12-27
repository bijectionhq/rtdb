import Std

set_option autoImplicit false

/-!
# RTDB.Read.EraseRepair

What a change feed sends for an erase, so that a follower ends with the rows a
fresh read at the same cut returns.

A key's history, newest first, shows at each instant of valid time the newest
version that covers it. An erase takes versions out of that history. A whole-key
erase removes the version and everything below it. An erase of one version leaves
it covering its slice without an image.

The marker of an erase clears the key over all valid time at the follower. The
feed then puts again every slice the key still holds (`repair`), and
`follower_equals_fresh_read` says the follower then holds what the history shows,
whatever it held before. `one_image_loses_a_slice` and
`an_unclipped_image_revives_an_erased_slice` are the two faults of sending only
the image at the erase time.

`afterErase` is `rtdb_typed_model::changes::after_erase`, linked by the area
`after_erase`. `repair` is the fold of `rtdb_typed_model::changes::surviving_slices`,
which the hosted `RangeErasures::surviving` and the embedded `Table::surviving`
call. That the Rust fold clips as `uncovered` does is tested
(`an_erase_marker_and_the_surviving_slices_rebuild_what_the_history_shows`), not
proved.
-/

namespace RTDB.Read.EraseRepair

/-- Whether a version still holds its slice: `some true` when its image stands,
`some false` when it only covers older versions, `none` when it is gone. -/
def afterErase (gone masked put : Bool) : Option Bool :=
  if gone then none else some (put && !masked)

/-- One version of the key: its slice `[lo, hi)`, what the erase left of it, and
its image. -/
structure Edit (V : Type) where
  lo : Int
  hi : Int
  left : Option Bool
  image : V

/-- A half-open slice of valid time. -/
structure Slice where
  lo : Int
  hi : Int

def Slice.Has (s : Slice) (t : Int) : Prop := s.lo ≤ t ∧ t < s.hi

instance (s : Slice) (t : Int) : Decidable (s.Has t) := inferInstanceAs (Decidable (_ ∧ _))

variable {V : Type}

def Edit.slice (e : Edit V) : Slice := ⟨e.lo, e.hi⟩

/-- A fresh read of the key at instant `t`: the newest version covering it. -/
def shown : List (Edit V) → Int → Option V
  | [], _ => none
  | e :: rest, t =>
    match e.left with
    | none => shown rest t
    | some stands => if e.slice.Has t then (if stands then some e.image else none) else shown rest t

/-- The parts of `p` outside `c`. A part may be empty. -/
def outside (c p : Slice) : List Slice := [⟨p.lo, min p.hi c.lo⟩, ⟨max p.lo c.hi, p.hi⟩]

/-- The parts of `p` outside every covered slice. -/
def uncovered : List Slice → Slice → List Slice
  | [], p => [p]
  | c :: rest, p => (uncovered rest p).flatMap (outside c)

/-- The slices put again after the marker, over the slices newer versions cover. -/
def repair : List Slice → List (Edit V) → List (Slice × V)
  | _, [] => []
  | covered, e :: rest =>
    match e.left with
    | none => repair covered rest
    | some false => repair (e.slice :: covered) rest
    | some true => (uncovered covered e.slice).map (fun s => (s, e.image)) ++ repair (e.slice :: covered) rest

/-- A follower applies puts in order, each over its own slice. -/
def follow : (Int → Option V) → List (Slice × V) → Int → Option V
  | held, [] => held
  | held, p :: rest => follow (fun t => if p.1.Has t then some p.2 else held t) rest

/-- What the marker leaves of the key at the follower. -/
def cleared : Int → Option V := fun _ => none

theorem outside_has (c p : Slice) (t : Int) : (∃ q ∈ outside c p, q.Has t) ↔ p.Has t ∧ ¬ c.Has t := by
  simp only [outside, List.mem_cons, List.not_mem_nil, or_false, exists_eq_or_imp, exists_eq_left, Slice.Has]
  omega

theorem uncovered_has (covered : List Slice) (p : Slice) (t : Int) :
    (∃ q ∈ uncovered covered p, q.Has t) ↔ p.Has t ∧ ∀ c ∈ covered, ¬ c.Has t := by
  induction covered with
  | nil => simp [uncovered]
  | cons c rest ih =>
    constructor
    · rintro ⟨q, member, has⟩
      obtain ⟨r, inner, cut⟩ := List.mem_flatMap.mp member
      obtain ⟨holds, free⟩ := (outside_has c r t).mp ⟨q, cut, has⟩
      obtain ⟨whole, others⟩ := ih.mp ⟨r, inner, holds⟩
      refine ⟨whole, fun d member => ?_⟩
      rcases List.mem_cons.mp member with rfl | later
      · exact free
      · exact others d later
    · rintro ⟨whole, free⟩
      obtain ⟨r, inner, holds⟩ := ih.mpr ⟨whole, fun d member => free d (List.mem_cons_of_mem _ member)⟩
      obtain ⟨q, cut, has⟩ := (outside_has c r t).mpr ⟨holds, free c List.mem_cons_self⟩
      exact ⟨q, List.mem_flatMap.mpr ⟨r, inner, cut⟩, has⟩

/-- A put of the repair lies outside what newer versions cover and carries the
image a fresh read shows there. -/
theorem repair_sound (history : List (Edit V)) : ∀ (covered : List Slice) (p : Slice × V) (t : Int),
    p ∈ repair covered history → p.1.Has t →
      (∀ c ∈ covered, ¬ c.Has t) ∧ shown history t = some p.2 := by
  induction history with
  | nil => intro covered p t member; simp [repair] at member
  | cons e rest ih =>
    intro covered p t member has
    have later : p ∈ repair (e.slice :: covered) rest →
        (∀ c ∈ covered, ¬ c.Has t) ∧ ¬ e.slice.Has t ∧ shown rest t = some p.2 := fun inner =>
      have ⟨free, same⟩ := ih (e.slice :: covered) p t inner has
      ⟨fun c held => free c (List.mem_cons_of_mem _ held), free e.slice List.mem_cons_self, same⟩
    cases left : e.left with
    | none =>
      simp only [repair, left] at member
      simpa only [shown, left] using ih covered p t member has
    | some stands =>
      cases stands with
      | false =>
        simp only [repair, left] at member
        obtain ⟨free, out, same⟩ := later member
        exact ⟨free, by simp [shown, left, out, same]⟩
      | true =>
        simp only [repair, left, List.mem_append, List.mem_map] at member
        rcases member with ⟨s, piece, rfl⟩ | inner
        · obtain ⟨inside, free⟩ := (uncovered_has covered e.slice t).mp ⟨s, piece, has⟩
          exact ⟨free, by simp [shown, left, inside]⟩
        · obtain ⟨free, out, same⟩ := later inner
          exact ⟨free, by simp [shown, left, out, same]⟩

/-- Every instant a fresh read shows an image at is put again. -/
theorem repair_complete (history : List (Edit V)) : ∀ (covered : List Slice) (t : Int) (image : V),
    (∀ c ∈ covered, ¬ c.Has t) → shown history t = some image → ∃ p ∈ repair covered history, p.1.Has t := by
  induction history with
  | nil => intro covered t image _ same; simp [shown] at same
  | cons e rest ih =>
    intro covered t image free same
    have later : ¬ e.slice.Has t → shown rest t = some image → ∃ p ∈ repair (e.slice :: covered) rest, p.1.Has t :=
      fun out inner => ih (e.slice :: covered) t image (fun c member => by
        rcases List.mem_cons.mp member with rfl | held
        · exact out
        · exact free c held) inner
    cases left : e.left with
    | none =>
      simp only [shown, left] at same
      simpa only [repair, left] using ih covered t image free same
    | some stands =>
      by_cases inside : e.slice.Has t
      · cases stands with
        | false => simp [shown, left, ite_eq_left inside] at same
        | true =>
          obtain ⟨s, piece, has⟩ := (uncovered_has covered e.slice t).mpr ⟨inside, free⟩
          refine ⟨(s, e.image), ?_, has⟩
          simp only [repair, left]
          exact List.mem_append_left _ (List.mem_map_of_mem piece)
      · simp only [shown, left, ite_eq_right inside] at same
        obtain ⟨p, member, has⟩ := later inside same
        cases stands with
        | false => exact ⟨p, by simpa only [repair, left] using member, has⟩
        | true => exact ⟨p, by simpa only [repair, left] using List.mem_append_right _ member, has⟩

theorem follow_untouched (puts : List (Slice × V)) : ∀ (held : Int → Option V) (t : Int),
    (∀ p ∈ puts, ¬ p.1.Has t) → follow held puts t = held t := by
  induction puts with
  | nil => intro held t _; rfl
  | cons p rest ih =>
    intro held t free
    simp only [follow]
    rw [ih _ t (fun q member => free q (List.mem_cons_of_mem _ member)), ite_eq_right (free p List.mem_cons_self)]

theorem follow_agreeing (puts : List (Slice × V)) : ∀ (held : Int → Option V) (t : Int) (image : V),
    (∀ p ∈ puts, p.1.Has t → p.2 = image) → (held t = some image ∨ ∃ p ∈ puts, p.1.Has t) →
      follow held puts t = some image := by
  induction puts with
  | nil =>
    intro held t image _ reached
    rcases reached with same | ⟨p, member, _⟩
    · exact same
    · simp at member
  | cons p rest ih =>
    intro held t image agree reached
    simp only [follow]
    refine ih _ t image (fun q member => agree q (List.mem_cons_of_mem _ member)) ?_
    by_cases has : p.1.Has t
    · left; simp only [ite_eq_left has, agree p List.mem_cons_self has]
    · rcases reached with same | ⟨q, member, holds⟩
      · left; simp only [ite_eq_right has, same]
      · rcases List.mem_cons.mp member with rfl | later
        · exact absurd holds has
        · exact Or.inr ⟨q, later, holds⟩

/-- **The follower law.** A follower that clears the key at the erase marker and
applies the repair holds at every instant what a fresh read of the key shows. -/
theorem follower_equals_fresh_read (history : List (Edit V)) :
    follow cleared (repair [] history) = shown history := by
  funext t
  cases same : shown history t with
  | none =>
    refine follow_untouched _ _ t (fun p member has => ?_)
    have := (repair_sound history [] p t member has).2
    simp [same] at this
  | some image =>
    refine follow_agreeing _ _ t image (fun p member has => ?_) (Or.inr ?_)
    · have := (repair_sound history [] p t member has).2
      rw [same] at this
      exact (Option.some.inj this).symm
    · exact repair_complete history [] t image (by simp) same

/-- The erased version covers `[5, 10)` of a row valid over `[0, 20)`, and a later
row is valid over `[30, 40)`. -/
def sample : List (Edit Nat) :=
  [⟨30, 40, some true, 2⟩, ⟨5, 10, afterErase false true true, 1⟩, ⟨0, 20, some true, 0⟩]

/-- Sending only the image at the erase time `35` loses the row's other slices. -/
theorem one_image_loses_a_slice :
    follow cleared [(⟨30, 40⟩, 2)] 1 = none ∧ shown sample 1 = some 0 := by decide

/-- Sending the image at the erase time `1` over its whole original slice shows a
row where the erased version left none. -/
theorem an_unclipped_image_revives_an_erased_slice :
    follow cleared [(⟨0, 20⟩, 0)] 7 = some 0 ∧ shown sample 7 = none := by decide

#print axioms follower_equals_fresh_read

end RTDB.Read.EraseRepair
