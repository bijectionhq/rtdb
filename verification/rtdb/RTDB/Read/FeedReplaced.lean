set_option autoImplicit false

/-!
# RTDB.Read.FeedReplaced

What a put says of the images that it replaces.

`says` is `replaced` of `rtdb_typed::changes` (area `feed_delivery`), and `given` is what an interest receives of a put:
the images that it shows and the statement. Images are the slices of valid time that the put covers.

* `a_restricted_reader_is_given_the_same`: a reader of some rows receives the same whether or not an erase hides an image,
  also where the put shows other slices.
* `nothing_is_said_of_a_new_row`: a put says that it replaced nothing exactly if its commit wrote it over no image, and
  the reader reads every row.
* `shown_means_every_image`: if a put says that it shows what it replaced, no image is left out.
* `a_silence_about_a_hidden_image_tells_of_it`: a feed that is silent only where it hides an image tells of the erase.
-/

namespace RTDB.Read.FeedReplaced

inductive Origin where
  | unstated
  | written (masked : Bool)
  | again

inductive Replaced where
  | notStated
  | nothing
  | shown
  | masked
  | expired
  | unselected
  | putAgain
  deriving DecidableEq

def says : Origin → Nat → Nat → Nat → Replaced
  | .unstated, _, _, _ => .notStated
  | .again, _, _, _ => .putAgain
  | .written true, _, _, _ => .masked
  | .written false, held, selected, live =>
    if live < selected then .expired
    else if selected < held then .unselected
    else if held = 0 then .nothing
    else .shown

variable {V : Type}

structure Image (V : Type) where
  row : V
  masked : Bool
  live : Bool

def readable (images : List (Image V)) : List (Image V) := images.filter fun i => !i.masked
def selected (S : V → Bool) (images : List (Image V)) : List (Image V) := (readable images).filter fun i => S i.row
def shown (S : V → Bool) (images : List (Image V)) : List (Image V) := (selected S images).filter fun i => i.live

/-- `whole` is a reader of every row of the table, and `again` a put that an erase repeats. -/
def origin (whole again : Bool) (images : List (Image V)) : Origin :=
  if whole then (if again then .again else .written (images.any fun i => i.masked)) else .unstated

def given (whole again : Bool) (S : V → Bool) (images : List (Image V)) : List (Image V) × Replaced :=
  (shown S images,
    says (origin whole again images) (readable images).length (selected S images).length (shown S images).length)

theorem readable_twice (images : List (Image V)) : readable (readable images) = readable images := by
  simp [readable, List.filter_filter]

/-- What this reader receives does not depend on whether a hidden image existed. -/
theorem a_restricted_reader_is_given_the_same (again : Bool) (S : V → Bool) (images : List (Image V)) :
    given false again S images = given false again S (readable images) := by
  have same : shown S (readable images) = shown S images := by rw [shown, shown, selected, selected, readable_twice]
  show (shown S images, Replaced.notStated) = (shown S (readable images), Replaced.notStated)
  rw [same]

theorem written_states {m : Bool} {h s l : Nat} (said : says (.written m) h s l = .nothing) : m = false ∧ h = 0 := by
  cases m with
  | true => cases said
  | false =>
    simp only [says] at said
    split at said
    · cases said
    · split at said
      · cases said
      · split at said
        · rename_i zero
          exact ⟨rfl, zero⟩
        · cases said

theorem nothing_is_said_of_a_new_row (whole again : Bool) (S : V → Bool) (images : List (Image V)) :
    (given whole again S images).2 = .nothing ↔ whole = true ∧ again = false ∧ images = [] := by
  cases whole with
  | false => exact ⟨fun said => (by cases said), fun held => (by cases held.1)⟩
  | true =>
    cases again with
    | true => exact ⟨fun said => (by cases said), fun held => (by cases held.2.1)⟩
    | false =>
      constructor
      · intro said
        change says (.written (images.any fun i => i.masked)) _ _ _ = .nothing at said
        obtain ⟨clear, none_⟩ := written_states said
        refine ⟨rfl, rfl, ?_⟩
        cases images with
        | nil => rfl
        | cons i rest =>
          have own : i.masked = false := by
            cases held : i.masked with
            | false => rfl
            | true => simp [List.any_cons, held] at clear
          simp [readable, List.filter_cons, own] at none_
      · intro ⟨_, _, empty⟩
        subst empty
        rfl

theorem shown_means_every_image {S : V → Bool} {images : List (Image V)}
    (said : (given true false S images).2 = .shown) : (given true false S images).1 = images := by
  change says (.written (images.any fun i => i.masked)) (readable images).length (selected S images).length
    (shown S images).length = .shown at said
  cases clear : images.any fun i => i.masked with
  | true => rw [clear] at said; cases said
  | false =>
    rw [clear] at said
    simp only [says] at said
    have all : readable images = images := by
      refine List.filter_eq_self.2 fun i mem => ?_
      have open_ := List.any_eq_false.1 clear i mem
      simpa using open_
    split at said
    · cases said
    · rename_i live
      split at said
      · cases said
      · rename_i picked
        have within : (shown S images).Sublist (readable images) :=
          List.Sublist.trans List.filter_sublist List.filter_sublist
        have whole := within.eq_of_length_le (by omega)
        exact whole.trans all

/-! ## Controls -/

/-- By its masks alone, a put that an erase repeats would say that it replaced nothing. -/
theorem a_repeated_put_shows_no_image :
    says (.written false) 0 0 0 = .nothing ∧ (given true true (fun _ : Nat => true) []).2 = .putAgain := ⟨rfl, rfl⟩

/-- A feed that says `nothing` of a new row and is silent over a hidden image. -/
def leaky (images : List (Image Nat)) : Replaced :=
  if (images.any fun i => i.masked) then .notStated else .nothing

theorem a_silence_about_a_hidden_image_tells_of_it :
    leaky [⟨0, true, true⟩] ≠ leaky (readable [⟨0, true, true⟩]) := by decide

#print axioms a_restricted_reader_is_given_the_same
#print axioms nothing_is_said_of_a_new_row
#print axioms shown_means_every_image

end RTDB.Read.FeedReplaced
