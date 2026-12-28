import Std
import RTDB.Log.Contract
import Logkeeper.Fold
import RTDB.Core.Relational
import RTDB.Read.VisibleWindow

namespace RTDB.Read.Visibility

inductive DropQuery where
  | ignore
  | checkBatch
  | findWrite

def dropQuery : Bool → Bool → DropQuery
  | false, _ => .ignore
  | true, true => .findWrite
  | true, false => .checkBatch

theorem a_fresh_follower_must_find_a_write_before_checking_a_drop (labelled : Bool) :
    dropQuery labelled true ≠ .checkBatch ∧ (dropQuery labelled true = .findWrite ↔ labelled = true) := by
  cases labelled <;> simp [dropQuery]

#print axioms a_fresh_follower_must_find_a_write_before_checking_a_drop

def readablePredecessor (seen visible : Bool) : Prop :=
  seen = true ∨ visible = true

def masksChange (ordinary visible predecessor : Bool) : Prop :=
  predecessor = true ∧ visible = false ∧ ordinary = true

theorem hidden_change_closes_either_readable_predecessor (seen visible : Bool) :
    masksChange true false (seen || visible) ↔ readablePredecessor seen visible := by
  cases seen <;> cases visible <;> simp [masksChange, readablePredecessor]

#print axioms hidden_change_closes_either_readable_predecessor

theorem a_hidden_ordinary_change_closes_only_a_readable_predecessor (predecessor : Bool) :
    masksChange true false predecessor ↔ predecessor = true := by
  simp [masksChange]

#print axioms a_hidden_ordinary_change_closes_only_a_readable_predecessor

inductive Winner (Label Version : Type) where
  | absent
  | put (label : Label) (version : Version)
  deriving DecidableEq

def project (version : Version) (allowed : Bool) : Option Version :=
  if allowed then some version else none

def projectWinner (allows : Label → Bool) : Winner Label Version → Option Version
  | .absent => none
  | .put label version => project version (allows label)

def projectState (allows : Label → Bool) (winners : List (Winner Label Version)) : List Version :=
  winners.filterMap (projectWinner allows)

def transitionsFrom [DecidableEq State] (previous : State) : List State → List State
  | [] => []
  | state :: rest =>
    if state = previous then transitionsFrom previous rest
    else state :: transitionsFrom state rest

def projectHistory [DecidableEq Version] (allows : Label → Bool)
    (history : List (List (Winner Label Version))) : List (List Version) :=
  transitionsFrom [] (history.map (projectState allows))

theorem hidden_winner_projects_to_absence (allows : Label → Bool) (label : Label) (version : Version)
    (hidden : allows label = false) :
    projectWinner allows (.put label version) = none := by
  simp [projectWinner, project, hidden]

/-- A read scope precedes the choice of a table. -/
inductive ReadScope where
  | publicOnly
  | unrestricted
  | scoped

inductive TableSight where
  | all
  | none
  | labels

def scopeFor : ReadScope → Bool → TableSight
  | _, false => .all
  | .unrestricted, true => .all
  | .publicOnly, true => .none
  | .scoped, true => .labels

/-- A missing or empty label has `named = false` even if it is in the caller's set. -/
def allowsLabel : TableSight → Bool → Bool → Bool
  | .all, _, _ => true
  | .none, _, _ => false
  | .labels, named, held => named && held

theorem protected_winner_requires_label (reader : ReadScope) (restricted : reader ≠ .unrestricted)
    (named held : Bool) (hidden : (named && held) = false) (version : Version) :
    projectWinner (fun pair : Bool × Bool => allowsLabel (scopeFor reader true) pair.1 pair.2)
      (.put (named, held) version) = none := by
  apply hidden_winner_projects_to_absence
  cases reader with
  | publicOnly => rfl
  | unrestricted => exact (restricted rfl).elim
  | «scoped» => exact hidden

#print axioms protected_winner_requires_label

/-- A winning image needs both a live declaration and cells from a put. -/
def imageCandidate (declared put : Bool) : Bool := declared && put

def hasDeclaration : Option Bool → Bool
  | some false => true
  | some true | none => false

theorem an_image_requires_a_live_declaration (dropped : Option Bool) (put : Bool) :
    imageCandidate (hasDeclaration dropped) put = true ↔ dropped = some false ∧ put = true := by
  cases dropped with
  | none => simp [imageCandidate, hasDeclaration]
  | some value => cases value <;> simp [imageCandidate, hasDeclaration]

def missesFloor (position least : Nat) : Prop := ¬ least ≤ position

def seeksPublication (standing timed : Bool) : Prop := timed = true ∧ standing = true

/-- In projected coordinates, a publication can be consulted only after clearing the floor. -/
theorem a_publication_after_admission_requires_a_timed_hold (position least : Nat) (standing timed : Bool) :
    (¬ missesFloor position least ∧ seeksPublication standing timed) ↔
      least ≤ position ∧ standing = true ∧ timed = true := by
  simp [missesFloor, seeksPublication, and_comm, and_assoc]

/-- Row images have an additional guard before the ordinary per-table label check. -/
def hidesUnlabelled (governed byLabel : Bool) : Bool := byLabel && !governed

def imageAllowed (reader : ReadScope) (declared put governed named held : Bool) : Bool :=
  let byLabel := match reader with
    | .scoped => true
    | .publicOnly | .unrestricted => false
  imageCandidate declared put && !hidesUnlabelled governed byLabel &&
    allowsLabel (scopeFor reader governed) named held

theorem scoped_image_requires_a_declared_put_and_a_held_label
    (declared put governed named held : Bool) (version : Version) :
    project version (imageAllowed .scoped declared put governed named held) = some version ↔
      declared = true ∧ put = true ∧ governed = true ∧ named = true ∧ held = true := by
  have kept (allowed : Bool) : project version allowed = some version ↔ allowed = true := by
    cases allowed <;> simp [project]
  rw [kept]
  cases governed <;> simp [imageAllowed, imageCandidate, hidesUnlabelled, scopeFor, allowsLabel, and_assoc]

theorem missing_declarations_hide_even_unrestricted_images (put governed named held : Bool)
    (version : Version) :
    project version (imageAllowed .unrestricted false put governed named held) = none := by
  simp [project, imageAllowed, imageCandidate]

theorem hidden_payload_noninterference (allows : Label → Bool)
    (preceding remaining : List (Winner Label Version)) (leftLabel rightLabel : Label)
    (left right : Version) (leftHidden : allows leftLabel = false)
    (rightHidden : allows rightLabel = false) :
    projectState allows (preceding ++ .put leftLabel left :: remaining) =
      projectState allows (preceding ++ .put rightLabel right :: remaining) := by
  simp [projectState, projectWinner, project, leftHidden, rightHidden]

/-- The commit that ends an answer read at `since`: the first later one among the images that its reader sees and that it
asked for. An image is its position and whether the answer asked for it. -/
def WokenAt (shown : List (Nat × Bool)) (since : Nat) : Option Nat → Prop
  | none => ∀ image ∈ shown, ¬ (since < image.1 ∧ image.2 = true)
  | some first =>
    (∃ image ∈ shown, (since < image.1 ∧ image.2 = true) ∧ image.1 = first) ∧
      ∀ image ∈ shown, since < image.1 ∧ image.2 = true → first ≤ image.1

/-- One hidden image in the place of another moves the end of no answer. -/
theorem hidden_image_wakes_nobody (allows : Label → Bool) (preceding remaining : List (Winner Label (Nat × Bool)))
    (leftLabel rightLabel : Label) (left right : Nat × Bool) (leftHidden : allows leftLabel = false)
    (rightHidden : allows rightLabel = false) (since : Nat) (out : Option Nat) :
    WokenAt (projectState allows (preceding ++ .put leftLabel left :: remaining)) since out ↔
      WokenAt (projectState allows (preceding ++ .put rightLabel right :: remaining)) since out := by
  rw [hidden_payload_noninterference allows preceding remaining leftLabel rightLabel left right leftHidden rightHidden]

theorem transitions_ignore_stutter [DecidableEq State] (preceding remaining : List State)
    (previous state : State) :
    transitionsFrom previous (preceding ++ state :: state :: remaining) =
      transitionsFrom previous (preceding ++ state :: remaining) := by
  induction preceding generalizing previous with
  | nil => by_cases same : state = previous <;> simp [transitionsFrom, same]
  | cons next preceding ih =>
    by_cases same : next = previous <;> simp [transitionsFrom, same, ih]

theorem project_history_ignores_hidden_steps [DecidableEq Version] (allows : Label → Bool)
    (preceding remaining : List (List (Winner Label Version)))
    (before after : List (Winner Label Version))
    (unchanged : projectState allows before = projectState allows after) :
    projectHistory allows (preceding ++ before :: after :: remaining) =
      projectHistory allows (preceding ++ before :: remaining) := by
  simpa [projectHistory, ← unchanged] using
    transitions_ignore_stutter (preceding.map (projectState allows))
      (remaining.map (projectState allows)) [] (projectState allows before)

theorem hidden_winner_closes_visible_row [DecidableEq Version] (allows : Label → Bool)
    (label hiddenLabel : Label) (version hiddenVersion : Version)
    (visible : allows label = true) (hidden : allows hiddenLabel = false) :
    projectHistory allows [[.put label version], [.put hiddenLabel hiddenVersion]] = [[version], []] := by
  simp [projectHistory, projectState, projectWinner, project, transitionsFrom, visible, hidden]

structure Observations (Rows Scores Error Changes : Type) where
  query : Except Error (Rows × Scores)
  changes : Except Error Changes

def observe [DecidableEq Version] (allows : Label → Bool)
    (evaluate : List (List Version) → Observations Rows Scores Error Changes)
    (history : List (List (Winner Label Version))) : Observations Rows Scores Error Changes :=
  evaluate (projectHistory allows history)

theorem label_noninterference [DecidableEq Version] (allows : Label → Bool)
    (evaluate : List (List Version) → Observations Rows Scores Error Changes)
    (left right : List (List (Winner Label Version)))
    (same : projectHistory allows left = projectHistory allows right) :
    observe allows evaluate left = observe allows evaluate right := by
  exact congrArg evaluate same

/- A decision at one cleared, written key may disclose a hidden winner's existence.
   None means refusal. A successful answer reports whether the guard matched. -/
def decideWinner (allows : Label → Bool) (test : Version → Bool) : Winner Label Version → Option Bool
  | .absent => some false
  | .put label version => if allows label then some (test version) else none

theorem hidden_decision_refuses_before_filter (allows : Label → Bool) (test : Version → Bool)
    (label : Label) (hidden : allows label = false) (version : Version) :
    decideWinner allows test (.put label version) = none := by
  simp [decideWinner, hidden]

private def filterFirst (allows : Label → Bool) (test : Version → Bool) :
    Winner Label Version → Option Bool
  | .absent => some false
  | .put label version => if test version then project true (allows label) else some false

theorem filter_first_discloses_hidden_bit :
    let deny := fun (_ : Unit) => false
    let left : Winner Unit Bool := .put () false
    let right : Winner Unit Bool := .put () true
    projectWinner deny left = projectWinner deny right ∧
    decideWinner deny id left = decideWinner deny id right ∧
    filterFirst deny id left ≠ filterFirst deny id right := by
  decide

structure Erasure (Label Target : Type) where
  target : Target
  previouslyVisible : List Label

def projectErasure (allows : Label → Bool) (erasure : Erasure Label Target) : Option Target :=
  project erasure.target (erasure.previouslyVisible.any allows)

theorem hidden_erasure_projects_to_absence (allows : Label → Bool) (erasure : Erasure Label Target)
    (hidden : erasure.previouslyVisible.any allows = false) :
    projectErasure allows erasure = none := by
  simp [projectErasure, project, hidden]

def observeAdmitted [DecidableEq Version] (allows : Label → Bool)
    (evaluate : List (List Version) → List Target → Observations Rows Scores Error Changes)
    (history : List (List (Winner Label Version))) (erasures : List (Erasure Label Target)) :
    Observations Rows Scores Error Changes :=
  evaluate (projectHistory allows history) (erasures.filterMap (projectErasure allows))

theorem hidden_erasure_preserves_admitted_observations [DecidableEq Version] (allows : Label → Bool)
    (evaluate : List (List Version) → List Target → Observations Rows Scores Error Changes)
    (history : List (List (Winner Label Version))) (preceding remaining : List (Erasure Label Target))
    (erasure : Erasure Label Target) (hidden : erasure.previouslyVisible.any allows = false) :
    observeAdmitted allows evaluate history (preceding ++ erasure :: remaining) =
      observeAdmitted allows evaluate history (preceding ++ remaining) := by
  simp [observeAdmitted, hidden_erasure_projects_to_absence allows erasure hidden]

structure LabelledBatch (Label : Type) where
  position : Nat
  labels : List Label

def projectedBatchCount (allows : Label → Bool) (cut : Nat)
    (batches : List (LabelledBatch Label)) : Nat :=
  (batches.filter (fun batch => decide (batch.position ≤ cut) && batch.labels.any allows)).length

theorem projected_batch_count_splits_at_flush (allows : Label → Bool) (cut flushed : Nat)
    (batches : List (LabelledBatch Label)) :
    projectedBatchCount allows cut batches =
      projectedBatchCount allows cut (batches.filter (fun batch => decide (batch.position ≤ flushed))) +
      projectedBatchCount allows cut (batches.filter (fun batch => decide (flushed < batch.position))) := by
  induction batches with
  | nil => simp [projectedBatchCount]
  | cons batch rest prior =>
    by_cases persisted : batch.position ≤ flushed
    · have live : ¬ flushed < batch.position := Nat.not_lt_of_ge persisted
      cases visible : (decide (batch.position ≤ cut) && batch.labels.any allows) <;>
        simp [projectedBatchCount, persisted, live, visible] at * <;> omega
    · have live : flushed < batch.position := Nat.lt_of_not_ge persisted
      cases visible : (decide (batch.position ≤ cut) && batch.labels.any allows) <;>
        simp [projectedBatchCount, persisted, live, visible] at * <;> omega

theorem hidden_batch_preserves_projected_count (allows : Label → Bool) (cut : Nat)
    (batch : LabelledBatch Label) (batches : List (LabelledBatch Label))
    (hidden : batch.labels.any allows = false) :
    projectedBatchCount allows cut (batch :: batches) = projectedBatchCount allows cut batches := by
  simp [projectedBatchCount, hidden]

def projectedCoordinates (allows : Label → Bool) (cut : Nat)
    (batches : List (LabelledBatch Label)) : Nat × Int :=
  let count := projectedBatchCount allows cut batches
  (count, Int.ofNat count)

theorem projected_coordinates_preserved_across_hidden_interval (allows : Label → Bool)
    (first last : Nat) (ordered : first ≤ last) (batches : List (LabelledBatch Label))
    (hidden : ∀ batch ∈ batches,
      first < batch.position → batch.position ≤ last → batch.labels.any allows = false) :
    projectedCoordinates allows last batches = projectedCoordinates allows first batches := by
  have same :
      batches.filter (fun batch => decide (batch.position ≤ last) && batch.labels.any allows) =
        batches.filter (fun batch => decide (batch.position ≤ first) && batch.labels.any allows) := by
    apply List.filter_congr
    intro batch member
    by_cases earlier : batch.position ≤ first
    · have later := Nat.le_trans earlier ordered
      simp [earlier, later]
    · by_cases later : batch.position ≤ last
      · have invisible := hidden batch member (Nat.lt_of_not_ge earlier) later
        simp [earlier, invisible]
      · simp [earlier, later]
  simp [projectedCoordinates, projectedBatchCount, same]

example : projectedCoordinates (fun label => label == (1 : Nat)) 2
    [⟨1, [1]⟩, ⟨2, [1]⟩] ≠ (1, 1) := by decide

example : projectHistory (fun label => label == 1) ([[.put 2 7]] : List (List (Winner Nat Nat))) =
    projectHistory (fun label => label == 1) [] := by decide

example : ([[.put 2 7]] : List (List (Winner Nat Nat))).length ≠ 0 := by decide

/-- For resolved winners, an advisory page test may have false positives.
Coverage must include every allowed label under the same declaration and salt.
This does not license dropping shadowing events before winner resolution. -/
theorem mask_preserves_order (allows : Label → Bool) (candidate : Winner Label Version → Bool)
    (rows : List (Winner Label Version))
    (covers : ∀ l v, Winner.put l v ∈ rows → allows l = true → candidate (.put l v) = true) :
    projectState allows (rows.filter candidate) = projectState allows rows := by
  induction rows with
  | nil => rfl
  | cons row rest ih =>
    have tail := ih (fun l v mem => covers l v (List.mem_cons_of_mem _ mem))
    unfold projectState at tail ⊢
    cases row with
    | absent => cases h : candidate .absent <;> simp [h, List.filterMap_cons, projectWinner, tail]
    | put l v =>
      cases h : allows l with
      | false => cases k : candidate (.put l v) <;> simp [k, projectWinner, project, h, tail]
      | true =>
        have keep := covers l v (by simp) h
        simp [keep, List.filterMap_cons, tail]

/-- The suffix (including any lookahead) and page are the same in order. -/
theorem mask_preserves_page (allows : Label → Bool) (candidate : Winner Label Version → Bool)
    (rows : List (Winner Label Version)) (offset limit : Nat)
    (covers : ∀ l v, Winner.put l v ∈ rows → allows l = true → candidate (.put l v) = true) :
    let visible := (projectState allows (rows.filter candidate)).drop offset
    let full := (projectState allows rows).drop offset
    (visible.take limit, visible.drop limit) = (full.take limit, full.drop limit) := by
  rw [mask_preserves_order allows candidate rows covers]

/-- Stable compaction of set bits by ordinal, including row-valued nulls.
The mask is computed from the residual before projection. -/
def maskedRows {A B : Type} (test : A → Bool) (project : A → B) (rows : List A) : List B :=
  rows.filterMap fun row => if test row then some (project row) else none

theorem masked_rows_eq {A B : Type} (test : A → Bool) (project : A → B) (rows : List A) :
    maskedRows test project rows = (rows.filter test).map project := by
  unfold maskedRows
  induction rows with
  | nil => rfl
  | cons row rest ih => cases h : test row <;> simp [h, ih]

/-- The primary executor masks resolved winners using the actual clearance.
Unlike a page index, this mask needs no external coverage certificate.
The residual runs before projection and the lookahead stays outside the page. -/
theorem primary_masked_page (allows : Label → Bool) (residual : Version → Bool)
    (pick : Version → Cell) (rows : List (Winner Label Version)) (limit : Nat) :
    let candidate := fun row => (projectWinner allows row).isSome
    let direct := maskedRows residual pick (projectState allows (rows.filter candidate))
    let selected := (projectState allows rows).filter residual
    (direct.take limit, direct.drop limit) =
      ((selected.take limit).map pick, (selected.drop limit).map pick) := by
  dsimp only
  rw [mask_preserves_order allows (fun row => (projectWinner allows row).isSome) rows (by
    intro l v _ visible
    simp [projectWinner, project, visible]), masked_rows_eq]
  simp only [List.map_take, List.map_drop]

/-! Primary windows over resolved winners.
The key is the length-prefixed place followed by the id, represented here
by its three comparison components on the string fragment.
A continuation compares valid starts ascending in both directions. -/
namespace Primary

structure Position where
  place : String
  id : String
  start : Int
  deriving DecidableEq, BEq

def keyBefore (x y : Position) : Bool :=
  decide (x.place.utf8ByteSize < y.place.utf8ByteSize) ||
    (x.place.utf8ByteSize == y.place.utf8ByteSize &&
      (decide (x.place < y.place) || (x.place == y.place && decide (x.id < y.id))))

def before (descending : Bool) (x y : Position) : Bool :=
  (if descending then keyBefore y x else keyBefore x y) ||
    (x.place == y.place && x.id == y.id && decide (x.start < y.start))

def ordered {A : Type} (pos : A → Position) (descending : Bool)
    (afterKey : Option Position) (rows : List A) : List A :=
  let suffix := rows.filter fun row => afterKey.all fun bound => before descending bound (pos row)
  suffix.mergeSort fun x y => !(before descending (pos y) (pos x))

inductive Valid where
  | all
  | instant (time : Int)
  | overlaps (lo : Int) (hi : Option Int)

def Valid.admits (start : Int) (stop : Option Int) : Valid → Bool
  | .all => true
  | .instant t => decide (start ≤ t) && stop.all (fun endTime => decide (t < endTime))
  | .overlaps lo hi => hi.all (fun endTime => decide (start < endTime)) &&
      stop.all (fun endTime => decide (lo < endTime))

inductive Scalar where
  | number (value : Int)
  | binary (bytes : List Nat)
  | identifier (bytes : List Nat)
  | geometry (bytes : List Nat)
  deriving DecidableEq, BEq

inductive Test where
  | isNull
  | equal (rhs : Option Scalar)
  | oneOf (values : List (Option Scalar))
  | bytesPrefix (bytes : List Nat)
  | negate (inner : Test)
  | both (left right : Test)
  | either (left right : Test)

/-- A test decides `want` when its operands are known and it answers `want`. -/
def decides (known answer want : Bool) : Bool := known && (answer == want)

/-- Whether the test's truth is known to be `want` (Rust `typed::filter::Filter::decided`, and over a column batch
`typed::read::primary::eval_filter_buf`). A null operand decides neither value, and a row is selected at `true`. -/
def Test.decided (cell : Option Scalar) : Test → Bool → Bool
  | .isNull, want => decides true cell.isNone want
  | .equal rhs, want => decides (cell.isSome && rhs.isSome) (cell == rhs) want
  | .oneOf values, want =>
      decides (cell.isSome && (values.contains cell || !values.contains none)) (values.contains cell) want
  | .bytesPrefix bytes, want => decides cell.isSome (match cell with
    | some (.binary value) | some (.identifier value) => value.take bytes.length == bytes
    | _ => false) want
  | .negate inner, want => inner.decided cell (!want)
  | .both l r, want => if want then l.decided cell true && r.decided cell true else l.decided cell false || r.decided cell false
  | .either l r, want => if want then l.decided cell true || r.decided cell true else l.decided cell false && r.decided cell false

/-- The truth a pair of a known mark and an answer stands for. -/
def truthOf (known answer : Bool) : Query.Relational.Truth := if known then some answer else none

/-- The test's SQL truth, by the connectives of `Query.Relational`. -/
def Test.truth (cell : Option Scalar) : Test → Query.Relational.Truth
  | .isNull => truthOf true cell.isNone
  | .equal rhs => truthOf (cell.isSome && rhs.isSome) (cell == rhs)
  | .oneOf values => truthOf (cell.isSome && (values.contains cell || !values.contains none)) (values.contains cell)
  | .bytesPrefix bytes => truthOf cell.isSome (match cell with
    | some (.binary value) | some (.identifier value) => value.take bytes.length == bytes
    | _ => false)
  | .negate inner => Query.Relational.neg (inner.truth cell)
  | .both l r => Query.Relational.conj (l.truth cell) (r.truth cell)
  | .either l r => Query.Relational.disj (l.truth cell) (r.truth cell)

private theorem decides_truth : ∀ known answer want : Bool,
    (decides known answer want = true) ↔ truthOf known answer = some want := by
  decide

/-- Deciding a test for one value, without ever naming the unknown, is exactly SQL's three-valued evaluation. -/
theorem decided_iff_truth (cell : Option Scalar) (test : Test) :
    ∀ want : Bool, test.decided cell want = true ↔ test.truth cell = some want := by
  induction test with
  | isNull => exact fun want => decides_truth _ _ want
  | equal rhs => exact fun want => decides_truth _ _ want
  | oneOf values => exact fun want => decides_truth _ _ want
  | bytesPrefix bytes => exact fun want => decides_truth _ _ want
  | negate inner ih =>
    intro want
    show inner.decided cell (!want) = true ↔ Query.Relational.neg (inner.truth cell) = some want
    rw [ih]
    generalize inner.truth cell = truth
    revert want truth
    decide
  | both l r hl hr =>
    intro want
    show (if want then l.decided cell true && r.decided cell true
      else l.decided cell false || r.decided cell false) = true ↔
      Query.Relational.conj (l.truth cell) (r.truth cell) = some want
    cases want <;> simp only [ite_true, Bool.false_eq_true, ite_false, Bool.and_eq_true, Bool.or_eq_true, hl, hr] <;>
      generalize l.truth cell = left <;> generalize r.truth cell = right <;> revert left right <;> decide
  | either l r hl hr =>
    intro want
    show (if want then l.decided cell true || r.decided cell true
      else l.decided cell false && r.decided cell false) = true ↔
      Query.Relational.disj (l.truth cell) (r.truth cell) = some want
    cases want <;> simp only [ite_true, Bool.false_eq_true, ite_false, Bool.and_eq_true, Bool.or_eq_true, hl, hr] <;>
      generalize l.truth cell = left <;> generalize r.truth cell = right <;> revert left right <;> decide

/-- An empty unresolved prefix has no portable position and refuses.
A known successor or an unresolved tail resumes at the last output. -/
def finish {A : Type} (pos : A → Position) (limit : Nat) (more : Bool)
    (hits : List A) : Option (List A × Option Position) :=
  let page := hits.take limit
  if more || !(hits.drop limit).isEmpty then
    page.getLast?.map fun last => (page, some (pos last))
  else some (page, none)

/-- Physical evidence includes failed residuals through the first extra match. -/
def observed {A : Type} (test : A → Bool) : Nat → List A → List A
  | _, [] => []
  | n, x :: xs => x :: (if test x then
      match n with
      | 0 => []
      | k + 1 => observed test k xs
    else observed test n xs)

theorem observed_matches {A : Type} (test : A → Bool) (n : Nat) (rows : List A) :
    (observed test n rows).filter test = (rows.filter test).take (n + 1) := by
  induction rows generalizing n with
  | nil => simp [observed]
  | cons x xs ih =>
    cases h : test x with
    | false => simp [observed, h, ih]
    | true => cases n <;> simp [observed, h, ih]

def evidence {A : Type} (test : A → Bool) (limit : Nat) (more : Bool)
    (rows : List A) : Option (List A) :=
  if more && ((rows.filter test).drop limit).isEmpty then none
  else some (observed test limit rows)

theorem masked_window {A B : Type} (test : A → Bool) (pick : A → B)
    (pos : B → Position) (limit : Nat) (more : Bool) (rows : List A) :
    finish pos limit more (maskedRows test pick rows) =
      finish pos limit more ((rows.filter test).map pick) := by
  rw [masked_rows_eq]

/-- The ordered set of key nominations at a cut. Repeated page and live
occurrences cause one history lookup. Bounds pruning is allowed only with
a separate exclusion argument for the pages omitted before this merge. -/
def nominate {K : Type} [DecidableEq K] (le : K → K → Bool)
    (pages live : List (List K)) : List K :=
  ((pages ++ live).flatten.foldr (fun key keys => keys.insert key) ([] : List K)).mergeSort le

theorem nominated_iff {K : Type} [DecidableEq K] (le : K → K → Bool)
    (pages live : List (List K)) (key : K) :
    key ∈ nominate le pages live ↔
      (∃ page ∈ pages, key ∈ page) ∨ (∃ run ∈ live, key ∈ run) := by
  have membership (xs : List K) :
      key ∈ xs.foldr (fun k keys => keys.insert k) ([] : List K) ↔ key ∈ xs := by
    induction xs with
    | nil => rfl
    | cons x xs ih => simp only [List.foldr_cons, List.mem_insert_iff, List.mem_cons, ih]
  rw [nominate, List.mem_mergeSort, membership, List.flatten_append, List.mem_append,
    List.mem_flatten, List.mem_flatten]

/- A retained cut is a newest-first sequence of complete replacements.
H includes every valid slot, including deletes and purged positions.
The sequence is a proof device, not a second retained log. -/
section PointHistory
variable {K H : Type} [DecidableEq K]

def latest (key : K) : List (K × H) → Option H
  | [] => none
  | (k, h) :: rest => if k = key then some h else latest key rest

/-- Use the *new* double-width hash slot on both sides.
At a power of two, folding the upper half recovers the old narrow mask. -/
def route (half count slot : Nat) : Nat :=
  if slot < count then slot else slot - half

theorem split_route (half count slot : Nat) :
    route half (count + 1) slot =
      (if slot = count then count else route half count slot) ∧
    (slot = count → route half count slot = count - half) := by
  constructor
  · by_cases eq : slot = count
    · simp [route, eq]
    · by_cases lt : slot < count
      · have next : slot < count + 1 := by omega
        rw [route, ite_eq_left next, ite_eq_right eq, route, ite_eq_left lt]
      · have next : ¬ slot < count + 1 := by omega
        rw [route, ite_eq_right next, ite_eq_right eq, route, ite_eq_right lt]
  · intro eq
    simp [route, eq]

/-- At any directory width, filtering to the routed bucket preserves the
last replacement. Even a constant hash needs no collision assumption. -/
theorem bucket_latest (bucket : K → Nat) (key : K) (writes : List (K × H)) :
    latest key (writes.filter fun entry => decide (bucket entry.1 = bucket key)) =
      latest key writes := by
  induction writes with
  | nil => rfl
  | cons entry rest ih =>
    obtain ⟨k, h⟩ := entry
    by_cases same : k = key
    · subst k
      simp [latest]
    · by_cases collision : bucket k = bucket key <;> simp [latest, same, collision, ih]

theorem fetched_latest (fetch : K → H) (keys : List K) (key : K) (mem : key ∈ keys) :
    latest key (keys.map fun k => (k, fetch k)) = some (fetch key) := by
  induction keys with
  | nil => simp at mem
  | cons k rest ih =>
    by_cases same : k = key
    · subst k
      simp [latest]
    · have tail : key ∈ rest := (List.mem_cons.mp mem).resolve_left (Ne.symm same)
      simp [latest, same, ih tail]

/-- The outer option is lookup completion. A completed miss is some none.
Each caller position observes its own key and full history before resolution,
so mapping a mask, footprint, retained charge or aligned projection over the
result preserves duplicates and negative witnesses in their original order. -/
theorem batch_history (bucket : K → Nat) (le : K → K → Bool)
    (writes : List (K × H)) (calls : List K) :
    let probes := nominate le [calls] []
    let fetched := probes.map fun key =>
      (key, latest key (writes.filter fun entry => decide (bucket entry.1 = bucket key)))
    calls.map (fun key => (key, latest key fetched)) =
      calls.map (fun key => (key, some (latest key writes))) := by
  dsimp only
  apply List.map_congr_left
  intro key mem
  have selected : key ∈ nominate le [calls] [] :=
    (nominated_iff le [calls] [] key).mpr (.inl ⟨calls, by simp, mem⟩)
  rw [fetched_latest (fun k => latest k (writes.filter fun entry =>
    decide (bucket entry.1 = bucket k))) _ key selected, bucket_latest]

/-- A page has optional sealed bounds and rows in physical order.
Keep every matching occurrence, since a later tombstone or masked winner
can change the result even when an earlier page already supplied a put. -/
theorem page_occurrences (calls : List K) (key : K) (requested : key ∈ calls)
    (bounds : Option (K → Bool)) (rows : List (K × H))
    (sound : ∀ test, bounds = some test → ∀ row ∈ rows, test row.1 = true) :
    let read := bounds.all (fun test => calls.any test)
    (if read then rows else []).filter (fun row => decide (row.1 = key)) =
      rows.filter (fun row => decide (row.1 = key)) := by
  cases bounds with
  | none => rfl
  | some test =>
    by_cases hit : calls.any test = true
    · simp [hit]
    · have absent : ∀ row ∈ rows, row.1 ≠ key := by
        intro row member eq
        apply hit
        exact List.any_eq_true.mpr ⟨key, requested, eq ▸ sound test rfl row member⟩
      have empty : rows.filter (fun row => decide (row.1 = key)) = [] := by
        apply List.filter_eq_nil_iff.mpr
        intro row member kept
        exact absent row member (of_decide_eq_true kept)
      simp [hit, empty]

open RTDB.Read.VisibleWindow in
theorem point_at_cut {V Cell : Type} (bucket : K → Nat) (key : K)
    (writes : List (K × List (Version V))) (cut : Nat) (t : Int)
    (staged : Option (Option (Version V))) (visible : V → Bool) (pick : V → Option Cell) :
    let point := (latest key (writes.filter fun e => decide (bucket e.1 = bucket key))).getD []
    let ordered := (latest key writes).getD []
    primaryAt t staged visible pick (show_ (point.filter fun e => decide (e.at_ ≤ cut))) =
      primaryAt t staged visible pick ((history (V := V)).readCut Version.at_ cut ordered) := by
  dsimp only
  rw [bucket_latest]
  simpa using primary_at_closure cut t ((latest key writes).getD []) (fun _ => true)
    staged visible pick (by intros; rfl)

theorem collision_replacement_control :
    let writes : List (Nat × Option Nat) := [(1, none), (2, some 7), (1, some 8)]
    latest 1 writes = some none ∧ latest 2 writes = some (some 7) ∧
      latest 3 writes = none ∧ latest 1 writes.tail = some (some 8) := by decide

end PointHistory

/-- The source enumerates outstanding range openings, nomination work and
uncounted keys as none, contributing keys as some (possibly empty after
cursor selection). A range with no keys still needs its opening.
Faithful enumeration of physical work at the cut is a storage premise. -/
def scan {A : Type} : Nat → List (Option (List A)) →
    List (Option (List A)) × List (Option (List A))
  | 0, xs => ([], xs)
  | _ + 1, [] => ([], [])
  | n + 1, x :: xs =>
    let tail := scan (if x.isSome then n else n + 1) xs
    (x :: tail.1, tail.2)

theorem scan_partition {A : Type} (room : Nat) (source : List (Option (List A))) :
    (scan room source).1 ++ (scan room source).2 = source := by
  induction source generalizing room with
  | nil => cases room <;> simp [scan]
  | cons x xs ih => cases room <;> simp [scan, ih]

def window {A B : Type} (pos : B → Position) (test : A → Bool) (pick : A → B)
    (limit : Nat) (source : List (Option (List A))) :=
  let seek := scan (limit + 1) source
  let rows := (seek.1.filterMap id).flatten
  (finish pos limit (!seek.2.isEmpty) (maskedRows test pick rows),
    evidence test limit (!seek.2.isEmpty) rows)

theorem window_answer {A B : Type} (pos : B → Position) (test : A → Bool) (pick : A → B)
    (limit : Nat) (source : List (Option (List A))) :
    (window pos test pick limit source).1 =
      finish pos limit (!(scan (limit + 1) source).2.isEmpty)
        ((((scan (limit + 1) source).1.filterMap id).flatten.filter test).map pick) := by
  unfold window
  simp only [masked_rows_eq]

theorem drained_answer {A B : Type} (pos : B → Position) (test : A → Bool) (pick : A → B)
    (limit : Nat) (source : List (Option (List A))) (done : (scan (limit + 1) source).2 = []) :
    (window pos test pick limit source).1 =
      finish pos limit false (((source.filterMap id).flatten.filter test).map pick) := by
  have full := scan_partition (limit + 1) source
  rw [done, List.append_nil] at full
  simp [window_answer, done, full]

theorem terminal_drained {A B : Type} (pos : B → Position) (test : A → Bool) (pick : A → B)
    (limit : Nat) (source : List (Option (List A))) (page : List B)
    (terminal : (window pos test pick limit source).1 = some (page, none)) :
    (scan (limit + 1) source).2 = [] := by
  have continuing (hits : List B) : finish pos limit true hits ≠ some (page, none) := by
    cases h : (hits.take limit).getLast? <;> simp [finish, h]
  rw [window_answer] at terminal
  cases h : (scan (limit + 1) source).2 with
  | nil => rfl
  | cons x xs =>
    rw [h] at terminal
    exact False.elim (continuing _ terminal)

/-- The suffix includes both resolved lookahead and still unopened work.
It need not contain a match even when the producer must issue a cursor. -/
def matchesIn {A B : Type} (test : A → Bool) (pick : A → B)
    (work : List (Option (List A))) : List B :=
  (((work.filterMap id).flatten).filter test).map pick

theorem continuing_partition {A B : Type} (pos : B → Position) (test : A → Bool)
    (pick : A → B) (limit : Nat) (source : List (Option (List A)))
    (page : List B) (cursor : Position)
    (issued : (window pos test pick limit source).1 = some (page, some cursor)) :
    let seek := scan (limit + 1) source
    let extra := (matchesIn test pick seek.1).drop limit
    page.getLast?.map pos = some cursor ∧
    matchesIn test pick source = page ++ (extra ++ matchesIn test pick seek.2) ∧
    (extra ≠ [] ∨ seek.2 ≠ []) := by
  dsimp only
  let seek := scan (limit + 1) source
  have split : matchesIn test pick source =
      matchesIn test pick seek.1 ++ matchesIn test pick seek.2 := by
    conv => lhs; rw [← scan_partition (limit + 1) source]
    simp only [matchesIn, seek, List.filterMap_append, List.flatten_append,
      List.filter_append, List.map_append]
  rw [window_answer] at issued
  change finish pos limit (!seek.2.isEmpty) (matchesIn test pick seek.1) = _ at issued
  simp only [finish] at issued
  split at issued
  · rename_i pending
    cases last : ((matchesIn test pick seek.1).take limit).getLast? with
    | none => simp [last] at issued
    | some row =>
      simp only [last, Option.map_some, Option.some.injEq, Prod.mk.injEq] at issued
      obtain ⟨rfl, rfl⟩ := issued
      refine ⟨by rw [last]; rfl, ?_, ?_⟩
      · rw [split, ← List.append_assoc, List.take_append_drop]
      · by_cases h : seek.2 = []
        · left
          intro empty
          simp [h, show (matchesIn test pick seek.1).drop limit = [] from empty] at pending
        · exact Or.inr h
  · simp at issued

/-- The ordering premise is the storage comparator in both directions,
including ascending valid starts within a descending key traversal. -/
def strict {A : Type} (pos : A → Position) (desc : Bool) (x y : A) : Prop :=
  before desc (pos x) (pos y) = true ∧ before desc (pos y) (pos x) = false

theorem reopen_suffix {A : Type} (pos : A → Position) (desc : Bool)
    (page rest : List A) (cursor : Position)
    (orderedRows : (page ++ rest).Pairwise (strict pos desc))
    (issued : page.getLast?.map pos = some cursor) :
    (page ++ rest).filter (fun x => before desc cursor (pos x)) = rest := by
  cases last : page.getLast? with
  | none => simp [last] at issued
  | some row =>
    simp only [last, Option.map_some, Option.some.injEq] at issued
    subst cursor
    obtain ⟨earlier, rfl⟩ := List.getLast?_eq_some_iff.mp last
    have parts := List.pairwise_append.mp orderedRows
    have previous := (List.pairwise_append.mp parts.1).2.2
    have gone : earlier.filter (fun x => before desc (pos row) (pos x)) = [] := by
      apply List.filter_eq_nil_iff.mpr
      intro x hx kept
      have excluded := (previous x hx row (by simp)).2
      simp [excluded] at kept
    have kept : rest.filter (fun x => before desc (pos row) (pos x)) = rest := by
      apply List.filter_eq_self.mpr
      intro x hx
      exact (parts.2.2 row (by simp) x hx).1
    have self : before desc (pos row) (pos row) = false := by
      cases desc <;> simp [before, keyBefore]
    simp [List.filter_append, gone, kept, self]

/-- Staged additions strictly beyond the last settled storage key cannot
enter this bounded merge. Equal keys, including later slices, stay in scope. -/
def stage (descending : Bool) (last : Position) (kept : List Position) (x : Position) :=
  if (if descending then keyBefore x last else keyBefore last x) then kept else x :: kept

theorem omit_staged_tail (descending : Bool) (last : Position) (kept : List Position)
    (first : Position) (rest : List Position)
    (outside : ∀ x ∈ first :: rest, (if descending then keyBefore x last else keyBefore last x) = true) :
    (first :: rest).foldl (stage descending last) kept = kept := by
  let rank := fun x => if (if descending then keyBefore x last else keyBefore last x) then 1 else 0
  apply Logkeeper.Fold.machine_omit_after (stage descending last) kept rank first rest 0
  · simp only [rank, ite_eq_left (outside first (by simp)), Nat.zero_lt_one]
  · intro x hx
    simp only [rank, ite_eq_left (outside first (by simp)), ite_eq_left (outside x (by simp [hx])), Nat.le_refl]
  · intro x hx
    by_cases h : (if descending then keyBefore x last else keyBefore last x) = true
    · exact ite_eq_left h
    · simp only [rank, ite_eq_right h, Nat.lt_irrefl] at hx

theorem sparse_end_control :
    let a : Position := ⟨"p", "a", 1⟩
    let z : Position := ⟨"p", "z", 9⟩
    let test := fun x : Position => decide (5 ≤ x.start)
    let seen := [none, some [a], some []]
    (window id test id 1 seen).1 = some ([], none) ∧
    (window id test id 1 (seen ++ [none])).1 = none ∧
    (window id test id 1 (seen ++ [some [z]])).1 = none ∧
    finish id 1 false ([a, z].filter test) = some ([z], none) := by decide

theorem same_answer_different_evidence :
    let a : Position := ⟨"p", "a", 5⟩
    let b : Position := ⟨"p", "a", 9⟩
    let test := fun x : Position => decide (5 ≤ x.start)
    let primary : List Position := [⟨"p", "a", 1⟩, a, b]
    let indexed := [a, b]
    (window id test id 1 [some primary]).1 = (window id test id 1 [some indexed]).1 ∧
      (window id test id 1 [some primary]).2 ≠ (window id test id 1 [some indexed]).2 := by decide

theorem resume_control :
    let a : Position := ⟨"p", "k", 5⟩
    let b : Position := ⟨"p", "k", 9⟩
    before true a b = true ∧ before true b a = false ∧
    finish id 1 true [a] = some ([a], some a) ∧
    evidence (fun _ => true) 1 true [a] = none ∧
    finish id 1 true ([] : List Position) = none ∧ finish id 1 false ([] : List Position) = some ([], none) := by decide

example : Test.decided none (.negate (.equal none)) true = false ∧
    Test.decided none (.negate (.equal (some (.number 1)))) true = false ∧
    Test.decided none (.negate .isNull) true = false ∧
    Test.decided (some (.number 1)) (.negate (.oneOf [none])) true = false ∧
    Test.decided (some (.geometry [1, 2])) (.bytesPrefix [1]) true = false ∧
    Test.decided (some (.identifier [1, 2])) (.bytesPrefix [1]) true = true ∧
    Valid.admits 4 (some 9) (.instant 9) = false := by decide

end Primary

#print axioms Primary.decided_iff_truth
#print axioms Primary.observed_matches
#print axioms Primary.nominated_iff
#print axioms Primary.split_route
#print axioms Primary.bucket_latest
#print axioms Primary.fetched_latest
#print axioms Primary.batch_history
#print axioms Primary.page_occurrences
#print axioms Primary.point_at_cut
#print axioms Primary.collision_replacement_control
#print axioms Primary.continuing_partition
#print axioms Primary.reopen_suffix
#print axioms Primary.scan_partition
#print axioms Primary.window_answer
#print axioms Primary.drained_answer
#print axioms Primary.terminal_drained
#print axioms Primary.omit_staged_tail
#print axioms Primary.sparse_end_control
#print axioms Primary.same_answer_different_evidence
#print axioms Primary.resume_control

theorem incomplete_mask_loses_winner :
    let rows : List (Winner Nat Nat) := [.put 1 7, .put 1 8]
    projectState (· == 1) (rows.filter (fun row => decide (row = .put 1 8))) ≠ projectState (· == 1) rows := by decide

theorem matching_mask_cannot_grant :
    let rows : List (Winner Nat Nat) := [.put 2 7]
    projectState (· == 1) (rows.filter (fun _ => true)) ≠ [7] := by decide

#print axioms primary_masked_page
#print axioms mask_preserves_order
#print axioms mask_preserves_page
#print axioms incomplete_mask_loses_winner
#print axioms matching_mask_cannot_grant

#print axioms hidden_winner_projects_to_absence
#print axioms hidden_payload_noninterference
#print axioms hidden_image_wakes_nobody
#print axioms transitions_ignore_stutter
#print axioms project_history_ignores_hidden_steps
#print axioms hidden_winner_closes_visible_row
#print axioms label_noninterference
#print axioms hidden_decision_refuses_before_filter
#print axioms filter_first_discloses_hidden_bit
#print axioms hidden_erasure_projects_to_absence
#print axioms hidden_erasure_preserves_admitted_observations
#print axioms projected_batch_count_splits_at_flush
#print axioms hidden_batch_preserves_projected_count
#print axioms projected_coordinates_preserved_across_hidden_interval

end RTDB.Read.Visibility
