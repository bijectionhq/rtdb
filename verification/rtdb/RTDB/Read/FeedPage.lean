import RTDB.Read.Changes
import RTDB.Read.KeyLog
import RTDB.Read.WholeAnswer

set_option autoImplicit false

/-!
# RTDB.Read.FeedPage

The change feed RTDB serves is `Read.Changes.changes`.

`Changes.changes` reads a dense log: one slot for each position from the trimmed one to the head. RTDB keeps no such
log. A served page selects deliveries from the row histories by their version, and pages may end inside a commit.
`slots` lays the deliveries out by version, so a version that wrote nothing here is an empty slot. That holds for a
control record, for a version of another shard and for one that a restore undid. The log then has every slot by
construction (`slots_length`), and its positions are versions, never the physical positions of a segment.

* `a_served_page_is_changes`: `changes` over the slots answers the visible deliveries after the cursor through the
  page's end, grouped by version.
* `a_feed_is_changes`: the pages of one cursor, wherever they end between two whole versions, give those same
  deliveries, once and in order.
* `a_page_gives_each_stored_version`: a page gathered row by row is the stored versions of all its rows that lie in the
  page, each once.
  `FeedLog` says that these versions are the puts and deletes of the log.
* `an_expired_cursor_is_the_models`: the rule by which every feed refuses a cursor is that of `admitWindow`.
* `a_time_floor_is_crossed_once`: along the batches of a log, times do not fall, so the cursors older than the time floor
  are those below the first version that reaches it.
* `an_undone_version_is_on_no_page`: the ends that `restore_step` leaves keep every undone version out.

`charge`, `owed`, `within`, `clear` and `expired` are the rules of `rtdb_changes::changes::delivery`, linked by the area `feed_delivery`.

What the feed may give beyond `changes`: a change whose image was erased reaches a reader of the whole table as the
address of its receipt, without the row. `without_withholding` elides it. So `shows` is false of such a delivery where
the model's answer is compared, and a mirror that ignores erased addresses holds the model's answer.
-/

namespace RTDB.Read.FeedPage

open RTDB.Read.Changes RTDB.Read.WholeAnswer

/-- A delivery at `at_` lies after the cursor. `past` compares it with the delivery the cursor names, if any. -/
def owed (at_ after : Nat) (past : Option Bool) : Prop := after < at_ ∨ (at_ = after ∧ past = some true)

inductive KeyMode where
  | bare
  | split
  | refuse

/-- Only redacted addresses and schema events can omit the encoded row key. -/
def eventKey (redacted schema empty : Bool) : KeyMode :=
  if redacted then
    if empty then .bare else .refuse
  else if schema && empty then .bare else .split

theorem redacted_address_carries_no_key (schema empty : Bool)
    (accepted : eventKey true schema empty ≠ .refuse) : empty = true := by
  cases empty <;> simp [eventKey] at *

/-- Erasing a single row differs from erasing a range, whose start can be empty. -/
def eventEvidence (table pointErase : Bool) (idBytes : Nat) (transition replacement naming : Bool) : Prop :=
  table = true ∧ (pointErase = false ∨ 0 < idBytes) ∧
    transition = true ∧ replacement = true ∧ naming = true

/-- Each selected range states exactly the whole-commit prefix of this page. -/
def rangeAgrees (marked complete : Nat) : Prop := marked = complete

theorem point_erase_names_row {table transition replacement naming : Bool} {idBytes : Nat}
    (h : eventEvidence table true idBytes transition replacement naming) :
    table = true ∧ 0 < idBytes := by
  exact ⟨h.1, h.2.1.resolve_left (by decide)⟩

theorem partial_range_excludes_endpoint {marked complete through : Nat}
    (h : rangeAgrees marked complete) (partialEnd : complete < through) : marked < through := by
  unfold rangeAgrees at h
  exact h.symm ▸ partialEnd

/-- Key order restarts at each group, while the cursor is exclusive across the page. -/
def receiptAdmitted (afterCursor backwards : Bool) : Prop :=
  afterCursor = true ∧ backwards = false

theorem receipt_after_cursor (position after : Nat) (past : Option Bool)
    (due : Bool) (cursor : due = true ↔ owed position after past) (key prior : Nat) :
    receiptAdmitted due (decide (key < prior)) ↔
      (after < position ∨ (position = after ∧ past = some true)) ∧ prior ≤ key := by
  simp [receiptAdmitted, cursor, owed]

/-- The caller resolves the page maximum before this fold. A repeated
fragment of one delivery never consumes a second slot, even at capacity. -/
def charge (used limit : Nat) (fragment accepted : Bool) (next : Nat) : Prop :=
  if fragment then accepted = true ∧ next = used
  else if used < limit then accepted = true ∧ next = used + 1
  else accepted = false ∧ next = used

theorem charged_prefix {used limit next : Nat} {fragment accepted : Bool}
    (funded : used ≤ limit) (step : charge used limit fragment accepted next) :
    next ≤ limit ∧ (next = used + 1 ↔ accepted = true ∧ fragment = false) ∧
      (accepted = false → next = used ∧ used = limit) := by
  cases fragment <;> cases accepted <;> by_cases room : used < limit <;>
    simp [charge, room] at step ⊢ <;> omega

def nativeFits (used limit groups cap bytes ceiling hard : Nat) : Prop :=
  used < limit ∧ groups ≤ cap ∧ (used = 0 ∨ bytes ≤ ceiling) ∧ bytes ≤ hard

theorem first_native_delivery {limit groups cap bytes ceiling hard : Nat}
    (room : 0 < limit) (allowed : groups ≤ cap) :
    nativeFits 0 limit groups cap bytes ceiling hard ↔ bytes ≤ hard := by
  simp [nativeFits, room, allowed]

def wireFits (deliveries limit bytes ceiling : Nat) : Prop :=
  deliveries ≤ limit ∧ (deliveries = 1 ∨ bytes ≤ ceiling)

theorem native_reservation_funds_wire_count {used limit groups cap bytes ceiling hard : Nat}
    (fits : nativeFits used limit groups cap bytes ceiling hard) :
    charge used limit false true (used + 1) ∧ wireFits (used + 1) limit bytes ceiling := by
  refine ⟨by simp [charge, fits.1], Nat.succ_le_of_lt fits.1, ?_⟩
  rcases fits.2.2.1 with first | small
  · exact Or.inl (by simp [first])
  · exact Or.inr small

theorem oversized_wire_page_is_one_delivery {deliveries limit bytes ceiling : Nat}
    (fits : wireFits deliveries limit bytes ceiling) (over : ceiling < bytes) :
    deliveries = 1 :=
  fits.2.resolve_right (Nat.not_le_of_lt over)

/-- A source ending exactly on the inclusive bound still owes its partial commit. -/
def needsDrain (through : Nat) (inside : Bool) (upper : Nat) : Prop :=
  inside = true ∧ through ≤ upper

def shortens (current : Option Nat) (offered : Nat) : Prop :=
  match current with
  | none => True
  | some known => offered < known

def wouldTruncate (kept limit : Nat) : Prop := limit ≤ kept

namespace Assembly

def pageSelection {α : Type} (requested : α) (literal : Option α) : α :=
  literal.getD requested

/-- Reducing a union to literal places preserves the selected rows whenever the reduction is exact. -/
theorem page_selection_exact {α β : Type} (requested : α) (literal : Option α) (rows : α → β)
    (exactRows : ∀ reduced, literal = some reduced → rows reduced = rows requested) :
    rows (pageSelection requested literal) = rows requested := by
  cases literal with
  | none => rfl
  | some reduced => exact exactRows reduced rfl

def schemaFirst (schema schemaIndex key keyIndex : Nat) : Prop :=
  schema < key ∨ (schema = key ∧ schemaIndex < keyIndex)

theorem keyed_first (schema schemaIndex key keyIndex : Nat) :
    ¬ schemaFirst schema schemaIndex key keyIndex ↔
      key < schema ∨ (key = schema ∧ keyIndex ≤ schemaIndex) := by
  unfold schemaFirst
  omega

def resumeSkip (commit after ordinal : Nat) : Nat :=
  if commit = after then ordinal else 0

theorem resume_owed {commit after : Nat} (window : after ≤ commit) (ordinal index : Nat) :
    resumeSkip commit after ordinal ≤ index ↔
      owed commit after (some (decide (ordinal ≤ index))) := by
  by_cases same : commit = after <;> simp [resumeSkip, owed, same] <;> omega

/-- An embedded page can offer a transition at a fresh commit, never in the
suffix of the commit whose first events the cursor already consumed. -/
theorem transition_after_resume (commit after ordinal : Nat) :
    resumeSkip commit after ordinal = 0 ↔ ordinal = 0 ∨ commit ≠ after := by
  by_cases same : commit = after <;> simp [resumeSkip, same]

def sameGroup (previous : Option Nat) (incoming : Nat) : Prop :=
  previous = some incoming

def openWindow (after through head count : Nat) : Prop :=
  after ≤ through ∧ through ≤ head ∧ 0 < count

def restoreHere (cap after marker head : Nat) : Prop :=
  cap ≤ after ∧ after < marker ∧ marker ≤ head

def witnessEnd (after invalidated upper : Nat) : Nat :=
  max after (min invalidated upper)

/-- Invalidation before the opening is quiet.
The positions after the cursor in the common prefix must be covered by both bounds. -/
theorem witness_prefix {after upper head count : Nat} (opened : openWindow after upper head count)
    (invalidated p : Nat) (later : after < p) :
    openWindow after (witnessEnd after invalidated upper) head count ∧
      (p ≤ witnessEnd after invalidated upper ↔ p ≤ invalidated ∧ p ≤ upper) := by
  unfold openWindow at opened ⊢
  simp only [witnessEnd, Nat.min_def, Nat.max_def] <;> grind

/-- Destinations are the complete scoped union. A resolved empty union
must never be interpreted as the literal predicate with no place filter.
`none` means that no membership resolution was needed. -/
def rowObligation (positioned : Bool) (destinations : Option (List Nat)) : Prop :=
  positioned = true ∧ destinations ≠ some []

/-- The issued bit says that capture produced a row selection, not
that this page happened to contain a matching row. -/
def capturedRows (positioned : Bool) (destinations : Option (List Nat)) : Bool :=
  positioned && decide (destinations ≠ some [])

theorem captured_rows_exact (positioned : Bool) (destinations : Option (List Nat)) :
    capturedRows positioned destinations = true ↔
      rowObligation positioned destinations := by
  cases positioned <;> simp [capturedRows, rowObligation]

theorem resolution_distinguishes_empty (place : Nat) (more : List Nat) :
    rowObligation true none ∧
    ¬ rowObligation true (some []) ∧
    rowObligation true (some (place :: more)) ∧
    ¬ rowObligation false (some (place :: more)) := by
  simp [rowObligation]

/-- Passing the inclusive bound and finishing its commit are both
necessary. A fragment of a later commit does not hold up an older notice. -/
def toldThrough (position : Nat) (inside : Bool) (observed : Nat) : Prop :=
  observed ≤ position ∧ ¬ needsDrain position inside observed

/-- A page stopped by the next delivery can release its last commit only across a group boundary. -/
theorem stopped_prefix (last incoming : Nat) :
    toldThrough last (decide (last = incoming)) last ↔ ¬ sameGroup (some last) incoming := by
  simp [toldThrough, needsDrain, sameGroup]

/-- At an embedded page boundary, the first omitted delivery can start a fresh transition
exactly when the previous page completed its last commit. -/
theorem stopped_transition (last incoming ordinal : Nat) (positive : ordinal ≠ 0) :
    toldThrough last (decide (last = incoming)) last ↔ resumeSkip incoming last ordinal = 0 := by
  rw [stopped_prefix, transition_after_resume]
  simp [sameGroup, positive, eq_comm]

/-- Test the worst remaining event at each version. At the current
version it can still lie beyond the cursor exactly for a partial group. -/
theorem told_iff_no_delivery_owed (position observed : Nat) (inside : Bool) :
    toldThrough position inside observed ↔
      ∀ commit ≤ observed, ¬ owed commit position (some inside) := by
  constructor
  · intro done commit bound
    cases inside <;> simp [toldThrough, needsDrain, owed] at done ⊢ <;> omega
  · intro clear
    have last := clear observed (Nat.le_refl observed)
    cases inside <;> simp [toldThrough, needsDrain, owed] at last ⊢ <;> omega

/-- A receipt can advance the event ordinal repeatedly without advancing
the complete prefix. With a row obligation only the last fragment releases
the notice at this version. -/
theorem invalidating_group (position observed : Nat) :
    ¬ toldThrough observed true observed ∧
    toldThrough observed false observed ∧
    (toldThrough position true observed ↔ observed < position) := by
  simp [toldThrough, needsDrain] <;> omega

def cursorCovers (cursor : Option (Nat × Bool)) (observed : Nat) : Prop :=
  match cursor with
  | none => False
  | some (position, inside) => toldThrough position inside observed

/-- Admission at the consumer, given the authenticated server's projection
of the witness. Missing evidence is distinct from a negative assertion. -/
def admitInvalidation (sameDatabase timed : Bool) (since observed : Option Nat)
    (drains : Option Bool) (cursor : Option (Nat × Bool)) : Prop :=
  match since, observed, drains with
  | some first, some at_, some rows =>
      sameDatabase = true ∧ first ≤ at_ ∧ (at_ = 0 ∨ timed = true) ∧
        (rows = false ∨ cursorCovers cursor at_)
  | _, _, _ => False

/-- The notice is meaningful only for the registered interest. The
server's attestation is an explicit premise, never inferred from an
empty page or from the client's position. -/
theorem admission_exact (sameDatabase timed positioned rows : Bool)
    (destinations : Option (List Nat)) (first observed : Nat) (cursor : Option (Nat × Bool))
    (issued : rows = true ↔ rowObligation positioned destinations) :
    admitInvalidation sameDatabase timed (some first) (some observed) (some rows) cursor ↔
      sameDatabase = true ∧ first ≤ observed ∧ (observed = 0 ∨ timed = true) ∧
        (rowObligation positioned destinations → cursorCovers cursor observed) := by
  rw [← issued]
  cases rows <;> simp [admitInvalidation]

/-- For an issued notice with a matching registration, a positive
obligation requires the absence of even a possible undelivered fragment.
This includes the commit that caused the invalidation. -/
theorem posted_notice (positioned inside : Bool) (destinations : Option (List Nat))
    (first observed position : Nat) (registered : first ≤ observed) :
    admitInvalidation true true (some first) (some observed)
      (some (capturedRows positioned destinations)) (some (position, inside)) ↔
      (rowObligation positioned destinations →
        ∀ commit ≤ observed, ¬ owed commit position (some inside)) := by
  rw [admission_exact true true positioned
    (capturedRows positioned destinations) destinations first observed
    (some (position, inside)) (captured_rows_exact positioned destinations)]
  simp [registered, cursorCovers, told_iff_no_delivery_owed]

theorem notice_requires_evidence (since observed : Nat) (cursor : Option (Nat × Bool)) :
    ¬ admitInvalidation true true none (some observed) (some false) cursor ∧
    ¬ admitInvalidation true true (some since) none (some false) cursor ∧
    ¬ admitInvalidation true true (some since) (some observed) none cursor ∧
    ¬ admitInvalidation true true (some since) (some observed) (some true) none ∧
    ¬ admitInvalidation false true (some since) (some observed) (some false) cursor ∧
    ¬ admitInvalidation true false (some since) (some (observed + 1)) (some false) cursor := by
  simp [admitInvalidation, cursorCovers]

/-- The row-free case needs no cursor. A cursor in the very same group
cannot discharge a positive obligation, even if it is the last page seen. -/
theorem same_group_notice (at_ : Nat) :
    admitInvalidation true true (some at_) (some at_) (some false) none ∧
    ¬ admitInvalidation true true (some at_) (some at_) (some true) (some (at_, true)) ∧
    admitInvalidation true true (some at_) (some at_) (some true) (some (at_, false)) := by
  simp [admitInvalidation, cursorCovers, toldThrough, needsDrain]

/-- A native ordinal or a wire writer-key / interest pair is relative to
the commit. Every nonempty run of one identity is one delivery. -/
abbrev Identity := Nat × Nat × Nat

def census : Option Identity → List Identity → Nat
  | _, [] => 0
  | prior, key :: rest =>
    (if prior = some key then 0 else 1) + census (some key) rest

/-- Use the very test that supplies the fragment bit to the page fold. -/
def accepted : Option Identity → List Identity → Nat → Nat → Nat → Prop
  | _, [], used, _, finalCount => used = finalCount
  | prior, key :: rest, used, limit, finalCount =>
    ∃ next, charge used limit (decide (prior = some key)) true next ∧
      accepted (some key) rest next limit finalCount

theorem charged_census {prior : Option Identity} {entries : List Identity}
    {used limit finalCount : Nat} (room : used ≤ limit)
    (page : accepted prior entries used limit finalCount) :
    finalCount = used + census prior entries ∧ finalCount ≤ limit := by
  induction entries generalizing prior used with
  | nil =>
    change used = finalCount at page
    subst finalCount
    exact ⟨rfl, room⟩
  | cons key rest ih =>
    rw [accepted] at page
    obtain ⟨next, step, suffix⟩ := page
    obtain ⟨funded, _, _⟩ := charged_prefix room step
    obtain ⟨count, fits⟩ := ih funded suffix
    refine ⟨?_, fits⟩
    by_cases same : prior = some key <;> by_cases capacity : used < limit <;>
      simp [census, charge, same, capacity] at step ⊢ <;> omega

/-- A page split between receipts preserves the census, even for an
arbitrary split through a repeated run when the seam key is carried. -/
def lastKey : Option Identity → List Identity → Option Identity
  | prior, [] => prior
  | _, key :: rest => lastKey (some key) rest

theorem census_append (prior : Option Identity) (left right : List Identity) :
    census prior (left ++ right) = census prior left + census (lastKey prior left) right := by
  induction left generalizing prior with
  | nil => simp [census, lastKey]
  | cons key rest ih => simp [census, lastKey, ih, Nat.add_assoc]

/-- Every unfinished source must be drained or lie strictly beyond the
requested window. The intersection includes sources with no matches. -/
theorem source_complete (position upper : Nat) (inside : Bool)
    (done : ¬ needsDrain position inside upper) :
    min position upper ≤ upper ∧ (inside = true → min position upper < position) := by
  constructor
  · exact Nat.min_le_right _ _
  · intro partialGroup
    have later : upper < position := Nat.lt_of_not_ge (fun within => done ⟨partialGroup, within⟩)
    exact Nat.lt_of_le_of_lt (Nat.min_le_right _ _) later

def intersectSource (current offered : Nat) : Nat :=
  if offered < current then offered else current

def rangeUnion (prior offered : Nat) (sameEnd : Bool) : Option Nat :=
  if sameEnd then some (max prior offered) else none

/-- Two pages for one registration and start key contribute a union only for an unchanged range.
The common delivery prefix still caps every claim after that union. -/
theorem range_coverage {prior offered joined : Nat} {sameEnd : Bool}
    (combined : rangeUnion prior offered sameEnd = some joined) (stop p : Nat) :
    sameEnd = true ∧
      (p ≤ intersectSource joined stop ↔ p ≤ stop ∧ (p ≤ prior ∨ p ≤ offered)) := by
  cases sameEnd <;> simp [rangeUnion] at combined
  subst joined
  simp only [intersectSource, Nat.max_def] <;> grind

def coverageEnd (through : Nat) (omitted : Option Nat) (last : Nat) : Nat :=
  match omitted with
  | none => through
  | some stop => if stop ≤ through then last else through

/-- A source that ends before the first omitted group still contributes its quiet suffix. -/
theorem quiet_suffix {last through : Nat} (prior : last < through) (stop : Nat) :
    coverageEnd through (some stop) last = through ↔ through < stop := by
  simp only [coverageEnd]
  split <;> omega

theorem source_intersection (sources : List Nat) (opened p : Nat) :
    p ≤ sources.foldl intersectSource opened ↔ p ≤ opened ∧ ∀ s ∈ sources, p ≤ s := by
  induction sources generalizing opened with
  | nil => simp
  | cons source rest ih =>
    simp only [List.foldl_cons, ih, List.forall_mem_cons]
    have bound : p ≤ intersectSource opened source ↔ p ≤ opened ∧ p ≤ source := by
      unfold intersectSource
      split <;> omega
    rw [bound, and_assoc]

/-- An embedded stream serves registration replies before looking for a page. -/
def pageDue (queued : Bool) (count : Nat) : Prop := queued = false ∧ 0 < count

theorem page_due_iff {α β : Type} (replies : List α) (selections : List β) :
    pageDue (!replies.isEmpty) selections.length ↔ replies = [] ∧ selections ≠ [] := by
  cases replies <;> cases selections <;> simp [pageDue]

/-- At a whole-commit cursor the last complete commit is included. -/
def coveredCommit (commit through : Nat) : Prop := commit ≤ through

/-- A late, quiet selection still limits every earlier selection's buffered commits. -/
theorem shared_commit (sources : List Nat) (opened commit : Nat) :
    coveredCommit commit (sources.foldl intersectSource opened) ↔
      coveredCommit commit opened ∧ ∀ s ∈ sources, coveredCommit commit s :=
  source_intersection sources opened commit

/-- Each admitted page gives the pieces to append and the number now
belonging to complete commits. Only the unfinished suffix carries over. -/
def assemble {α : Type} (held : List α) : List (List α × Nat) → List α × List α
  | [] => ([], held)
  | (page, emit) :: rest =>
    let combined := held ++ page
    let later := assemble (combined.drop emit) rest
    (combined.take emit ++ later.1, later.2)

/-- The seam never loses, duplicates or reorders a piece. The caller
must still identify complete cuts in the concrete receipt stream. -/
theorem assembled_prefix {α : Type} (held : List α) (pages : List (List α × Nat)) :
    (assemble held pages).1 ++ (assemble held pages).2 = held ++ (pages.map Prod.fst).flatten := by
  induction pages generalizing held with
  | nil => simp [assemble]
  | cons step rest ih =>
    rcases step with ⟨page, emit⟩
    simp only [assemble, List.append_assoc, ih, List.map_cons, List.flatten_cons]
    rw [← List.append_assoc, List.take_append_drop, List.append_assoc]

#print axioms charged_census
#print axioms census_append
#print axioms source_complete
#print axioms source_intersection
#print axioms assembled_prefix

end Assembly

def movesOn (after through : Nat) (inside same : Bool) : Prop :=
  through ≠ after ∨ (inside = true ∧ same = false)

theorem same_commit_progress (version : Nat) (inside same : Bool) :
    movesOn version version inside same ↔ inside = true ∧ same = false := by
  simp [movesOn]

/-- A scan reads the version, before its receipt is known. -/
def within (at_ after through : Nat) (resumes : Bool) : Prop :=
  (after < at_ ∨ (resumes = true ∧ at_ = after)) ∧ at_ ≤ through

/-- Retention is raw. A scoped cursor resumes between whole projected groups. -/
def scopedWindow (raw floor projected after upper : Nat) : Prop :=
  floor < raw ∧ within projected after upper false

inductive ScopedErase where
  | later
  | stop (batch : Nat)
  | expired

def eraseAt (raw projected upper : Nat) (descending : Bool) : ScopedErase :=
  if projected ≤ upper then
    if descending then .expired else .stop raw
  else .later

theorem a_scoped_page_cannot_pass_an_erase_in_its_window {raw floor projected after upper : Nat}
    (inside : scopedWindow raw floor projected after upper) :
    eraseAt raw projected upper true = .expired ∧ eraseAt raw projected upper false = .stop raw := by
  simp [eraseAt, inside.2.2]

/-- A drop starts a new generation. Later definitions retain its stamp. -/
def splitsGeneration (after : Nat) (inside : Bool) (at_ generation through : Nat) : Prop :=
  generation = at_ ∧ (if inside then after else after + 1) < at_ ∧ at_ ≤ through

theorem a_generation_split_separates_two_versions (after : Nat) (inside : Bool) (at_ generation through : Nat) :
    splitsGeneration after inside at_ generation through ↔
      generation = at_ ∧ within at_ after through inside ∧
      ∃ earlier, within earlier after through inside ∧ earlier < at_ := by
  constructor
  · rintro ⟨stamp, later, ends⟩
    refine ⟨stamp, ?_, (if inside then after else after + 1), ?_, later⟩ <;>
      cases inside <;> simp [within] at later ⊢ <;> omega
  · rintro ⟨stamp, ⟨_, ends⟩, earlier, ⟨first, _⟩, later⟩
    refine ⟨stamp, ?_, ends⟩
    cases inside <;> simp at first ⊢ <;> omega

/-- Agreement is recorded only for definitions showing the same rows. -/
def schemaTouch : Option Bool → Prop
  | some true => False
  | _ => True

def knownWithoutDefinition (dropped : Option Bool) : Prop :=
  dropped = some true

theorem only_a_recorded_drop_can_lack_a_definition (dropped : Option Bool)
    (known : knownWithoutDefinition dropped) : dropped ≠ none ∧ dropped ≠ some false := by
  change dropped = some true at known
  simp [known]

#print axioms only_a_recorded_drop_can_lack_a_definition

/-- Two declarations agree on the generation that owns the rows, its drop state and visibility. -/
def sameDeclaration (prior current : Option (Nat × Bool)) (sameVisibility : Bool) : Prop :=
  match prior, current with
  | none, none => True
  | some old, some fresh => old = fresh ∧ sameVisibility = true
  | _, _ => False

theorem a_recreation_is_announced {old fresh : Nat} (different : old ≠ fresh)
    (dropped gone sameVisibility : Bool) :
    ¬ sameDeclaration (some (old, dropped)) (some (fresh, gone)) sameVisibility := by
  simp [sameDeclaration, different]

theorem suppressing_a_schema_event_requires_agreement (agreement : Option Bool) :
    ¬ schemaTouch agreement ↔ agreement = some true := by
  cases agreement with
  | none => simp [schemaTouch]
  | some same => cases same <;> simp [schemaTouch]

/-- The scan skips no version that is owed. -/
theorem owed_is_within {at_ after through : Nat} {past : Option Bool} (lies : owed at_ after past)
    (ends : at_ ≤ through) : within at_ after through past.isSome := by
  refine ⟨?_, ends⟩
  rcases lies with later | ⟨same, rest⟩
  · exact Or.inl later
  · exact Or.inr ⟨by rw [rest]; rfl, same⟩

/-- One page gives each stored version of its rows once, in the order of the feed.
`histories` holds the versions of each selected row. The scan of one row keeps what the window, the cursor and the
frontier of the page keep, and makes one delivery of each (`gathered`, `project_row_touches`). `whole` is every stored
version in the order of the feed. The order is strict because two versions never share a version and a receipt. -/
theorem a_page_gives_each_stored_version {D : Type} {earlier : D → D → Prop} (strict : ∀ a b, earlier a b → ¬ earlier b a)
    {histories : List (List D)} {whole served : List D} {window owes ends reaches : D → Bool}
    (wide : ∀ d, owes d = true → ends d = true → window d = true) (narrow : ∀ d, window d = true → ends d = true)
    (sorted : whole.Pairwise earlier) (stored : ∀ d, d ∈ whole ↔ ∃ h, h ∈ histories ∧ d ∈ h)
    (ordered : served.Pairwise earlier)
    (gathered : ∀ d, d ∈ served ↔ ∃ h, h ∈ histories ∧ d ∈ ((h.filter window).filter owes).filter reaches) :
    served = whole.filter fun d => (owes d && ends d) && reaches d := by
  refine RTDB.Read.KeyLog.sorted_same strict served _ ordered (sorted.filter _) fun d => ?_
  rw [gathered d, List.mem_filter]
  constructor
  · intro ⟨h, member, taken⟩
    simp only [List.mem_filter] at taken
    obtain ⟨⟨⟨inside, scanned⟩, lies⟩, reached⟩ := taken
    exact ⟨(stored d).mpr ⟨h, member, inside⟩, by simp [lies, narrow d scanned, reached]⟩
  · intro ⟨member, taken⟩
    obtain ⟨h, held, inside⟩ := (stored d).mp member
    simp only [Bool.and_eq_true] at taken
    obtain ⟨⟨lies, ended⟩, reached⟩ := taken
    refine ⟨h, held, ?_⟩
    simp only [List.mem_filter]
    exact ⟨⟨⟨inside, wide d lies ended⟩, lies⟩, reached⟩

/-- A page from `after` through `through` leaves the restore of `[cap, marker)` for a later page. -/
def clear (after through cap marker : Nat) : Prop :=
  ¬ (cap ≤ after ∧ after < marker) ∧ (after < cap → through ≤ cap)

theorem marker_excludes_clear_page {cap after marker head : Nat}
    (restored : Assembly.restoreHere cap after marker head) (through : Nat) :
    ¬ clear after through cap marker :=
  fun page => page.1 ⟨restored.1, restored.2.1⟩

theorem an_undone_version_is_on_no_page {after through cap marker at_ : Nat} (stays : clear after through cap marker)
    (later : after < at_) (within : at_ ≤ through) : ¬ (cap < at_ ∧ at_ < marker) := by
  intro undone
  by_cases before : after < cap
  · have ends := stays.2 before
    omega
  · exact stays.1 ⟨by omega, by omega⟩

/-- The histories have lost a version after the cursor. `floor` is the position floor of the database. `dropped` says that
the time floor passed a version that a page from the cursor can show. -/
def expired (after floor : Nat) (afterTime floorTime : Int) (dropped : Bool) : Prop :=
  after < floor ∨ (afterTime < floorTime ∧ dropped = true)

/-- The batches of a log, oldest first, each a version and its time. No batch is older than the one before it. A batch
joins the log only so (`TransactionKey::advances`; Verus `segment_boundary`, `a_group_continues_the_line`). -/
def Rises : Int → List (Nat × Int) → Prop
  | _, [] => True
  | low, batch :: later => low ≤ batch.2 ∧ Rises batch.2 later

/-- The time of a version: that of the last batch at or below it, and `low` before the first. -/
def timeAt : List (Nat × Int) → Int → Nat → Int
  | [], low, _ => low
  | batch :: later, low, v => if batch.1 ≤ v then timeAt later batch.2 v else low

theorem time_at_ge : ∀ (line : List (Nat × Int)) (low : Int) (v : Nat), Rises low line → low ≤ timeAt line low v
  | [], low, _, _ => Int.le_refl low
  | batch :: later, low, v, rises => by
    unfold timeAt
    split
    · exact Int.le_trans rises.1 (time_at_ge later batch.2 v rises.2)
    · exact Int.le_refl low

/-- Times do not fall along the version line. -/
theorem times_do_not_fall : ∀ (line : List (Nat × Int)) (low : Int) {a b : Nat}, Rises low line → a ≤ b →
    timeAt line low a ≤ timeAt line low b
  | [], low, _, _, _, _ => Int.le_refl low
  | batch :: later, low, a, b, rises, le => by
    by_cases reached : batch.1 ≤ a
    · have further : batch.1 ≤ b := Nat.le_trans reached le
      simp only [timeAt, ite_eq_left reached, ite_eq_left further]
      exact times_do_not_fall later batch.2 rises.2 le
    · have start : timeAt (batch :: later) low a = low := by simp only [timeAt, ite_eq_right reached]
      rw [start]
      exact time_at_ge (batch :: later) low b rises

/-- `first` is the first version that reaches the time floor and that no restore undid (`stands`). A cursor at an undone
version has its own answer. The floor is never above the head's time, so such a version exists. -/
theorem a_time_floor_is_crossed_once {line : List (Nat × Int)} {low floorTime : Int} {first after : Nat}
    {stands : Nat → Prop} (rises : Rises low line) (reaches : floorTime ≤ timeAt line low first)
    (least : ∀ v, stands v → v < first → timeAt line low v < floorTime) (stood : stands after) :
    timeAt line low after < floorTime ↔ after < first := by
  constructor
  · intro old
    by_cases below : after < first
    · exact below
    · have := times_do_not_fall line low rises (Nat.le_of_not_lt below)
      omega
  · exact least after stood

/-- Control: in a log whose times fall, a cursor above the floor's version is older than the floor. -/
theorem a_falling_time_crosses_twice :
    ¬ Rises 0 [(1, 5), (2, 3)] ∧ timeAt [(1, 5), (2, 3)] 0 1 = 5 ∧ timeAt [(1, 5), (2, 3)] 0 2 = 3 := by
  refine ⟨?_, by decide, by decide⟩
  intro rises
  exact absurd rises.2.1 (by decide)

/-- Every feed refuses the cursors that `admitWindow` refuses as expired, and no others.
`first` is the first version at or above the time floor. It is the history floor when the floor passed a version that the
page can show. A database younger than its window has none, and a follower at the newest version is shown none, and then the
history floor is 0. `a_time_floor_is_crossed_once` gives `crossing`. -/
theorem an_expired_cursor_is_the_models {after floor first entryCount through seen : Nat} {afterTime floorTime : Int}
    {dropped : Bool} (crossing : dropped = true → (afterTime < floorTime ↔ after < first)) :
    expired after floor afterTime floorTime dropped ↔
      admitWindow floor (if dropped = true then first else 0) entryCount after through seen =
        .error .cursorExpired := by
  have same : expired after floor afterTime floorTime dropped ↔
      after < max floor (if dropped = true then first else 0) := by
    cases dropped with
    | false => simp [expired]
    | true =>
      have cross := crossing rfl
      rw [ite_eq_left rfl]
      constructor
      · intro refused
        rcases refused with low | ⟨early, _⟩
        · omega
        · have := cross.mp early
          omega
      · intro low
        by_cases under : after < floor
        · exact Or.inl under
        · exact Or.inr ⟨cross.mpr (by omega), rfl⟩
  rw [same]
  by_cases low : after < max floor (if dropped = true then first else 0)
  · simp only [admitWindow, low, ite_true]
  · simp only [admitWindow, low, ite_false, false_iff]
    split
    · simp
    · split <;> simp

/-- Control: a feed that exempts position 0 from the time floor serves a cursor the model refuses. The fork's source
pruned below version 5, and the fork has no position floor of its own. -/
theorem the_first_cursor_is_not_exempt :
    admitWindow 0 5 9 0 9 9 = .error .cursorExpired ∧ expired 0 0 (-9) 5 true ∧
      ¬ ((0 : Nat) < 0 ∨ ((0 : Nat) ≠ 0 ∧ (-9 : Int) < 5 ∧ true = true)) := by
  refine ⟨rfl, Or.inr ⟨by decide, rfl⟩, by simp⟩

section Slots

variable {G : Type}

/-- The deliveries of one version, in their order. -/
def atPosition (cs : List (Nat × G)) (p : Nat) : List G := (cs.filter fun c => c.1 == p).map Prod.snd

/-- The log of the `n` versions after `p`. -/
def slots (cs : List (Nat × G)) : Nat → Nat → List (Option (List G))
  | _, 0 => []
  | p, n + 1 => some (atPosition cs (p + 1)) :: slots cs (p + 1) n

/-- The visible deliveries of the `n` versions after `p`, grouped by version, without the empty groups. -/
def batches (cs : List (Nat × G)) (shows : Nat → G → Bool) : Nat → Nat → List (Nat × List G)
  | _, 0 => []
  | p, n + 1 =>
    if ((atPosition cs (p + 1)).filter (shows (p + 1))).isEmpty then batches cs shows (p + 1) n
    else (p + 1, (atPosition cs (p + 1)).filter (shows (p + 1))) :: batches cs shows (p + 1) n

def flat (bs : List (Nat × List G)) : List (Nat × G) := bs.flatMap fun b => b.2.map fun g => (b.1, g)

theorem flat_cons (p : Nat) (groups : List G) (rest : List (Nat × List G)) :
    flat ((p, groups) :: rest) = groups.map (fun g => (p, g)) ++ flat rest := by
  simp [flat]

theorem slots_length (cs : List (Nat × G)) : ∀ n p, (slots cs p n).length = n
  | 0, _ => rfl
  | n + 1, p => by
    show (slots cs (p + 1) n).length + 1 = n + 1
    rw [slots_length cs n (p + 1)]

theorem drop_slots (cs : List (Nat × G)) : ∀ k n p, (slots cs p n).drop k = slots cs (p + k) (n - k)
  | 0, _, _ => rfl
  | k + 1, 0, p => by simp [slots]
  | k + 1, n + 1, p => by
    have moved : p + 1 + k = p + (k + 1) := by omega
    have fewer : n + 1 - (k + 1) = n - k := by omega
    show (some (atPosition cs (p + 1)) :: slots cs (p + 1) n).drop (k + 1) = slots cs (p + (k + 1)) (n + 1 - (k + 1))
    rw [List.drop_succ_cons, drop_slots cs k n (p + 1), moved, fewer]

theorem take_slots (cs : List (Nat × G)) : ∀ k n p, k ≤ n → (slots cs p n).take k = slots cs p k
  | 0, _, _, _ => by simp [slots]
  | k + 1, 0, _, fits => absurd fits (Nat.not_succ_le_zero k)
  | k + 1, n + 1, p, fits => by
    show (some (atPosition cs (p + 1)) :: slots cs (p + 1) n).take (k + 1) =
      some (atPosition cs (p + 1)) :: slots cs (p + 1) k
    rw [List.take_succ_cons, take_slots cs k n (p + 1) (Nat.le_of_succ_le_succ fits)]

theorem segment_slots (cs : List (Nat × G)) {trimmed after through seen : Nat} (retained : trimmed ≤ after)
    (ordered : after ≤ through) (applied : through ≤ seen) :
    segment (slots cs trimmed (seen - trimmed)) trimmed after through =
      (slots cs after (through - after)).zipIdx (after + 1) := by
  have start : trimmed + (after - trimmed) = after := by omega
  unfold segment
  rw [drop_slots, start, take_slots cs (through - after) _ after (by omega)]

variable {basis : Basis} {classify : Basis → G → GroupAdmission} {shows : Nat → G → Bool}

theorem visible_groups (answers : ∀ p g, groupVisible basis p (classify basis g) = .ok (shows p g)) (p : Nat)
    (groups : List G) :
    groups.filterM (fun g => groupVisible basis p (classify basis g)) = .ok (groups.filter (shows p)) := by
  have each : ∀ acc, groups.filterAuxM (fun g => groupVisible basis p (classify basis g)) acc =
      .ok ((groups.filter (shows p)).reverse ++ acc) := by
    induction groups with
    | nil => intro acc; rfl
    | cons g rest ih =>
      intro acc
      cases held : shows p g with
      | false =>
        rw [List.filterAuxM, answers p g, held]
        simp only [List.filter_cons, held, Bool.false_eq_true, ite_false, bind, Except.bind, Bool.cond_false]
        exact ih acc
      | true =>
        rw [List.filterAuxM, answers p g, held]
        simp only [List.filter_cons, held, ite_true, bind, Except.bind, Bool.cond_true]
        rw [ih (g :: acc)]
        simp
  rw [List.filterM, each []]
  simp [bind, Except.bind, pure, Except.pure]

theorem project_slots (answers : ∀ p g, groupVisible basis p (classify basis g) = .ok (shows p g))
    (cs : List (Nat × G)) : ∀ n p,
    projectBatches basis classify ((slots cs p n).zipIdx (p + 1)) = .ok (batches cs shows p n)
  | 0, _ => rfl
  | n + 1, p => by
    have later := project_slots answers cs n (p + 1)
    simp only [projectBatches] at later ⊢
    simp only [slots, List.zipIdx_cons, List.filterMapM_cons]
    rw [visible_groups answers, later]
    cases own : ((atPosition cs (p + 1)).filter (shows (p + 1))).isEmpty <;>
      simp only [batches, own, bind, Except.bind, pure, Except.pure, Bool.false_eq_true, ite_false, ite_true]

/-- A version has a group on the page exactly if the page reaches it and it has a visible delivery. -/
theorem mem_batches (cs : List (Nat × G)) (shows : Nat → G → Bool) {c : Nat} : ∀ n p,
    c ∈ (batches cs shows p n).map Prod.fst ↔
      (p < c ∧ c ≤ p + n) ∧ ((atPosition cs c).filter (shows c)).isEmpty = false
  | 0, p => by
    simp only [batches, List.map_nil]
    constructor
    · intro mem; cases mem
    · intro ⟨⟨low, high⟩, _⟩; omega
  | n + 1, p => by
    have later := mem_batches cs shows (c := c) n (p + 1)
    by_cases same : c = p + 1
    · subst same
      cases own : ((atPosition cs (p + 1)).filter (shows (p + 1))).isEmpty with
      | false =>
        have shape : batches cs shows p (n + 1) =
            (p + 1, (atPosition cs (p + 1)).filter (shows (p + 1))) :: batches cs shows (p + 1) n := by
          simp only [batches, own, Bool.false_eq_true, ite_false]
        rw [shape]
        exact ⟨fun _ => ⟨⟨by omega, by omega⟩, rfl⟩, fun _ => List.mem_cons_self⟩
      | true =>
        have shape : batches cs shows p (n + 1) = batches cs shows (p + 1) n := by
          simp only [batches, own, ite_true]
        rw [shape]
        exact ⟨fun mem => absurd (later.1 mem).1.1 (Nat.lt_irrefl _), fun held => by cases held.2⟩
    · have reach : (p + 1 < c ∧ c ≤ p + 1 + n) ↔ (p < c ∧ c ≤ p + (n + 1)) := by omega
      rw [reach] at later
      cases own : ((atPosition cs (p + 1)).filter (shows (p + 1))).isEmpty with
      | false =>
        have shape : batches cs shows p (n + 1) =
            (p + 1, (atPosition cs (p + 1)).filter (shows (p + 1))) :: batches cs shows (p + 1) n := by
          simp only [batches, own, Bool.false_eq_true, ite_false]
        rw [shape]
        exact ⟨fun mem => later.1 ((List.mem_cons.1 mem).resolve_left same), fun held => List.mem_cons_of_mem _ (later.2 held)⟩
      | true =>
        have shape : batches cs shows p (n + 1) = batches cs shows (p + 1) n := by
          simp only [batches, own, ite_true]
        rw [shape]
        exact later

/-- `changes` over the deliveries laid out by version answers the visible ones after the cursor through the page's end.
Nothing is assumed about which versions wrote. -/
theorem a_served_page_is_changes (cs : List (Nat × G)) {trimmed floor after through seen : Nat}
    (answers : ∀ p g, groupVisible ⟨through, seen⟩ p (classify ⟨through, seen⟩ g) = .ok (shows p g))
    (retained : max trimmed floor ≤ after) (ordered : after ≤ through) (applied : through ≤ seen) :
    changes (slots cs trimmed (seen - trimmed)) trimmed floor after through seen classify =
      .ok (⟨through, seen⟩, batches cs shows after (through - after)) := by
  rw [changes_exact _ _ retained ordered applied (slots_length cs _ _),
    segment_slots cs (Nat.le_trans (Nat.le_max_left _ _) retained) ordered applied, project_slots answers]
  rfl

/-- The visible deliveries of one version are those between two neighbouring stops. -/
theorem own_batch (shows : Nat → G → Bool) (p : Nat) (cs : List (Nat × G)) :
    ((atPosition cs (p + 1)).filter (shows (p + 1))).map (fun g => (p + 1, g)) =
      (cs.filter fun c => shows c.1 c.2).filter fun c => !decide (c.1 ≤ p) && decide (c.1 ≤ p + 1) := by
  induction cs with
  | nil => rfl
  | cons c rest ih =>
    obtain ⟨q, g⟩ := c
    unfold atPosition at ih ⊢
    by_cases same : q = p + 1
    · subst same
      have low : ¬ p + 1 ≤ p := by omega
      have inside : (!decide (p + 1 ≤ p) && decide (p + 1 ≤ p + 1)) = true := by simp [low]
      have here : ((p + 1) == (p + 1)) = true := by simp
      cases held : shows (p + 1) g with
      | false =>
        simp only [List.filter_cons, here, held, ite_true, List.map_cons, Bool.false_eq_true, ite_false]
        exact ih
      | true =>
        simp only [List.filter_cons, here, held, inside, ite_true, List.map_cons]
        exact congrArg ((p + 1, g) :: ·) ih
    · have other : (q == p + 1) = false := by simpa using same
      have outside : (!decide (q ≤ p) && decide (q ≤ p + 1)) = false := by
        by_cases low : q ≤ p
        · simp [low]
        · have high : ¬ q ≤ p + 1 := by omega
          simp [high]
      cases held : shows q g <;>
        simp only [List.filter_cons, other, outside, held, Bool.false_eq_true, ite_false, ite_true] <;> exact ih

theorem a_version_divides {cs : List (Nat × G)} (sorted : cs.Pairwise fun a b => a.1 ≤ b.1) (shows : Nat → G → Bool)
    (p : Nat) : Divides (cs.filter fun c => shows c.1 c.2) (fun c => decide (c.1 ≤ p)) := by
  refine List.Pairwise.imp ?_ (List.Pairwise.sublist List.filter_sublist sorted)
  intro a b before held
  exact decide_eq_true (Nat.le_trans before (of_decide_eq_true held))

/-- Read in one list, the groups are the visible deliveries between the two ends, in their order. -/
theorem flat_batches {cs : List (Nat × G)} (sorted : cs.Pairwise fun a b => a.1 ≤ b.1) (shows : Nat → G → Bool) :
    ∀ n p, flat (batches cs shows p n) =
      (cs.filter fun c => shows c.1 c.2).filter fun c => !decide (c.1 ≤ p) && decide (c.1 ≤ p + n)
  | 0, p => (filter_none fun c _ => by
      show (!decide (c.1 ≤ p) && decide (c.1 ≤ p)) = false
      cases decide (c.1 ≤ p) <;> rfl).symm
  | n + 1, p => by
    have joined :
        ((cs.filter fun c => shows c.1 c.2).filter fun c => !decide (c.1 ≤ p) && decide (c.1 ≤ p + 1)) ++
          ((cs.filter fun c => shows c.1 c.2).filter fun c => !decide (c.1 ≤ p + 1) && decide (c.1 ≤ p + 1 + n)) =
        (cs.filter fun c => shows c.1 c.2).filter fun c => !decide (c.1 ≤ p) && decide (c.1 ≤ p + 1 + n) :=
      between_joins (a := fun (c : Nat × G) => decide (c.1 ≤ p)) (b := fun (c : Nat × G) => decide (c.1 ≤ p + 1))
        (c := fun (c : Nat × G) => decide (c.1 ≤ p + 1 + n)) (a_version_divides sorted shows (p + 1))
        (fun _ _ held => decide_eq_true (Nat.le_succ_of_le (of_decide_eq_true held)))
        (fun _ _ held => decide_eq_true (Nat.le_trans (of_decide_eq_true held) (Nat.le_add_right _ _)))
    have reach : p + (n + 1) = p + 1 + n := by omega
    rw [reach, ← joined, ← own_batch shows p cs, ← flat_batches sorted shows n (p + 1)]
    cases own : ((atPosition cs (p + 1)).filter (shows (p + 1))).isEmpty with
    | false =>
      have shape : batches cs shows p (n + 1) =
          (p + 1, (atPosition cs (p + 1)).filter (shows (p + 1))) :: batches cs shows (p + 1) n := by
        simp only [batches, own, Bool.false_eq_true, ite_false]
      rw [shape, flat_cons]
    | true =>
      have shape : batches cs shows p (n + 1) = batches cs shows (p + 1) n := by
        simp only [batches, own, ite_true]
      rw [shape, List.isEmpty_iff.mp own]
      rfl

/-- The pages of one cursor over the visible deliveries, from the whole version `after` to the whole version `through`,
give what `changes` answers for that interval. A page in between may end inside a version. -/
theorem a_feed_is_changes {cs : List (Nat × G)} {trimmed floor after through seen : Nat}
    {start last : Nat × G → Bool} {pages : List (Page (Nat × G))}
    (answers : ∀ p g, groupVisible ⟨through, seen⟩ p (classify ⟨through, seen⟩ g) = .ok (shows p g))
    (sorted : cs.Pairwise fun a b => a.1 ≤ b.1)
    (retained : max trimmed floor ≤ after) (ordered : after ≤ through) (applied : through ≤ seen)
    (reads : Reads (cs.filter fun c => shows c.1 c.2) start pages last)
    (from_ : ∀ c, start c = decide (c.1 ≤ after)) (to_ : ∀ c, last c = decide (c.1 ≤ through))
    (kept : ∀ p, p ∈ pages → ∀ c, p.gone c = false) :
    ∃ bs, changes (slots cs trimmed (seen - trimmed)) trimmed floor after through seen classify =
        .ok (⟨through, seen⟩, bs) ∧ given pages = flat bs := by
  refine ⟨_, a_served_page_is_changes cs answers retained ordered applied, ?_⟩
  have reach : after + (through - after) = through := by omega
  rw [pages_are_the_rows_between reads kept, flat_batches sorted shows, reach]
  exact List.filter_congr fun c _ => by rw [from_ c, to_ c]

/-- The two readers can trim at different cuts and split deliveries into
different physical pages. On the common admitted interval, the ordered
visible history alone determines the complete answer. A hidden erase or
a lost cursor still requires the separate refusal judgment above. -/
theorem placement_agreement {cs : List (Nat × G)} {after through seen : Nat}
    {leftFloor leftTrim rightFloor rightTrim : Nat}
    {start last : Nat × G → Bool} {left right : List (Page (Nat × G))}
    (answers : ∀ p g, groupVisible ⟨through, seen⟩ p (classify ⟨through, seen⟩ g) = .ok (shows p g))
    (sorted : cs.Pairwise fun a b => a.1 ≤ b.1)
    (heldLeft : max leftTrim leftFloor ≤ after) (heldRight : max rightTrim rightFloor ≤ after)
    (ordered : after ≤ through) (applied : through ≤ seen)
    (l : Reads (cs.filter fun c => shows c.1 c.2) start left last)
    (r : Reads (cs.filter fun c => shows c.1 c.2) start right last)
    (from_ : ∀ c, start c = decide (c.1 ≤ after)) (to_ : ∀ c, last c = decide (c.1 ≤ through))
    (keptL : ∀ p, p ∈ left → ∀ c, p.gone c = false)
    (keptR : ∀ p, p ∈ right → ∀ c, p.gone c = false) :
    given left = given right ∧
      changes (slots cs leftTrim (seen - leftTrim)) leftTrim leftFloor after through seen classify =
      changes (slots cs rightTrim (seen - rightTrim)) rightTrim rightFloor after through seen classify := by
  obtain ⟨lb, hL, pagesL⟩ := a_feed_is_changes answers sorted heldLeft ordered applied l from_ to_ keptL
  obtain ⟨rb, hR, pagesR⟩ := a_feed_is_changes answers sorted heldRight ordered applied r from_ to_ keptR
  have same := (a_served_page_is_changes cs answers heldLeft ordered applied).trans
    (a_served_page_is_changes cs answers heldRight ordered applied).symm
  have batchesEq : lb = rb :=
    congrArg Prod.snd (Except.ok.inj (hL.symm.trans (same.trans hR)))
  exact ⟨pagesL.trans ((congrArg flat batchesEq).trans pagesR.symm), same⟩

end Slots

/-- The premise `answers` for a classifier that withholds nothing: a delivery is shown when it is visible and no erase
at or below the head came after it. RTDB never answers `withheld`. -/
theorem without_withholding (basis : Basis) (p : Nat) (visible : Bool) (erased : Option Nat) :
    groupVisible basis p ⟨visible, false, erased⟩ =
      .ok (visible && !(erased.any fun x => decide (x ≤ basis.seen) && decide (p < x))) := by
  cases visible with
  | false => simp [groupVisible]
  | true =>
    cases erased with
    | none => simp [groupVisible]
    | some x =>
      by_cases low : x ≤ basis.seen
      · by_cases masked : p < x
        · have beyond : ¬ x ≤ p := by omega
          simp [groupVisible, low, masked, beyond]
        · have reached : x ≤ p := by omega
          simp [groupVisible, low, masked, reached]
      · simp [groupVisible, low]

/-- Control: physical positions in place of versions lose a change. A segment that starts at version 5 holds version 6
at position 1, so a page after version 5 finds no slot of position 6. -/
theorem physical_positions_miss_a_change :
    batches [(1, 7)] (fun _ _ => true) 5 1 = [] ∧
      batches [(6, 7)] (fun _ _ => true) 5 1 = [(6, [7])] := by decide

#print axioms a_served_page_is_changes
#print axioms a_feed_is_changes
#print axioms a_page_gives_each_stored_version
#print axioms an_undone_version_is_on_no_page
#print axioms an_expired_cursor_is_the_models
#print axioms a_time_floor_is_crossed_once

end RTDB.Read.FeedPage
