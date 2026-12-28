import Std

set_option linter.unusedSimpArgs false

/-!
RESTORE-CHAIN: the client's walk of an authenticated restore chain page (374e2d8db9).

Production correspondence (`shells/restore-chain.json`):
`rust/crates/adapter-services/src/protocol/seal_evidence.rs` `verify_restore_chain_page` (`Start.expected`),
`verify_restore_chain_reply` (`Expected.unanchored`), and `ChainPage::{open, read, finish}` in
`history/src/identity/chain_page.rs` (`verify`, with `accepts`, `follow` and `finish` for its loop and its typed end).

The name and page-end projection uses the authenticated `marker_version` and `previous_marker`.
It models equality to a supplied head at those coordinates. Production compares every signed field.
A floor end carries the position claimed by its `RestorableFloor` and the evidence check result.
`Reverse` studies the stronger continuation language with physical slots, commit instants and caps.
-/

namespace RTDB.Serve.RestoreChain

structure Link where
  marker : Nat
  previous : Option Nat
  deriving DecidableEq

/-- `ExpectedLink`. -/
inductive Expected where
  | unanchored
  | head (last : Link)
  | marker (position : Nat)
  | birth
  deriving DecidableEq

/-- `RestoreChainStart`. -/
inductive Start where
  | fromHead (last : Option Link)
  | fromMarker (position : Nat)
  deriving DecidableEq

def Start.expected : Start → Expected
  | .fromHead (some last) => .head last
  | .fromHead none => .birth
  | .fromMarker position => .marker position

/-- `restore_chain_page::End`. -/
inductive PageEnd where
  | continuing (marker : Nat)
  | birth
  | floor (position : Nat) (authenticated : Bool)
  deriving DecidableEq

/-- `VerifiedChainEnd`. -/
inductive ChainEnd where
  | more (marker : Nat)
  | birth
  | floor (position : Nat)
  deriving DecidableEq

/-- The loop's match: which entry the expected link admits. -/
def accepts : Expected → Link → Bool
  | .unanchored, _ => true
  | .head last, entry => decide (entry = last)
  | .marker position, entry => decide (entry.marker = position)
  | .birth, _ => false

/-- The server consults departure evidence for every other pool, including an ended head. -/
def localHistory (samePool : Bool) (ended : Option Nat) : Prop :=
  samePool = true ∧ ended = none

/-- Only the head's own authenticated marker may satisfy the next read without an index lookup. -/
def headMatches (marker : Nat) (held : Option Link) : Prop :=
  ∃ link, held = some link ∧ accepts (.marker marker) link = true

/-- The zero home version has no signed floor frame to resolve. -/
def historyNeedsBoundary (version : Nat) : Prop := version ≠ 0

/-- History is retained from the resolved physical boundary, inclusive. -/
def historyRetired (cursor floorLsn : Nat) : Prop := ¬ floorLsn ≤ cursor

theorem history_floor_admission (version cursor floorLsn : Nat) :
    ¬ (historyNeedsBoundary version ∧ historyRetired cursor floorLsn) ↔
      version = 0 ∨ floorLsn ≤ cursor := by
  unfold historyNeedsBoundary historyRetired
  omega

theorem a_foreign_head_cannot_serve (ended : Option Nat) : ¬ localHistory false ended := by
  simp [localHistory]

theorem a_cached_link_answers_one_marker {first second : Nat} {held : Option Link}
    (left : headMatches first held) (right : headMatches second held) : first = second := by
  obtain ⟨link, rfl, one⟩ := left
  obtain ⟨other, same, two⟩ := right
  have equal := Option.some.inj same
  subst other
  simp [accepts] at one two
  exact one.symm.trans two

#print axioms a_foreign_head_cannot_serve
#print axioms a_cached_link_answers_one_marker

/-- The link an entry expects next. -/
def follow (entry : Link) : Expected :=
  match entry.previous with
  | some previous => .marker previous
  | none => .birth

def walk : Expected → List Link → Option Expected
  | expected, [] => some expected
  | expected, entry :: rest => if accepts expected entry then walk (follow entry) rest else none

/-- Whether a floor lies strictly above where the walk stopped. -/
def stopsBelow : Expected → Nat → Bool
  | .marker stoppedAt, position => decide (stoppedAt < position)
  | .head last, position => decide (last.marker < position)
  | .unanchored, position => decide (1 < position)
  | .birth, _ => false

/-- The page's typed end. -/
def finish (expected : Expected) (nonempty : Bool) : PageEnd → Option ChainEnd
  | .continuing marker =>
    if marker ≠ 0 ∧ nonempty = true ∧ expected = .marker marker then some (.more marker) else none
  | .birth => if expected = .birth ∨ expected = .unanchored then some .birth else none
  | .floor position authenticated =>
    if authenticated = true ∧ stopsBelow expected position = true then some (.floor position) else none

/-- `ChainPage::read` then `ChainPage::finish`: the page's end when it verifies. -/
def verify (start : Expected) (entries : List Link) (pageEnd : PageEnd) : Option ChainEnd :=
  if start = .marker 0 then none
  else
    match walk start entries with
    | none => none
    | some expected => finish expected (!entries.isEmpty) pageEnd

/-- Each entry's `previous_marker` names the next (older) entry's marker. -/
inductive Linked : List Link → Prop
  | nil : Linked []
  | single (entry : Link) : Linked [entry]
  | cons (newer older : Link) (rest : List Link) :
      newer.previous = some older.marker → Linked (older :: rest) → Linked (newer :: older :: rest)

theorem walk_cons {expected after : Expected} {entry : Link} {rest : List Link}
    (walked : walk expected (entry :: rest) = some after) :
    accepts expected entry = true ∧ walk (follow entry) rest = some after := by
  by_cases admitted : accepts expected entry = true
  · simp [walk, admitted] at walked
    exact ⟨admitted, walked⟩
  · simp [walk, admitted] at walked

theorem follow_accepts {entry older : Link} (admitted : accepts (follow entry) older = true) :
    entry.previous = some older.marker := by
  cases previous : entry.previous with
  | none => simp [follow, previous, accepts] at admitted
  | some marker =>
    simp [follow, previous, accepts] at admitted
    simp [admitted]

theorem follow_birth {entry : Link} (born : follow entry = .birth) : entry.previous = none := by
  cases previous : entry.previous with
  | none => rfl
  | some _ => simp [follow, previous] at born

theorem follow_marker {entry : Link} {marker : Nat} (linked : follow entry = .marker marker) :
    entry.previous = some marker := by
  cases previous : entry.previous with
  | none => simp [follow, previous] at linked
  | some _ => simpa [follow, previous] using linked

theorem follow_anchored (entry : Link) : follow entry ≠ .unanchored ∧ ∀ last, follow entry ≠ .head last := by
  cases previous : entry.previous <;> simp [follow, previous]

theorem walk_links : ∀ (expected : Expected) (entries : List Link) (after : Expected),
    walk expected entries = some after → Linked entries
  | _, [], _, _ => .nil
  | _, [entry], _, _ => .single entry
  | _, entry :: older :: rest, after, walked => by
    have tail := (walk_cons walked).2
    exact .cons entry older rest (follow_accepts (walk_cons tail).1) (walk_links (follow entry) (older :: rest) after tail)

theorem walk_end : ∀ (expected : Expected) (entries : List Link) (after : Expected),
    walk expected entries = some after →
      (entries = [] ∧ after = expected) ∨ ∃ init last, entries = init ++ [last] ∧ after = follow last
  | _, [], _, walked => Or.inl ⟨rfl, (Option.some.inj walked).symm⟩
  | _, entry :: rest, after, walked => by
    rcases walk_end (follow entry) rest after (walk_cons walked).2 with ⟨empty, same⟩ | ⟨init, last, shape, same⟩
    · subst empty
      exact Or.inr ⟨[], entry, rfl, same⟩
    · subst shape
      exact Or.inr ⟨entry :: init, last, rfl, same⟩

theorem verify_some {start : Expected} {entries : List Link} {pageEnd : PageEnd} {chainEnd : ChainEnd}
    (verified : verify start entries pageEnd = some chainEnd) :
    start ≠ .marker 0 ∧ ∃ after, walk start entries = some after ∧ finish after (!entries.isEmpty) pageEnd = some chainEnd := by
  unfold verify at verified
  by_cases zero : start = .marker 0
  · simp [zero] at verified
  · rw [ite_eq_right zero] at verified
    cases walked : walk start entries with
    | none => simp [walked] at verified
    | some after =>
      rw [walked] at verified
      exact ⟨zero, after, rfl, verified⟩

theorem a_start_at_marker_zero_is_refused (entries : List Link) (pageEnd : PageEnd) :
    verify (.marker 0) entries pageEnd = none := by
  simp [verify]

/-- Every verified page is a chain: each entry's `previous_marker` equals the next entry's `marker_version`. -/
theorem a_verified_page_is_linked {start : Expected} {entries : List Link} {pageEnd : PageEnd}
    {chainEnd : ChainEnd} (verified : verify start entries pageEnd = some chainEnd) : Linked entries := by
  obtain ⟨_, after, walked, _⟩ := verify_some verified
  exact walk_links start entries after walked

/-- No entry follows a birth-terminated link: only the last entry of a verified page may have no predecessor. -/
theorem no_entry_follows_a_birth {start : Expected} {newer older : Link} {rest : List Link} {pageEnd : PageEnd}
    {chainEnd : ChainEnd} (verified : verify start (newer :: older :: rest) pageEnd = some chainEnd) :
    newer.previous = some older.marker := by
  cases a_verified_page_is_linked verified with
  | cons _ _ _ linked _ => exact linked

/-- The start binding: a `FromHead` page opens with the verified `last_restore` itself, a `FromMarker` page at its
marker, and a page from a head without a restore has no entry. -/
theorem the_first_entry_is_bound_to_the_start {start : Start} {opening : Link} {rest : List Link}
    {pageEnd : PageEnd} {chainEnd : ChainEnd} (verified : verify start.expected (opening :: rest) pageEnd = some chainEnd) :
    (start = .fromHead (some opening)) ∨ (∃ marker, start = .fromMarker marker ∧ opening.marker = marker ∧ marker ≠ 0) := by
  obtain ⟨nonzero, after, walked, _⟩ := verify_some verified
  have admitted := (walk_cons walked).1
  cases start with
  | fromHead last =>
    cases last with
    | none => simp [Start.expected, accepts] at admitted
    | some last =>
      simp [Start.expected, accepts] at admitted
      exact Or.inl (by rw [admitted])
  | fromMarker marker =>
    simp [Start.expected, accepts] at admitted
    refine Or.inr ⟨marker, rfl, admitted, ?_⟩
    intro zero
    exact nonzero (by simp [Start.expected, zero])

theorem finish_birth {after : Expected} {nonempty : Bool} {pageEnd : PageEnd}
    (finished : finish after nonempty pageEnd = some .birth) : after = .birth ∨ after = .unanchored := by
  cases pageEnd with
  | continuing marker =>
    simp only [finish] at finished
    split at finished <;> simp at finished
  | birth =>
    simp only [finish] at finished
    split at finished
    · assumption
    · simp at finished
  | floor position authenticated =>
    simp only [finish] at finished
    split at finished <;> simp at finished

theorem finish_more {after : Expected} {nonempty : Bool} {pageEnd : PageEnd} {marker : Nat}
    (finished : finish after nonempty pageEnd = some (.more marker)) :
    marker ≠ 0 ∧ nonempty = true ∧ after = .marker marker := by
  cases pageEnd with
  | continuing claimed =>
    simp only [finish] at finished
    split at finished
    · rename_i holds
      simp only [Option.some.injEq, ChainEnd.more.injEq] at finished
      subst finished
      exact holds
    · simp at finished
  | birth =>
    simp only [finish] at finished
    split at finished <;> simp at finished
  | floor position authenticated =>
    simp only [finish] at finished
    split at finished <;> simp at finished

theorem finish_floor {after : Expected} {nonempty : Bool} {pageEnd : PageEnd} {position : Nat}
    (finished : finish after nonempty pageEnd = some (.floor position)) :
    pageEnd = .floor position true ∧ stopsBelow after position = true := by
  cases pageEnd with
  | continuing claimed =>
    simp only [finish] at finished
    split at finished <;> simp at finished
  | birth =>
    simp only [finish] at finished
    split at finished <;> simp at finished
  | floor claimed authenticated =>
    simp only [finish] at finished
    split at finished
    · rename_i holds
      simp only [Option.some.injEq, ChainEnd.floor.injEq] at finished
      subst finished
      obtain ⟨genuine, below⟩ := holds
      subst genuine
      exact ⟨rfl, below⟩
    · simp at finished

/-- A `Birth` end: the oldest entry has no predecessor, or the page is empty and the verified head had no restore. -/
theorem a_birth_end_names_the_first_restore {start : Start} {entries : List Link} {pageEnd : PageEnd}
    (verified : verify start.expected entries pageEnd = some .birth) :
    (entries = [] ∧ start = .fromHead none) ∨ ∃ init last, entries = init ++ [last] ∧ last.previous = none := by
  obtain ⟨_, after, walked, finished⟩ := verify_some verified
  have ended := finish_birth finished
  rcases walk_end start.expected entries after walked with ⟨empty, same⟩ | ⟨init, last, shape, same⟩
  · subst same
    refine Or.inl ⟨empty, ?_⟩
    cases start with
    | fromHead last =>
      cases last with
      | none => rfl
      | some _ => simp [Start.expected] at ended
    | fromMarker _ => simp [Start.expected] at ended
  · subst same
    refine Or.inr ⟨init, last, shape, ?_⟩
    rcases ended with born | unanchored
    · exact follow_birth born
    · exact absurd unanchored (follow_anchored last).1

/-- A `NextMarker` end continues exactly where the oldest entry points. -/
theorem a_next_marker_end_continues_the_chain {start : Expected} {entries : List Link} {pageEnd : PageEnd}
    {marker : Nat} (verified : verify start entries pageEnd = some (.more marker)) :
    marker ≠ 0 ∧ ∃ init last, entries = init ++ [last] ∧ last.previous = some marker := by
  obtain ⟨_, after, walked, finished⟩ := verify_some verified
  obtain ⟨nonzero, nonempty, continues⟩ := finish_more finished
  refine ⟨nonzero, ?_⟩
  rcases walk_end start entries after walked with ⟨empty, _⟩ | ⟨init, last, shape, same⟩
  · subst empty
    simp at nonempty
  · subst same
    exact ⟨init, last, shape, follow_marker continues⟩

/-- A `Floor` end carries authenticated `RestorableFloor` evidence whose floor lies strictly above the retired
predecessor marker: the oldest entry's `previous_marker`, or, for an empty page, the start's marker or the verified
`last_restore`'s marker. It never ends a chain that reached birth. -/
theorem a_floor_end_is_authenticated_and_above_the_retired_marker {start : Start} {entries : List Link}
    {pageEnd : PageEnd} {position : Nat} (verified : verify start.expected entries pageEnd = some (.floor position)) :
    pageEnd = .floor position true ∧
      ((∃ init last stoppedAt, entries = init ++ [last] ∧ last.previous = some stoppedAt ∧ stoppedAt < position) ∨
        (entries = [] ∧ ((∃ marker, start = .fromMarker marker ∧ marker < position) ∨
          ∃ last, start = .fromHead (some last) ∧ last.marker < position))) := by
  obtain ⟨_, after, walked, finished⟩ := verify_some verified
  obtain ⟨genuine, below⟩ := finish_floor finished
  refine ⟨genuine, ?_⟩
  rcases walk_end start.expected entries after walked with ⟨empty, same⟩ | ⟨init, last, shape, same⟩
  · subst same
    refine Or.inr ⟨empty, ?_⟩
    cases start with
    | fromHead last =>
      cases last with
      | none => simp [Start.expected, stopsBelow] at below
      | some last =>
        simp [Start.expected, stopsBelow] at below
        exact Or.inr ⟨last, rfl, below⟩
    | fromMarker marker =>
      simp [Start.expected, stopsBelow] at below
      exact Or.inl ⟨marker, rfl, below⟩
  · subst same
    left
    cases previous : last.previous with
    | none => simp [follow, previous, stopsBelow] at below
    | some stoppedAt =>
      simp [follow, previous, stopsBelow] at below
      exact ⟨init, last, stoppedAt, shape, previous, below⟩

/-- A nonempty snapshot walk across full and compact links must terminate at the original first restore. -/
theorem snapshot_reaches_birth {entries : List Link} (opened : walk .unanchored entries = some .birth) :
    Linked entries ∧ ∃ init last, entries = init ++ [last] ∧ last.previous = none := by
  refine ⟨walk_links _ _ _ opened, ?_⟩
  rcases walk_end _ _ _ opened with ⟨_, impossible⟩ | ⟨init, last, shape, terminal⟩
  · cases impossible
  · exact ⟨init, last, shape, follow_birth terminal.symm⟩

/-- Project the authenticated lineage bytes onto own links and inherited receipt intervals.
The digest premise is restricted to the two actual section payloads. -/
theorem anchored_history {Bytes Digest : Type} (digest : Bytes → Digest)
    (decode : Bytes → List Link × List (Nat × Nat)) (written opened : Bytes)
    (binding : digest opened = digest written → opened = written)
    (accepted : digest opened = digest written) :
    (decode opened).1 = (decode written).1 ∧
    ∀ x, (∃ span ∈ (decode opened).2, span.1 < x ∧ x < span.2) ↔
      (∃ span ∈ (decode written).2, span.1 < x ∧ x < span.2) := by
  rw [binding accepted]
  exact ⟨rfl, fun _ => Iff.rfl⟩

/-- File caps can go away while an inherited receipt interval remains. -/
theorem birth_above_markers (spans : List (Nat × Nat)) (first : Nat) :
    ∀ s ∈ spans, s.2 < spans.foldr (fun span next => max (span.2 + 1) next) first := by
  induction spans with
  | nil => simp
  | cons head tail ih =>
    intro s member
    simp only [List.foldr_cons]
    rcases List.mem_cons.mp member with same | prior
    · subst s
      exact Nat.lt_of_lt_of_le (Nat.lt_succ_self _) (Nat.le_max_left _ _)
    · exact Nat.lt_of_lt_of_le (ih s prior) (Nat.le_max_right _ _)

/-- The stored partition survives a partial materialization even when both sides contain equal caps. -/
theorem receipt_caps_after_materialization {Cap : Type} (keep : Cap → Bool) (restore birth : List Cap) :
    ((restore ++ birth).filter keep).drop (restore.filter keep).length = birth.filter keep := by
  rw [List.filter_append]
  generalize restore.filter keep = priorMarks
  induction priorMarks with
  | nil => rfl
  | cons _ rest ih => exact ih

/-! Negative controls: each guard-ablated step breaks the law named beside it. -/

namespace Controls

private def oldest : Link := ⟨5, none⟩
private def second : Link := ⟨9, none⟩
private def linked : Link := ⟨9, some 5⟩
private def skipped : Link := ⟨4, none⟩

theorem coordinates_do_not_identify_a_birth :
    ([(3, 13), (3, 13)] : List (Nat × Nat)).drop 1 = [(3, 13)] ∧
    ([(3, 13), (3, 13)] : List (Nat × Nat)).filter (fun cap => cap != (3, 13)) = [] := by decide

theorem suffix_loss_survives_unanchored_walk :
    walk .unanchored [linked, oldest] = some .birth ∧
    walk .unanchored [oldest] = some .birth ∧
    walk (.head linked) [oldest] = none := by decide

theorem compact_hole_refuses_snapshot :
    walk .unanchored [⟨12, some 9⟩, linked, oldest] = some .birth ∧
    walk .unanchored [⟨12, some 9⟩, oldest] = none := by decide

private def walkWith (admits : Expected → Link → Bool) : Expected → List Link → Option Expected
  | expected, [] => some expected
  | expected, entry :: rest => if admits expected entry then walkWith admits (follow entry) rest else none

private def verifyWith (admits : Expected → Link → Bool) (close : Expected → Bool → PageEnd → Option ChainEnd)
    (start : Expected) (entries : List Link) (pageEnd : PageEnd) : Option ChainEnd :=
  if start = .marker 0 then none
  else
    match walkWith admits start entries with
    | none => none
    | some expected => close expected (!entries.isEmpty) pageEnd

/-- The loop admitting an entry after a birth-terminated link (`no_entry_follows_a_birth`). -/
private def acceptsAfterBirth : Expected → Link → Bool
  | .birth, _ => true
  | expected, entry => accepts expected entry

theorem an_entry_after_a_birth_terminated_link_is_refused :
    verifyWith acceptsAfterBirth finish (Start.fromHead (some oldest)).expected [oldest, second] .birth = some .birth ∧
      verify (Start.fromHead (some oldest)).expected [oldest, second] .birth = none := by decide

/-- The loop admitting any marker (`a_verified_page_is_linked`). -/
private def acceptsAnyMarker : Expected → Link → Bool
  | .marker _, _ => true
  | expected, entry => accepts expected entry

theorem a_chain_skipping_a_link_is_refused :
    verifyWith acceptsAnyMarker finish (Start.fromHead (some linked)).expected [linked, skipped] .birth = some .birth ∧
      verify (Start.fromHead (some linked)).expected [linked, skipped] .birth = none := by decide

/-- A floor end without authenticated evidence, or at the stopped marker
(`a_floor_end_is_authenticated_and_above_the_retired_marker`). -/
private def finishTrustingFloor (expected : Expected) (nonempty : Bool) : PageEnd → Option ChainEnd
  | .floor position _ =>
    match expected with
    | .birth => none
    | .marker stoppedAt => if stoppedAt ≤ position then some (.floor position) else none
    | _ => some (.floor position)
  | pageEnd => finish expected nonempty pageEnd

theorem a_floor_end_without_evidence_or_above_nothing_is_refused :
    verifyWith accepts finishTrustingFloor (Start.fromMarker 7).expected [] (.floor 8 false) = some (.floor 8) ∧
      verify (Start.fromMarker 7).expected [] (.floor 8 false) = none ∧
      verifyWith accepts finishTrustingFloor (Start.fromMarker 7).expected [] (.floor 7 true) = some (.floor 7) ∧
      verify (Start.fromMarker 7).expected [] (.floor 7 true) = none := by decide

/-- A birth end accepted while the oldest entry still names a predecessor (`a_birth_end_names_the_first_restore`). -/
private def finishAnyBirth (expected : Expected) (nonempty : Bool) : PageEnd → Option ChainEnd
  | .birth => some .birth
  | pageEnd => finish expected nonempty pageEnd

theorem a_birth_end_with_a_predecessor_is_refused :
    verifyWith accepts finishAnyBirth (Start.fromHead (some linked)).expected [linked] .birth = some .birth ∧
      verify (Start.fromHead (some linked)).expected [linked] .birth = none := by decide

/-- A `FromHead` page not bound to the verified `last_restore` (`the_first_entry_is_bound_to_the_start`). -/
theorem a_head_page_opening_elsewhere_is_refused :
    verify Expected.unanchored [second] .birth = some .birth ∧
      verify (Start.fromHead (some oldest)).expected [second] .birth = none ∧
      verify (Start.fromHead none).expected [second] .birth = none := by decide

end Controls

end RTDB.Serve.RestoreChain

namespace RTDB.Serve.RestoreChain.Register

/-- Newest first, as in RestoreHeadEvidence.undone. The payload retains cap time. -/
structure Mark where
  cap : Nat
  marker : Nat
  time : Option Int
  deriving DecidableEq

def observe (p : Nat) : List Mark → Option Mark
  | [] => none
  | m :: ms => if m.cap < p ∧ p < m.marker then some m else observe p ms

/-- The prior slots retained by encode_restores, in observation order. -/
def publish (m : Mark) (ms : List Mark) : List Mark :=
  m :: ms.filter (fun old => decide (¬ (m.cap ≤ old.cap ∧ old.marker ≤ m.marker)))

theorem reload (m : Mark) (ms : List Mark) (p : Nat) :
    observe p (publish m ms) = observe p (m :: ms) := by
  unfold publish
  simp only [observe]
  by_cases hit : m.cap < p ∧ p < m.marker
  · simp [hit]
  simp only [ite_eq_right hit]
  induction ms with
  | nil => rfl
  | cons old rest ih =>
    by_cases covered : m.cap ≤ old.cap ∧ old.marker ≤ m.marker
    · have miss : ¬ (old.cap < p ∧ p < old.marker) := by omega
      rw [List.filter_cons_of_neg (by simp [covered]), ih]
      simp only [observe, ite_eq_right miss]
    · rw [List.filter_cons_of_pos (by simp [covered])]
      simp only [observe, ih]

/-- Every further publication may compact again. The same signed tip is
installed in both histories, so the next predecessor test is unchanged. -/
theorem continuations (future : List Mark) (ms : List Mark) (p : Nat) :
    observe p (future.foldl (fun s m => publish m s) ms) =
      observe p (future.reverse ++ ms) := by
  induction future generalizing ms with
  | nil => rfl
  | cons m rest ih =>
    rw [List.foldl_cons, ih, List.reverse_cons, List.append_assoc]
    change observe p (rest.reverse ++ publish m ms) = observe p (rest.reverse ++ m :: ms)
    generalize rest.reverse = priorMarks
    induction priorMarks with
    | nil => exact reload m ms p
    | cons a tail step => simp [observe, step]

/-- At or below the new cap the signed predecessor must be the first
prior slot on reload, even when every earlier interval is compacted. -/
theorem mandatory_predecessor (m old : Mark) (rest : List Mark)
    (valid : old.cap < old.marker) (below : old.marker ≤ m.cap) :
    (publish m (old :: rest)).tail.head? = some old := by
  have lower : ¬ m.cap ≤ old.cap := by omega
  simp [publish, lower]

/-- A retained older interval must finish by the next cap.
Under ordered publication this is exactly the test that the cap survives. -/
theorem retained_ends_before_cap (m : Mark) (ms : List Mark)
    (ordered : ∀ old ∈ ms, old.marker < m.marker) :
    (∀ old ∈ (publish m ms).tail, old.marker ≤ m.cap) ↔ observe m.cap ms = none := by
  simp only [publish, List.tail_cons, List.mem_filter, decide_eq_true_eq]
  induction ms with
  | nil => simp [observe]
  | cons old rest ih =>
    have earlier := ordered old (by simp)
    have tail := ih (fun x hx => ordered x (by simp [hx]))
    simp only [List.mem_cons, observe]
    by_cases hit : old.cap < m.cap ∧ m.cap < old.marker
    · simp only [ite_eq_left hit]
      constructor
      · intro all
        have := all old ⟨Or.inl rfl, by omega⟩
        omega
      · intro impossible
        cases impossible
    · rw [ite_eq_right hit, ← tail]
      constructor
      · exact fun all x hx => all x ⟨Or.inr hx.1, hx.2⟩
      · intro all x hx
        rcases hx with ⟨same | member, kept⟩
        · subst x
          omega
        · exact all x ⟨member, kept⟩

/-- After any sequence of compactions a fresh cap has the same eligibility
as on the complete sequence, including holes below the latest marker. -/
theorem reopen_cap (future : List Mark) (ms : List Mark) (m : Mark)
    (ordered : ∀ old ∈ future.foldl (fun s a => publish a s) ms, old.marker < m.marker) :
    (∀ old ∈ (publish m (future.foldl (fun s a => publish a s) ms)).tail,
      old.marker ≤ m.cap) ↔ observe m.cap (future.reverse ++ ms) = none := by
  rw [retained_ends_before_cap m _ ordered, continuations]

example : observe 4 (publish ⟨7, 9, none⟩ [⟨2, 5, none⟩]) ≠ none ∧
    observe 5 (publish ⟨7, 9, none⟩ [⟨2, 5, none⟩]) = none := by decide

/-- Same latest evidence, different answer in an earlier rollback hole. -/
example : observe 5 (publish ⟨10, 12, none⟩ [⟨3, 8, none⟩]) ≠
    observe 5 (publish ⟨10, 12, none⟩ []) := by decide

end RTDB.Serve.RestoreChain.Register

namespace RTDB.Serve.RestoreChain.Reverse

set_option linter.unusedSimpArgs true

/-!
A page can end between a new cap and an older interval that hides it.
The observation here is acceptance of a finite list of further opened
records. A final list can stop at any marker. An authenticated floor
and the identity of the database are checked separately.

The upper bounds are exclusive. Zero as a predecessor denotes birth.
Each candidate already has a valid optional data time, which never
affects another record's admissibility.
-/

structure Entry where
  marker : Nat
  cap : Nat
  previous : Nat
  slot : Nat
  clock : Int
  deriving DecidableEq

structure Cursor where
  marker : Nat
  slot : Nat
  clock : Int
  caps : List Nat
  deriving DecidableEq

def Clear (caps : List Nat) (e : Entry) : Prop :=
  ∀ q ∈ caps, ¬ (e.cap < q ∧ q < e.marker)

def Accepts (c : Cursor) (e : Entry) : Prop :=
  e.marker = c.marker ∧ e.cap < e.marker ∧ e.previous < e.marker ∧
  0 < e.slot ∧ e.slot < c.slot ∧ -9223372036854775808 < e.clock ∧
  e.clock < c.clock ∧ Clear c.caps e

def append (c : Cursor) (e : Entry) : Cursor :=
  ⟨e.previous, e.slot, e.clock, e.cap :: c.caps⟩

def compact (c : Cursor) : Cursor :=
  { c with caps := c.caps.filter (fun q => decide (0 < q ∧ q < c.marker)) }

def Reads : Cursor → List Entry → Prop
  | _, [] => True
  | c, e :: rest => Accepts c e ∧ Reads (append c e) rest

def Checked : Cursor → List Entry → Prop
  | _, [] => True
  | c, e :: rest => Accepts c e ∧ Checked (compact (append c e)) rest

def Same (a b : Cursor) : Prop :=
  a.marker = b.marker ∧ a.slot = b.slot ∧ a.clock = b.clock ∧
  ∀ q, 0 < q → q < a.marker → (q ∈ a.caps ↔ q ∈ b.caps)

theorem compact_same (c : Cursor) : Same (compact c) c := by
  refine ⟨rfl, rfl, rfl, ?_⟩
  intro q pos before
  simp [compact] at before ⊢
  exact fun _ => ⟨pos, before⟩

private theorem preserve {a b : Cursor} {e : Entry} (h : Same a b)
    (accepted : Accepts a e) : Accepts b e ∧ Same (append a e) (append b e) := by
  obtain ⟨marker, slot, clock, caps⟩ := h
  obtain ⟨atMarker, cap, previous, pos, earlier, valid, before, clear⟩ := accepted
  constructor
  · refine ⟨atMarker.trans marker, cap, previous, pos, slot ▸ earlier,
      valid, clock ▸ before, ?_⟩
    intro q member inside
    exact clear q ((caps q (by omega) (by omega)).mpr member) inside
  · refine ⟨rfl, rfl, rfl, ?_⟩
    intro q positive lt
    change q < e.previous at lt
    simp only [append, List.mem_cons]
    rw [caps q positive (by omega)]

theorem congruent (a b : Cursor) (h : Same a b) (future : List Entry) :
    Reads a future ↔ Reads b future := by
  induction future generalizing a b with
  | nil => exact Iff.rfl
  | cons e rest ih =>
    have reverse : Same b a := by
      exact ⟨h.1.symm, h.2.1.symm, h.2.2.1.symm,
        fun q pos lt => (h.2.2.2 q pos (h.1.symm ▸ lt)).symm⟩
    rw [Reads, Reads]
    constructor
    · rintro ⟨edge, tail⟩
      have step := preserve h edge
      exact ⟨step.1, (ih _ _ step.2).mp tail⟩
    · rintro ⟨edge, tail⟩
      have step := preserve reverse edge
      exact ⟨step.1, (ih _ _ step.2).mp tail⟩

/-- After every accepted entry the discarded caps are permanently
irrelevant, including across arbitrary subsequent page boundaries. -/
theorem compact_reads (c : Cursor) (future : List Entry) :
    Checked c future ↔ Reads c future := by
  induction future generalizing c with
  | nil => exact Iff.rfl
  | cons e rest ih =>
    rw [Checked, Reads, ih, congruent _ _ (compact_same _) rest]

/-- At each page boundary the verifier keeps the entire compacted state.
The same records rechecked as one retained history have the same verdict. -/
theorem retained_after_page (c : Cursor) (page older : List Entry) :
    Reads c (page ++ older) ↔ Checked c page ∧
      Checked (page.foldl (fun state e => compact (append state e)) c) older := by
  rw [← compact_reads]
  induction page generalizing c with
  | nil => simp [Checked]
  | cons e rest ih =>
    rw [List.cons_append, List.foldl_cons, Checked, Checked, ih, and_assoc]

#print axioms retained_after_page

private def needle (q : Nat) : Entry := ⟨q + 1, q - 1, 0, 1, 1⟩

/-- A direct predecessor test suffices at the highest pending position.
Else a marker adjacent to its cap names the desired predecessor. -/
def probe (m q : Nat) : List Entry :=
  if q + 1 = m then [needle q]
  else [⟨m, m - 1, q + 1, 2, 2⟩, needle q]

private theorem needle_clear (qs : List Nat) (q : Nat) (pos : 0 < q) :
    Clear qs (needle q) ↔ q ∉ qs := by
  simp only [Clear, needle]
  constructor
  · intro h mem
    exact h q mem (by omega)
  · intro miss k mem inside
    have same : k = q := by omega
    exact miss (same ▸ mem)

theorem read_probe (c : Cursor) (q : Nat)
    (room : 2 < c.slot) (time : 2 < c.clock) (pos : 0 < q) (lt : q < c.marker) :
    Reads c (probe c.marker q) ↔ q ∉ c.caps := by
  have one (s : Cursor) (m : s.marker = q + 1) (r : 1 < s.slot) (t : 1 < s.clock) :
      Reads s [needle q] ↔ q ∉ s.caps := by
    rw [Reads, Reads, and_true, Accepts, needle_clear _ _ pos]
    simp only [needle]
    exact ⟨fun h => h.2.2.2.2.2.2.2, fun miss =>
      ⟨m.symm, by omega, by omega, by decide, r, by decide, t, miss⟩⟩
  unfold probe
  split
  · rename_i top
    exact one c top.symm (by omega) (by omega)
  · rename_i low
    let bridge : Entry := ⟨c.marker, c.marker - 1, q + 1, 2, 2⟩
    have safe : Accepts c bridge := by
      unfold bridge
      refine ⟨rfl, by simp only; omega, by simp only; omega, by simp only; decide, room, by simp only; decide, time, ?_⟩
      intro k _ h
      simp only at h
      omega
    change Reads c (bridge :: [needle q]) ↔ _
    rw [Reads, one _ rfl (by show 1 < (2 : Nat); decide) (by show 1 < (2 : Int); decide), and_iff_right safe]
    have apart : q ≠ c.marker - 1 := by omega
    simp [append, bridge, apart]

/-- For fixed marker and clock bounds with room for two more records,
equality on continuations of length at most two decides equality for
all finite continuations. -/
theorem exact (a b : Cursor) (marker : a.marker = b.marker) (slot : a.slot = b.slot)
    (clock : a.clock = b.clock) (room : 2 < a.slot) (time : 2 < a.clock) :
    (∀ future, future.length ≤ 2 → (Reads a future ↔ Reads b future)) ↔ Same a b := by
  constructor
  · intro responses
    refine ⟨marker, slot, clock, ?_⟩
    intro q pos lt
    have tested := responses (probe a.marker q) (by unfold probe; split <;> simp)
    rw [read_probe a q room time pos lt, marker,
      read_probe b q (slot ▸ room) (clock ▸ time) pos (marker ▸ lt)] at tested
    by_cases ha : q ∈ a.caps <;> by_cases hb : q ∈ b.caps <;> simp [ha, hb] at tested ⊢
  · exact fun h future _ => congruent a b h future

/-- A legal projected prefix, newest first. -/
inductive Reached (start : Cursor) : Cursor → Prop where
  | start : Reached start start
  | advance {c : Cursor} (e : Entry) (earlier : Reached start c) (ok : Accepts c e) :
      Reached start (compact (append c e))

/-- A reachable cursor stands for an accepted page. The cursor is
sufficient for every suffix even if the page itself is discarded. -/
theorem after_page {start c : Cursor} (h : Reached start c) :
    ∃ page, Reads start page ∧ ∀ rest, Reads start (page ++ rest) ↔ Reads c rest := by
  induction h with
  | start => exact ⟨[], trivial, fun _ => Iff.rfl⟩
  | @advance c e _ ok ih =>
    obtain ⟨page, _, resume⟩ := ih
    refine ⟨page ++ [e], ?_, ?_⟩
    · rw [resume, Reads, Reads]
      exact ⟨ok, trivial⟩
    · intro rest
      rw [List.append_assoc, resume, List.singleton_append, Reads, and_iff_right ok]
      exact (congruent _ _ (compact_same _) rest).symm

def origin (m : Nat) : Cursor :=
  ⟨m + (m - 1), 2 * m, (2 * m : Nat), []⟩

private theorem realize (m : Nat) (room : 2 ≤ m) (want : Nat → Bool)
    (i : Nat) (count : i ≤ m - 1) :
    ∃ c, Reached (origin m) c ∧ c.marker + i = m + (m - 1) ∧
        c.slot = c.marker + 1 ∧ c.clock = Int.ofNat c.slot ∧
        ∀ q, q ∈ c.caps ↔ 0 < q ∧ q ≤ i ∧ want q = true := by
  induction i with
  | zero =>
    refine ⟨origin m, .start, rfl, ?_, rfl, ?_⟩
    · simp only [origin]
      omega
    · intro q
      exact ⟨fun h => False.elim (List.not_mem_nil h), fun h => by omega⟩
  | succ i ih =>
    obtain ⟨c, reached, marker, slot, clock, caps⟩ := ih (by omega)
    let cut := if want (i + 1) then i + 1 else c.marker - 1
    let e : Entry := ⟨c.marker, cut, c.marker - 1, c.marker, c.marker⟩
    have low : i < cut := by unfold cut; split <;> omega
    have high : cut < c.marker := by unfold cut; split <;> omega
    have ok : Accepts c e := by
      simp only [Accepts, e]
      refine ⟨trivial, high, by omega, by omega, by omega, by omega, ?_, ?_⟩
      · rw [clock]
        show (c.marker : Int) < (c.slot : Int)
        omega
      intro q mem inside
      have := (caps q).mp mem
      simp only at inside
      omega
    refine ⟨compact (append c e), .advance e reached ok, ?_, ?_, rfl, ?_⟩
    · simp only [compact, append, e]
      omega
    · simp only [compact, append, e]
      omega
    · intro q
      simp [compact, append, e, caps, cut]
      grind

/-- Fix all other observations of the continuation. -/
def Family (m : Nat) (c : Cursor) : Prop :=
  Reached (origin m) c ∧ c.marker = m ∧ c.slot = m + 1 ∧ c.clock = Int.ofNat (m + 1)

def profile (m : Nat) (c : Cursor) (i : Fin (m - 1)) : Bool :=
  decide (i.val + 1 ∈ c.caps)

/-- Start at marker 2m - 1. At each descending marker, a selected cap
is the next index in increasing order. An unselected cap is the marker's
immediate predecessor and creates no later obligation. -/
theorem reachable_profiles (m : Nat) (room : 2 ≤ m) (bits : Fin (m - 1) → Bool) :
    ∃ c, Family m c ∧ profile m c = bits := by
  let want (q : Nat) := if h : q - 1 < m - 1 then bits ⟨q - 1, h⟩ else false
  obtain ⟨c, reached, marker, slot, clock, caps⟩ := realize m room want (m - 1) (by omega)
  have last : c.marker = m := by omega
  have bound : c.slot = m + 1 := by omega
  refine ⟨c, ⟨reached, last, bound, by rw [clock, bound]⟩, ?_⟩
  funext i
  have inside : i.val + 1 ≤ m - 1 := by omega
  simp [profile, caps, inside, want, i.isLt]

/-- Every future observation is determined by these m - 1 bits, and
two more records suffice to require all of them. -/
theorem profile_exact {m : Nat} {a b : Cursor} (room : 2 ≤ m)
    (left : Family m a) (right : Family m b) :
    (∀ future : List Entry, future.length ≤ 2 → (Reads a future ↔ Reads b future)) ↔
      profile m a = profile m b := by
  obtain ⟨_, ma, sa, ta⟩ := left
  obtain ⟨_, mb, sb, tb⟩ := right
  have time : 2 < a.clock := by rw [ta]; show 2 < ((m + 1 : Nat) : Int); omega
  rw [exact a b (ma.trans mb.symm) (sa.trans sb.symm) (ta.trans tb.symm) (by omega) time]
  constructor
  · intro h
    funext i
    simp only [profile, h.2.2.2 (i.val + 1) (by omega) (by omega)]
  · intro h
    refine ⟨ma.trans mb.symm, sa.trans sb.symm, ta.trans tb.symm, ?_⟩
    intro q pos before
    have eq := congrFun h (⟨q - 1, by omega⟩ : Fin (m - 1))
    have index : q - 1 + 1 = q := by omega
    simpa [profile, index] using eq

theorem profile_suffices {m : Nat} {a b : Cursor} (room : 2 ≤ m)
    (left : Family m a) (right : Family m b) (same : profile m a = profile m b)
    (future : List Entry) : Reads a future ↔ Reads b future := by
  have answers := (profile_exact room left right).mpr same
  obtain ⟨_, ma, sa, ta⟩ := left
  obtain ⟨_, mb, sb, tb⟩ := right
  have time : 2 < a.clock := by rw [ta]; show 2 < ((m + 1 : Nat) : Int); omega
  exact congruent _ _ ((exact a b (ma.trans mb.symm) (sa.trans sb.symm)
    (ta.trans tb.symm) (by omega) time).mp answers) future

/-- A faithful reader of any representation must distinguish every
bit-vector. No fixed continuation width suffices as the marker grows. -/
theorem required_states {X : Type} (m : Nat) (room : 2 ≤ m)
    (encode : Cursor → X) (answer : X → List Entry → Prop)
    (faithful : ∀ c, Family m c → ∀ future : List Entry, future.length ≤ 2 →
      (answer (encode c) future ↔ Reads c future)) :
    ∃ key : (Fin (m - 1) → Bool) → X, ∀ x y, key x = key y → x = y := by
  let state := fun bits => Classical.choose (reachable_profiles m room bits)
  have realizes (bits) : Family m (state bits) ∧ profile m (state bits) = bits :=
    Classical.choose_spec (reachable_profiles m room bits)
  refine ⟨fun bits => encode (state bits), ?_⟩
  intro x y eq
  have left := realizes x
  have right := realizes y
  have same : profile m (state x) = profile m (state y) := by
    apply (profile_exact room left.1 right.1).mp
    intro future short
    change encode (state x) = encode (state y) at eq
    rw [← faithful _ left.1 _ short, ← faithful _ right.1 _ short, eq]
  exact left.2.symm.trans (same.trans right.2)

/-- Caps 5 and 8 each pass the adjacent check. Only version 5
lies in the older open interval from 3 to 7. -/
theorem adjacent_caps_are_insufficient :
    let start : Cursor := ⟨12, 4, 4, []⟩
    let bad : Entry := ⟨12, 5, 10, 3, 3⟩
    let good : Entry := ⟨12, 3, 10, 3, 3⟩
    let middle : Entry := ⟨10, 8, 7, 2, 2⟩
    let old : Entry := ⟨7, 3, 0, 1, 1⟩
    Reads start [bad, middle] ∧ Reads ⟨10, 3, 3, []⟩ [middle, old] ∧
    ¬ Reads start [bad, middle, old] ∧ Reads start [good, middle, old] := by
  simp [Reads, Accepts, append, Clear]

theorem marker_alone_is_insufficient :
    let old : Entry := ⟨2, 1, 0, 2, 2⟩
    Reads ⟨2, 3, 3, []⟩ [old] ∧ ¬ Reads ⟨2, 2, 3, []⟩ [old] ∧
      ¬ Reads ⟨2, 3, 2, []⟩ [old] := by
  simp [Reads, Accepts, Clear]

end RTDB.Serve.RestoreChain.Reverse
