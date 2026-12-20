import Std

set_option linter.unusedSimpArgs false

/-!
RESTORE-CHAIN: the client's walk of an authenticated restore chain page (374e2d8db9).

Production correspondence (`shells/restore-chain.json`):
`rust/crates/adapter-server/src/protocol/seal_evidence.rs` `verify_restore_chain_page` (`Start.expected`),
`verify_restore_chain_reply` (`Expected.unanchored`) and `verify_restore_chain_page_with` (`verify`, with
`accepts`, `follow` and `finish` for its loop and its typed end).

Each entry stands for a `SealedRestore` that `verify_sealed_restore` already authenticated, reduced to its
`marker_position` and `previous_marker`; a head's `RestoredControlFields` are compared whole, as the code compares
them. A floor end carries the position its `RestorableFloor` evidence claims and whether `verify_restorable_floor`
authenticated it.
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

/-- `verify_restore_chain_page_with`: the page's end when it verifies. -/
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

/-- Every verified page is a chain: each entry's `previous_marker` equals the next entry's `marker_position`. -/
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
