import RTDB.Read.WholeAnswer

set_option autoImplicit false

/-!
# RTDB.Read.JoinPages

The pages of a spatial join, of a nearest join and of a list of instant series.

* A position in a strict order divides an answer (`a_position_divides`), also between two hits at one distance. So a
  cursor that names the whole position gives each hit once (`WholeAnswer.each_row_exactly_once`). One that names the
  distance alone does not (`a_distance_alone_loses_a_tie`).
* `the_first_are_the_nearest`: no hit that a nearest join leaves out is nearer than one it lists. Hits tied at the limit
  are told apart by the rest of the position, so every read lists the same ones (`a_tie_has_one_answer`).
* `a_whole_list_or_a_full_one`: a list that says that more hits follow must be full. Otherwise it is short of some of
  the nearest, and nothing reads the rest (`a_short_list_hides_a_neighbour`).
* `a_finished_join`: the pages of a spatial join, joined, are the pairs of the whole join, wherever each page stops:
  after a left row or inside its matches. `each_pair_exactly_once` says that none occurs twice.
* `nearest_pages_are_whole`: a nearest join stops only after a left row, so its pages are those of its left ranking.
* `a_settled_ring_is_the_page`: a distance read that has read every hit within a reach, and holds a full page within it,
  has the page of the whole radius. A page that also holds a hit past the reach need not be it
  (`a_hit_past_the_ring_hides_a_nearer_one`). `the_last_ring_is_whole` is the end at the radius, and
  `a_settled_read_has_its_page` joins both to the test that `widen` makes.
* `an_early_stop_has_the_page`: a ranked read that stops at the first hit past the edge of its page has the page of the
  whole read. A stop at a hit that only ties with the edge can lose it (`a_stop_at_a_tie_loses_a_hit`).
* `a_finished_series`: the samples of every selected series come once, in the order of the series and then of time.

Rust refinement: `rtdb_query::sections::text::RankedText::take_chunk` and `query::ranked::RankedWindow::beyond_page` for the early stop,
with Verus area `text_chunk` for how far the hits are ordered; that a selection leaves the least remaining hit first is a
premise on the standard library. `rtdb_query::sections::query::SpatialProbe::widen` for the rings, with Verus and link area `leaf_cover` for
the leaves that each one seeks and for the test that settles the page; `rtdb_typed_model::read::{join_answer, nearest_answer}`, `query::ranked::RankedPosition` and
`RankOrder::compare_position`, `read::series::select`. Premises, by reading: the order of positions is strict, since a
page refuses two hits with one position; each right read is the ranked read of its left row at the cut of the join; and
a cursor resumes the same left row (its digest is checked). For the rings: the leaves of a reach hold every fact
within it, which is a property of the float geometry of the cell cover.
-/

namespace RTDB.Read.JoinPages

open RTDB.Read.WholeAnswer

/-! ## Positions and ties -/

section Positions

variable {H : Type} {before : H → H → Prop}

/-- The hits up to one position come first, whatever their distance. -/
theorem a_position_divides [DecidableEq H] [DecidableRel before]
    (transitive : ∀ a b c, before a b → before b c → before a c) (p : H) {whole : List H}
    (ordered : whole.Pairwise before) : Divides whole (fun h => decide (h = p ∨ before h p)) := by
  unfold Divides
  refine List.Pairwise.imp ?_ ordered
  intro a b earlier held
  have reached : b = p ∨ before b p := of_decide_eq_true held
  show decide (a = p ∨ before a p) = true
  apply decide_eq_true
  rcases reached with same | sooner
  · exact Or.inr (by rw [← same]; exact earlier)
  · exact Or.inr (transitive a b p earlier sooner)

/-- A nearest list of `per` hits holds the nearest ones: each comes before each hit left out, and is no further. -/
theorem the_first_are_the_nearest (distance : H → Nat) (ranks : ∀ a b, before a b → distance a ≤ distance b)
    (per : Nat) {hits : List H} (ordered : hits.Pairwise before) :
    ∀ kept, kept ∈ hits.take per → ∀ other, other ∈ hits.drop per →
      before kept other ∧ distance kept ≤ distance other := by
  intro kept inside other outside
  have split : (hits.take per ++ hits.drop per).Pairwise before := by
    rw [List.take_append_drop]
    exact ordered
  have earlier := (List.pairwise_append.mp split).2.2 kept inside other outside
  exact ⟨earlier, ranks kept other earlier⟩

/-- Two reads that rank the same hits list the same ones, ties at the limit included. -/
theorem a_tie_has_one_answer (asymmetric : ∀ a b, before a b → ¬ before b a) (per : Nat) {left right : List H}
    (first : left.Pairwise before) (second : right.Pairwise before) (same : ∀ h, h ∈ left ↔ h ∈ right) :
    left.take per = right.take per := by
  rw [RTDB.Read.PageCursor.same_rows asymmetric left right first second same]

/-- A list that names what follows only when it is full is the first `per` hits. Rust `request_limit::is_whole_list`. -/
theorem a_whole_list_or_a_full_one {rows rest : List H} {per : Nat} (within : rows.length ≤ per)
    (full : rest ≠ [] → per ≤ rows.length) : rows = (rows ++ rest).take per := by
  cases rest with
  | nil => rw [List.append_nil, List.take_of_length_le within]
  | cons h t => rw [List.take_append_of_le_length (full (List.cons_ne_nil h t)), List.take_of_length_le within]

/-- `edge` is the first hit that the page excludes, for its number of rows or its bytes, and `next` the least hit that is
not read yet. When `next` comes after `edge`, the hits of the page are among those read. `kept` is what the row check
leaves. The edge only moves forward to an earlier hit, so a stop stays right. -/
theorem an_early_stop_has_the_page [DecidableRel before] (asymmetric : ∀ a b, before a b → ¬ before b a)
    (transitive : ∀ a b c, before a b → before b c → before a c) (kept : H → Bool) (edge next : H) (read rest : List H)
    (ordered : (next :: rest).Pairwise before) (past : before edge next) :
    ((read ++ next :: rest).filter fun h => kept h && decide (before h edge)) =
      read.filter fun h => kept h && decide (before h edge) := by
  have none_left : ((next :: rest).filter fun h => kept h && decide (before h edge)) = [] := by
    refine List.filter_eq_nil_iff.mpr fun h member on_page => ?_
    have early : before h edge := of_decide_eq_true (Bool.and_eq_true_iff.mp on_page).2
    rcases List.mem_cons.mp member with is | later
    · rw [is] at early
      exact asymmetric edge next past early
    · exact asymmetric edge h (transitive edge next h past ((List.pairwise_cons.mp ordered).1 h later)) early
  rw [List.filter_append, none_left, List.append_nil]

/-! ## Rings of a distance read -/

/-- `seen` holds every hit within `reach`, and maybe some past it. When the first `n` seen hits are all within `reach`,
they are the first `n` of all hits, so no hit outside the rings can enter the page. -/
theorem a_settled_ring_is_the_page (distance : H → Nat) (seen : H → Bool) (reach : Nat) :
    ∀ (n : Nat) (hits : List H), hits.Pairwise (fun a b => distance a ≤ distance b) →
      (∀ h, h ∈ hits → distance h ≤ reach → seen h = true) → n ≤ (hits.filter seen).length →
      (∀ h, h ∈ (hits.filter seen).take n → distance h ≤ reach) → (hits.filter seen).take n = hits.take n
  | 0, hits, _, _, _, _ => by rw [List.take_zero, List.take_zero]
  | _ + 1, [], _, _, _, _ => rfl
  | n + 1, h :: rest, ordered, near, full, inside => by
    obtain ⟨first, later⟩ := List.pairwise_cons.mp ordered
    by_cases met : seen h = true
    · rw [List.filter_cons_of_pos met] at full inside ⊢
      rw [List.take_succ_cons] at inside ⊢
      rw [List.take_succ_cons, a_settled_ring_is_the_page distance seen reach n rest later
        (fun other member => near other (List.mem_cons_of_mem _ member)) (Nat.le_of_succ_le_succ full)
        (fun other member => inside other (List.mem_cons_of_mem _ member))]
    · rw [List.filter_cons_of_neg met] at full inside
      cases found : rest.filter seen with
      | nil =>
        rw [found] at full
        exact absurd full (Nat.not_succ_le_zero n)
      | cons k more =>
        rw [found, List.take_succ_cons] at inside
        have listed : k ∈ rest.filter seen := by
          rw [found]
          exact List.mem_cons_self
        have close : distance h ≤ reach :=
          Nat.le_trans (first k (List.mem_filter.mp listed).1) (inside k List.mem_cons_self)
        exact absurd (near h List.mem_cons_self close) met

/-- A ring that reaches every hit leaves none out, also where the page is short. -/
theorem the_last_ring_is_whole (distance : H → Nat) (seen : H → Bool) (reach : Nat) {hits : List H}
    (near : ∀ h, h ∈ hits → distance h ≤ reach → seen h = true) (all : ∀ h, h ∈ hits → distance h ≤ reach) :
    hits.filter seen = hits :=
  List.filter_eq_self.mpr fun h member => near h member (all h member)

/-- Whether the rings that were read decide the page. Rust `leaf_range::settles`, by link area `leaf_cover`. -/
def settles (reached : Bool) (lookahead : Option Bool) : Bool :=
  reached || match lookahead with
    | some within => within
    | none => false

/-- What `widen` asks after a ring: `hits` are all hits in rank order, `seen` those that the rings lead to, and the
lookahead is the seen hit after a page of `per`. Where it settles, the page is the one of the whole radius. -/
theorem a_settled_read_has_its_page (distance : H → Nat) (seen : H → Bool) (reach per : Nat) (reached : Bool)
    {hits : List H} (ordered : hits.Pairwise fun a b => distance a ≤ distance b)
    (near : ∀ h, h ∈ hits → distance h ≤ reach → seen h = true)
    (last : reached = true → ∀ h, h ∈ hits → distance h ≤ reach)
    (settled : settles reached ((hits.filter seen)[per]?.map fun h => decide (distance h ≤ reach)) = true) :
    (hits.filter seen).take per = hits.take per := by
  cases reached with
  | true => rw [the_last_ring_is_whole distance seen reach near (last rfl)]
  | false =>
    cases next : (hits.filter seen)[per]? with
    | none => simp [settles, next] at settled
    | some after =>
      have within : distance after ≤ reach := by simpa [settles, next] using settled
      obtain ⟨full, is⟩ := List.getElem?_eq_some_iff.mp next
      have ranked := ordered.filter seen
      have inside : ∀ h, h ∈ (hits.filter seen).take (per + 1) → distance h ≤ reach := by
        intro h among
        obtain ⟨at_, below, here⟩ := List.mem_take_iff_getElem.mp among
        have short : at_ < (hits.filter seen).length := Nat.lt_of_lt_of_le below (Nat.min_le_right _ _)
        have early : at_ ≤ per := Nat.le_of_lt_succ (Nat.lt_of_lt_of_le below (Nat.min_le_left _ _))
        rw [← here]
        rcases Nat.lt_or_eq_of_le early with sooner | same
        · have rises : distance (hits.filter seen)[at_] ≤ distance (hits.filter seen)[per] :=
            List.pairwise_iff_getElem.mp ranked at_ per short full sooner
          rw [is] at rises
          exact Nat.le_trans rises within
        · subst same
          rw [is]
          exact within
      have page := a_settled_ring_is_the_page distance seen reach (per + 1) hits ordered near full inside
      have cut := congrArg (List.take per) page
      rwa [List.take_take, List.take_take, Nat.min_eq_left (Nat.le_add_right per 1)] at cut

end Positions

/-! ## Correlated nearest requests -/

inductive LeftRank where
  | text
  | spatial
  | exactVector
  | approximateVector
  | implicitVector

inductive LeftPage where
  | unsupported
  | embeddedCursor
  | ranked (limit : Nat)

inductive LeftFault where
  | unsupported
  | embeddedCursor
  | limit

def nearestPage (rank : LeftRank) (limit : Nat) (embedded : Bool) : LeftPage :=
  match rank with
  | .text | .spatial | .exactVector => if embedded then .embeddedCursor else .ranked limit
  | .approximateVector | .implicitVector => .unsupported

def leftIssue (page : LeftPage) (rows : Nat) : Option LeftFault :=
  match page with
  | .unsupported => some .unsupported
  | .embeddedCursor => some .embeddedCursor
  | .ranked limit => if 0 < limit ∧ limit ≤ rows then none else some .limit

theorem nearest_source_iff (rank : LeftRank) (limit rows : Nat) (embedded : Bool) :
    leftIssue (nearestPage rank limit embedded) rows = none ↔
      (rank = .text ∨ rank = .spatial ∨ rank = .exactVector) ∧
        embedded = false ∧ 0 < limit ∧ limit ≤ rows := by
  by_cases fits : 0 < limit ∧ limit ≤ rows <;>
    cases rank <;> cases embedded <;> simp [nearestPage, leftIssue, fits]

/-! ## Pairs -/

section Pairs

variable {L M : Type}

/-- A spatial continuation names a left row as well as the completed rows before it.
This tests the page capacity, before reading the actual page. -/
def cursorRoom (skip : Option Nat) (rows : Nat) : Prop :=
  match skip with
  | none => True
  | some done => ∃ rest, rows = done + 1 + rest

/-- Every position of a full page that passes the cursor gate leaves a left row to resume. -/
theorem a_cursor_leaves_a_row (page : List L) (done : Nat) :
    cursorRoom (some done) page.length ↔ 0 < (page.drop done).length := by
  rw [List.length_drop]
  change (∃ rest, page.length = done + 1 + rest) ↔ 0 < page.length - done
  constructor
  · rintro ⟨rest, length⟩
    omega
  · intro left
    exact ⟨page.length - (done + 1), by omega⟩

/-- The pairs of left rows with the matches each still owes, in the order of the join. -/
def pairs (owed : List (L × List M)) : List (L × M) := owed.flatMap fun row => row.2.map fun m => (row.1, m)

/-- One page: what was owed, the pairs it gives and what is owed after it. It completes left rows, also ones without a
match, and stops after one of them or inside the matches of the next. -/
inductive JoinPage : List (L × List M) → List (L × M) → List (L × List M) → Prop
  | stop (owed : List (L × List M)) : JoinPage owed [] owed
  | inside (l : L) (shown rest : List M) (owed : List (L × List M)) :
      JoinPage ((l, shown ++ rest) :: owed) (shown.map fun m => (l, m)) ((l, rest) :: owed)
  | complete (l : L) (found : List M) {owed next : List (L × List M)} {shown : List (L × M)}
      (later : JoinPage owed shown next) :
      JoinPage ((l, found) :: owed) ((found.map fun m => (l, m)) ++ shown) next

/-- A page gives the first pairs owed and leaves the rest. -/
theorem a_page_owes_the_rest {owed next : List (L × List M)} {shown : List (L × M)}
    (page : JoinPage owed shown next) : shown ++ pairs next = pairs owed := by
  induction page with
  | stop => rfl
  | inside l shown rest owed => simp [pairs, List.append_assoc]
  | complete l found later joined =>
    rw [List.append_assoc, joined]
    simp [pairs]

/-- The pages of one cursor. Each starts at what the one before it left. -/
inductive JoinPages : List (L × List M) → List (List (L × M)) → List (L × List M) → Prop
  | none (owed : List (L × List M)) : JoinPages owed [] owed
  | page {owed middle next : List (L × List M)} {shown : List (L × M)} {rest : List (List (L × M))}
      (first : JoinPage owed shown middle) (later : JoinPages middle rest next) : JoinPages owed (shown :: rest) next

theorem pages_owe_the_rest {owed next : List (L × List M)} {pages : List (List (L × M))}
    (reads : JoinPages owed pages next) : pages.flatten ++ pairs next = pairs owed := by
  induction reads with
  | none => rfl
  | page first later joined =>
    rw [List.flatten_cons, List.append_assoc, joined, a_page_owes_the_rest first]

/-- A cursor that owes nothing more has given the whole join. -/
theorem a_finished_join {owed next : List (L × List M)} {pages : List (List (L × M))}
    (reads : JoinPages owed pages next) (finished : pairs next = []) : pages.flatten = pairs owed := by
  have all := pages_owe_the_rest reads
  rw [finished, List.append_nil] at all
  exact all

/-- With each left row once and each of its matches once, each pair occurs once. -/
theorem each_pair_exactly_once : ∀ {owed : List (L × List M)}, (owed.map Prod.fst).Nodup →
    (∀ row, row ∈ owed → row.2.Nodup) → (pairs owed).Nodup
  | [], _, _ => List.nodup_nil
  | (l, found) :: rest, lefts, rights => by
    have parts : l ∉ rest.map Prod.fst ∧ (rest.map Prod.fst).Nodup := List.nodup_cons.mp lefts
    have once : found.Pairwise (· ≠ ·) := rights (l, found) List.mem_cons_self
    have later : (pairs rest).Pairwise (· ≠ ·) :=
      each_pair_exactly_once parts.2 fun row member => rights row (List.mem_cons_of_mem _ member)
    show ((found.map fun m => (l, m)) ++ pairs rest).Pairwise (· ≠ ·)
    refine List.pairwise_append.mpr ⟨?_, later, ?_⟩
    · refine List.pairwise_map.mpr (List.Pairwise.imp ?_ once)
      intro a b apart same
      exact apart (congrArg Prod.snd same)
    · intro x here y there same
      obtain ⟨m, _, made⟩ := List.mem_map.mp here
      have listed : y ∈ rest.flatMap (fun row => row.2.map fun m => (row.1, m)) := there
      obtain ⟨row, member, inside⟩ := List.mem_flatMap.mp listed
      obtain ⟨n, _, other⟩ := List.mem_map.mp inside
      have key : row.1 = l := by
        have right : row.1 = y.1 := congrArg Prod.fst other
        have left : l = x.1 := congrArg Prod.fst made
        rw [right, ← same, ← left]
      exact parts.1 (List.mem_map.mpr ⟨row, member, key⟩)

/-! ## A nearest join -/

/-- Each left row with the first `per` hits of its own ranking. -/
def listed (near : L → List M) (per : Nat) (lefts : List L) : List (L × List M) :=
  lefts.map fun l => (l, (near l).take per)

/-- The pages of the left ranking, each with its lists, are the whole nearest join. -/
theorem nearest_pages_are_whole (near : L → List M) (per : Nat) : ∀ pages : List (List L),
    (pages.map (listed near per)).flatten = listed near per pages.flatten
  | [] => rfl
  | page :: rest => by
    show listed near per page ++ (rest.map (listed near per)).flatten = listed near per (page ++ rest.flatten)
    rw [nearest_pages_are_whole near per rest]
    simp [listed]

/-! ## Instant series -/

/-- The order of a list of series: by series, and in one series by time. -/
def inOrder (lower : L → L → Prop) (earlier : M → M → Prop) (x y : L × M) : Prop :=
  lower x.1 y.1 ∨ (x.1 = y.1 ∧ earlier x.2 y.2)

theorem in_order_transitive {lower : L → L → Prop} {earlier : M → M → Prop}
    (series : ∀ a b c, lower a b → lower b c → lower a c) (time : ∀ a b c, earlier a b → earlier b c → earlier a c) :
    ∀ x y z, inOrder lower earlier x y → inOrder lower earlier y z → inOrder lower earlier x z := by
  intro x y z first second
  rcases first with below | ⟨same, sooner⟩
  · rcases second with next | ⟨equal, _⟩
    · exact Or.inl (series _ _ _ below next)
    · exact Or.inl (by rw [← equal]; exact below)
  · rcases second with next | ⟨equal, later⟩
    · exact Or.inl (by rw [same]; exact next)
    · exact Or.inr ⟨same.trans equal, time _ _ _ sooner later⟩

/-- The samples of ascending series, each series ascending in time, are in one strict order. -/
theorem a_listing_is_in_order {lower : L → L → Prop} {earlier : M → M → Prop} :
    ∀ {series : List (L × List M)}, (series.map Prod.fst).Pairwise lower →
      (∀ row, row ∈ series → row.2.Pairwise earlier) → (pairs series).Pairwise (inOrder lower earlier)
  | [], _, _ => List.Pairwise.nil
  | (l, found) :: rest, ascending, times => by
    have parts : (∀ key, key ∈ rest.map Prod.fst → lower l key) ∧ (rest.map Prod.fst).Pairwise lower :=
      List.pairwise_cons.mp ascending
    have mine : found.Pairwise earlier := times (l, found) List.mem_cons_self
    have later : (pairs rest).Pairwise (inOrder lower earlier) :=
      a_listing_is_in_order parts.2 fun row member => times row (List.mem_cons_of_mem _ member)
    show ((found.map fun m => (l, m)) ++ pairs rest).Pairwise (inOrder lower earlier)
    refine List.pairwise_append.mpr ⟨?_, later, ?_⟩
    · refine List.pairwise_map.mpr (List.Pairwise.imp ?_ mine)
      intro a b sooner
      exact Or.inr ⟨rfl, sooner⟩
    · intro x here y there
      obtain ⟨m, _, made⟩ := List.mem_map.mp here
      have inside : y ∈ rest.flatMap (fun row => row.2.map fun m => (row.1, m)) := there
      obtain ⟨row, member, held⟩ := List.mem_flatMap.mp inside
      obtain ⟨n, _, other⟩ := List.mem_map.mp held
      rw [← made, ← other]
      exact Or.inl (parts.1 row.1 (List.mem_map.mpr ⟨row, member, rfl⟩))

/-- Over the pages of a finished cursor, each sample of each series comes once and in order, but for what an erase
removed. The stop of a page is the position of its last sample (`a_position_divides`, `in_order_transitive`). -/
theorem a_finished_series {lower : L → L → Prop} {earlier : M → M → Prop} (apart : ∀ l, ¬ lower l l)
    (strict : ∀ m, ¬ earlier m m) {series : List (L × List M)} (ascending : (series.map Prod.fst).Pairwise lower)
    (times : ∀ row, row ∈ series → row.2.Pairwise earlier) {pages : List (Page (L × M))}
    (reads : Reads (pairs series) (fun _ => false) pages (fun _ => true)) :
    (given pages).Pairwise (inOrder lower earlier) ∧ (given pages).Nodup ∧
      (∀ sample, sample ∈ given pages → sample ∈ pairs series) ∧
      ∀ sample, sample ∈ pairs series → (∀ p, p ∈ pages → p.gone sample = false) → sample ∈ given pages :=
  each_row_exactly_once reads (a_listing_is_in_order ascending times) fun sample held => by
    rcases held with below | ⟨_, sooner⟩
    · exact apart _ below
    · exact strict _ sooner

end Pairs

namespace Controls

/-- Two hits at distance 5, and a page that ends after the first. A cursor that names only the distance goes on past 5
and loses the second. -/
theorem a_distance_alone_loses_a_tie :
    let whole : List (Nat × Nat) := [(5, 1), (5, 2)]
    whole.take 1 ++ whole.filter (fun h => decide (5 < h.1)) ≠ whole := by decide

/-- The page excludes (5, 3), read from another source, and the next hit is (5, 2). A stop at an equal distance loses it. -/
theorem a_stop_at_a_tie_loses_a_hit :
    let page : List (Nat × Nat) → List (Nat × Nat) := List.filter fun h => decide (h.1 < 5 ∨ h.1 = 5 ∧ h.2 < 3)
    page ([(4, 1)] ++ [(5, 2)]) ≠ page [(4, 1)] := by decide

/-- A list of two that shows one hit and says that more follow is not the two nearest. -/
theorem a_short_list_hides_a_neighbour : ([1] : List Nat) ≠ ([1] ++ [2]).take 2 := by decide

/-- Hits at distances 1, 3 and 4, a ring of reach 2, and a posting of that ring that also leads to the hit at 4. Two hits
are seen, but they are not the two nearest. -/
theorem a_hit_past_the_ring_hides_a_nearer_one :
    let seen : Nat → Bool := fun distance => distance != 3
    (([1, 3, 4] : List Nat).filter seen).take 2 ≠ ([1, 3, 4] : List Nat).take 2 := by decide

end Controls

end RTDB.Read.JoinPages
