import RTDB.Read.Maintenance

set_option autoImplicit false

namespace RTDB.Read.Contributors

open RTDB.Read.Maintenance

variable {Row Key Group Answer : Type} [DecidableEq Group]

/-- A tuple occurs only in the run of its projected group.
The full tuple remains the secondary key, so projecting is lossless. -/
def run (group : Key → Group) (seed : Bag Key) (g : Group) : Bag Key :=
  fun k => if group k = g then seed k else 0

theorem recover (group : Key → Group) (seed : Bag Key) (k : Key) :
    run group seed (group k) k = seed k := by
  simp [run]

/-- Replacing just the runs with nonzero net changes yields the complete
new index, even if an old run disappears or a new one was absent. -/
theorem replace_exact (w : Row → Key → Int) (group : Key → Group)
    (before after : List Row) (d : Delta Row) (h : Covers before after d)
    (hit : Group → Bool) (complete : ∀ g, affected w group d g → hit g = true) :
    (fun g => if hit g then run group (patch w (derive w before) d) g
              else run group (derive w before) g) = run group (derive w after) := by
  rw [← patch_exact w before after d h]
  funext g k
  by_cases yes : hit g = true
  · simp [yes]
  by_cases member : group k = g
  · have same : derive w d.added k = derive w d.removed k := by
      apply Classical.byContradiction
      intro changed
      exact yes (complete g ⟨k, member, changed⟩)
    simp [yes, run, member, patch, same]
  · simp [yes, run, member]

/-- Locality follows from the actual restriction operation for any observation
of one run, including nonlinear distinct counts and extrema. -/
theorem compare_runs (w : Row → Key → Int) (group : Key → Group)
    (fold : Group → Bag Key → Answer) (before after : List Row) (d : Delta Row)
    (h : Covers before after d)
    (quiet : ∀ g, affected w group d g →
      fold g (run group (patch w (derive w before) d) g) =
      fold g (run group (derive w before) g)) :
    (fun g => fold g (run group (derive w after) g)) =
    (fun g => fold g (run group (derive w before) g)) := by
  refine quiet_exact w group (fun g bag => fold g (run group bag g)) ?_ before after d h quiet
  intro g x y agree
  apply congrArg (fold g)
  funext k
  by_cases member : group k = g
  · simp [run, member, agree k member]
  · simp [run, member]

/-- Permutations within the two signs of a covered batch produce the
same indexed observations as rebuilding every group at the final cut. -/
theorem consolidated_runs (w : Row → Key → Int) (group : Key → Group)
    (fold : Group → Bag Key → Answer) (a b c : List Row) (first second batch : Delta Row)
    (ab : Covers a b first) (bc : Covers b c second)
    (exits : batch.removed.Perm (first.removed ++ second.removed))
    (entries : batch.added.Perm (first.added ++ second.added)) :
    (fun g => fold g (run group (patch w (derive w a) batch) g)) =
    (fun g => fold g (run group (derive w c) g)) :=
  consolidated_exact w (fun bag g => fold g (run group bag g))
    a b c first second batch ab bc exits entries

/-- A stored posting is charged once regardless of multiplicity. -/
def charge (bytes count : Nat) := if count = 0 then 0 else bytes

theorem duplicate_charge (bytes copies : Nat) :
    charge bytes (copies + 1) = bytes ∧ charge bytes 0 = 0 := by
  simp [charge]

/-- Checked replacement of the touched footprint preserves the full cost.
The unchanged partition includes opposite-side counters whose width is fixed. -/
theorem replace_cost (limit retained untouched old fresh : Nat)
    (seed : retained = untouched + old) :
    retained - old + fresh = untouched + fresh ∧
    (retained - old + fresh ≤ limit ↔ untouched + fresh ≤ limit) := by
  omega

/-- The order includes the tie key. Given an unchanged resident prefix and
two arbitrary tails certified to follow it, neither the visible answer nor
the existence of another hit depends on edits in those tails. -/
theorem unseen_quiet (resident oldTail newTail : List Row) (k : Nat)
    (lookahead : k < resident.length) :
    (resident ++ oldTail).take k = (resident ++ newTail).take k ∧
    k < (resident ++ oldTail).length ∧ k < (resident ++ newTail).length := by
  constructor
  · rw [List.take_append_of_le_length (Nat.le_of_lt lookahead),
        List.take_append_of_le_length (Nat.le_of_lt lookahead)]
  · simp only [List.length_append]
    omega

theorem missing_lookahead :
    ([1] ++ [2]).take 1 = ([1] ++ ([] : List Nat)).take 1 ∧
    1 < ([1, 2] : List Nat).length ∧ ¬ 1 < ([1] : List Nat).length := by
  decide

section Retained

variable [DecidableEq Key]

/-- Encode positive multiplicities in traversal order. Absent keys read as zero. -/
def retain (bag : Bag Key) : List Key → List (Key × Nat)
  | [] => []
  | k :: ks => if bag k = 0 then retain bag ks
               else (k, (bag k).toNat) :: retain bag ks

def reload : List (Key × Nat) → Bag Key
  | [], _ => 0
  | (key, n) :: rest, k => if k = key then (n : Int) else reload rest k

theorem reload_retained (bag : Bag Key) (keys : List Key)
    (live : ∀ k, 0 ≤ bag k) (support : ∀ k, bag k ≠ 0 → k ∈ keys) :
    reload (retain bag keys) = bag := by
  funext k
  have lookup : ∀ ks : List Key,
      reload (retain bag ks) k = if k ∈ ks then bag k else 0 := by
    intro ks
    induction ks with
    | nil => simp [retain, reload]
    | cons x xs ih =>
      by_cases same : k = x
      · subst x
        by_cases zero : bag k = 0
        · simp [retain, zero, ih]
        · simp [retain, zero, reload, Int.toNat_of_nonneg (live k)]
      · by_cases zero : bag x = 0 <;> simp [retain, zero, reload, same, ih]
  rw [lookup]
  by_cases zero : bag k = 0
  · simp [zero]
  · simp [support k zero]

/-- The selected commit is reconstructed from signed images. Even a future
observation that reads the entire bag cannot distinguish the reopened seed. -/
theorem reload_continuation (w : Row → Key → Int) (a b : List Row)
    (d : Delta Row) (covered : Covers a b d) (keys : List Key)
    (live : ∀ k, 0 ≤ derive w b k)
    (support : ∀ k, derive w b k ≠ 0 → k ∈ keys)
    (future : Bag Key → Answer) :
    future (reload (retain (patch w (derive w a) d) keys)) = future (derive w b) := by
  rw [patch_exact w a b d covered, reload_retained _ keys live support]

/-- A matcher is volatile. Recovery starts from the original authenticated
recipe and needs a complete interval, including for a quiet result. -/
def reopen (w : Row → Key → Int) (seed : Option (List (Key × Nat)))
    (history : Option (Delta Row)) : Option (Bag Key) := do
  let stored ← seed
  let d ← history
  return patch w (reload stored) d

theorem crash_replay (w : Row → Key → Int) (a b : List Row) (keys : List Key)
    (live : ∀ k, 0 ≤ derive w a k)
    (support : ∀ k, derive w a k ≠ 0 → k ∈ keys)
    (d : Delta Row) (covered : Covers a b d) (future : Bag Key → Answer) :
    let seed := some (retain (derive w a) keys)
    (reopen w seed (some d)).map future = some (future (derive w b)) ∧
    (reopen w seed (some ⟨[], []⟩)).map future = some (future (derive w a)) ∧
    reopen w seed none = none ∧ reopen w none (some d) = none := by
  have empty : patch w (derive w a) ⟨[], []⟩ = derive w a := by
    funext k
    simp [patch, derive]
  simp [reopen, reload_retained _ keys live support, empty, patch_exact w a b d covered]

end Retained

/-- Model an extremum by its ordered rank, reversing rank for maximum.
The unchanged winner may be better than the first retained tuple. -/
def best (start : Int) : List Int → Int
  | [] => start
  | x :: xs => best (min start x) xs

theorem losing_tail (winner anchor : Int) (edits : List Int)
    (bound : winner ≤ anchor) (loses : ∀ x ∈ edits, anchor < x) :
    best winner edits = winner := by
  induction edits with
  | nil => rfl
  | cons x xs ih =>
    have worse := loses x (by simp)
    rw [best, show min winner x = winner by omega]
    exact ih (fun y hy => loses y (by simp [hy]))

theorem runner_up_matters :
    best 1 [2] = best 1 [3] ∧ best 2 [] ≠ best 3 [] := by
  decide

/-- Publish the candidate root only after every changed count is in range
and the observation is accepted. An invalid edit discards earlier paths. -/
def install (old next : Bag Key) (changed : List Key) (accepted : Bool) : Bag Key :=
  if accepted && changed.all (fun k => decide (0 ≤ next k ∧ next k ≤ 9223372036854775807))
  then next else old

theorem rejected_path (old next : Bag Key) (changed : List Key) (k : Key)
    (member : k ∈ changed) (bad : next k < 0 ∨ 9223372036854775807 < next k) :
    install old next changed true = old := by
  unfold install
  split
  · rename_i h
    simp only [Bool.true_and, List.all_eq_true, decide_eq_true_eq] at h
    have := h k member
    omega
  · rfl

theorem checked_replay (w : Row → Key → Int) (a b c : List Row)
    (d e : Delta Row) (ab : Covers a b d) (bc : Covers b c e)
    (changed : List Key)
    (fits : ∀ k ∈ changed, 0 ≤ derive w b k ∧ derive w b k ≤ 9223372036854775807) :
    patch w (install (derive w a) (patch w (derive w a) d) changed true) e = derive w c := by
  rw [patch_exact w a b d ab]
  have ok : install (derive w a) (derive w b) changed true = derive w b := by
    unfold install
    apply ite_eq_left
    simpa only [Bool.true_and, List.all_eq_true, decide_eq_true_eq] using fits
  rw [ok, patch_exact w b c e bc]

/-- Once partitioned by the full occurrence order, either enclosing window
gives the same page. A byte-limited emission resumes at its actual length. -/
theorem occurrence_window (rows : List Row) (offset width emitted : Nat) :
    (if offset + width ≤ rows.length - offset
      then (rows.take (offset + width)).drop offset
      else (rows.drop offset).take width) = (rows.drop offset).take width ∧
    (rows.drop offset).drop emitted = rows.drop (offset + emitted) := by
  constructor
  · rw [List.take_drop]
    simp
  · rw [List.drop_drop]

/-- Every input must be consumed, including rows discarded by partition. -/
def exhaust : Nat → List Row → Bool
  | 0, [] => true
  | n + 1, _ :: rest => exhaust n rest
  | _, _ => false

theorem exhaust_exact (rows : List Row) (count : Nat) :
    exhaust count rows = true ↔ count = rows.length := by
  induction rows generalizing count with
  | nil => cases count <;> simp [exhaust]
  | cons _ rest ih => cases count <;> simp [exhaust, ih]

/-- Rows are visible winners in occurrence order. Registry entries are
already projected at the retained valid window. A duplicate grant never
duplicates an occurrence. Lower and upper are ordered registry keys. -/
def replayRows (direct : List Nat) (intervals : List (Nat × Nat))
    (registry : List (Nat × Nat)) (place : Row → Nat) (matchesRow : Row → Bool)
    (rows : List Row) : List Row :=
  rows.filter fun row => matchesRow row &&
    (direct.contains (place row) || intervals.any fun bounds =>
      registry.any fun entry => decide (bounds.1 ≤ entry.1 ∧ entry.1 < bounds.2 ∧ entry.2 = place row))

theorem replayRows_exact (direct : List Nat) (intervals registry : List (Nat × Nat))
    (place : Row → Nat) (matchesRow : Row → Bool) (rows : List Row) (row : Row) :
    row ∈ replayRows direct intervals registry place matchesRow rows ↔
      row ∈ rows ∧ matchesRow row = true ∧ (place row ∈ direct ∨
        ∃ bounds ∈ intervals, ∃ entry ∈ registry,
          bounds.1 ≤ entry.1 ∧ entry.1 < bounds.2 ∧ entry.2 = place row) := by
  simp [replayRows, List.mem_filter, Bool.and_eq_true, Bool.or_eq_true, List.any_eq_true]

/-- At a fixed projection and family, taking a key out of the remaining
registry is sound precisely because replayRows uses destination union. -/
theorem take_interval (bounds : Nat × Nat) (rest registry : List (Nat × Nat))
    (destination : Nat) :
    (∃ b ∈ bounds :: rest, ∃ e ∈ registry,
      b.1 ≤ e.1 ∧ e.1 < b.2 ∧ e.2 = destination) ↔
    (∃ e ∈ registry, bounds.1 ≤ e.1 ∧ e.1 < bounds.2 ∧ e.2 = destination) ∨
    (∃ b ∈ rest, ∃ e ∈ registry.filter (fun k => decide (¬ (bounds.1 ≤ k.1 ∧ k.1 < bounds.2))),
      b.1 ≤ e.1 ∧ e.1 < b.2 ∧ e.2 = destination) := by
  constructor
  · rintro ⟨b, hb, e, he, lo, hi, dest⟩
    by_cases hit : bounds.1 ≤ e.1 ∧ e.1 < bounds.2
    · exact Or.inl ⟨e, he, hit.1, hit.2, dest⟩
    · rcases List.mem_cons.mp hb with rfl | later
      · exact False.elim (hit ⟨lo, hi⟩)
      · exact Or.inr ⟨b, later, e, List.mem_filter.mpr ⟨he, decide_eq_true hit⟩, lo, hi, dest⟩
  · rintro (⟨e, he, lo, hi, dest⟩ | ⟨b, hb, e, he, lo, hi, dest⟩)
    · exact ⟨bounds, List.mem_cons.mpr (Or.inl rfl), e, he, lo, hi, dest⟩
    · exact ⟨b, List.mem_cons.mpr (Or.inr hb), e, (List.mem_filter.mp he).1, lo, hi, dest⟩

/-- Charge every extracted occurrence even when the member union
deduplicates its destination. Later overlapping ranges only see survivors. -/
def intervalWork : List (Nat × Nat) → List (Nat × Nat) → Nat
  | [], _ => 0
  | b :: rest, keys =>
    (keys.filter (fun k => decide (b.1 ≤ k.1 ∧ k.1 < b.2))).length +
      intervalWork rest (keys.filter (fun k => decide (¬ (b.1 ≤ k.1 ∧ k.1 < b.2))))

theorem interval_work (bounds keys : List (Nat × Nat)) :
    intervalWork bounds keys ≤ keys.length := by
  induction bounds generalizing keys with
  | nil => simp [intervalWork]
  | cons b rest ih =>
    have partition (xs : List (Nat × Nat)) :
        (xs.filter (fun k => decide (b.1 ≤ k.1 ∧ k.1 < b.2))).length +
        (xs.filter (fun k => decide (¬ (b.1 ≤ k.1 ∧ k.1 < b.2)))).length = xs.length := by
      induction xs with
      | nil => rfl
      | cons x xs h =>
        by_cases hit : b.1 ≤ x.1 ∧ x.1 < b.2
        · have keep : ¬ ¬ (b.1 ≤ x.1 ∧ x.1 < b.2) := fun no => no hit
          simp only [List.filter_cons, decide_eq_true hit, decide_eq_false keep,
            Bool.false_eq_true, ite_true, ite_false, List.length_cons]
          omega
        · simp only [List.filter_cons, decide_eq_false hit, decide_eq_true hit,
            Bool.false_eq_true, ite_true, ite_false, List.length_cons]
          omega
    rw [intervalWork]
    have count := partition keys
    have bound := ih (keys.filter (fun k => decide (¬ (b.1 ≤ k.1 ∧ k.1 < b.2))))
    omega

/-- At a place used once the direct interval scan is the whole
registry contribution. An unseen last grant can change that decision. -/
theorem one_interval (direct : List Nat) (bounds : Nat × Nat) (registry : List (Nat × Nat))
    (place : Row → Nat) (matchesRow : Row → Bool) (rows : List Row) (row : Row) :
    row ∈ replayRows direct [bounds] registry place matchesRow rows ↔
      row ∈ rows ∧ matchesRow row = true ∧ (place row ∈ direct ∨
        ∃ e ∈ registry, bounds.1 ≤ e.1 ∧ e.1 < bounds.2 ∧ e.2 = place row) := by
  rw [replayRows_exact]
  simp

theorem final_grant (prior : List (Nat × Nat)) (miss : ∀ e ∈ prior, e.2 ≠ 7) :
    7 ∉ replayRows [] [(10, 20)] prior id (fun _ => true) [7] ∧
    7 ∈ replayRows [] [(10, 20)] (prior ++ [(19, 7)]) id (fun _ => true) [7] := by
  rw [one_interval, one_interval]
  constructor
  · intro shown
    rcases shown with ⟨_, _, direct | ⟨e, he, _, _, dest⟩⟩
    · simp at direct
    · exact miss e he dest
  · exact ⟨by simp, rfl, Or.inr ⟨(19, 7), by simp, by decide, by decide, rfl⟩⟩

/-- Derive the checked tuple support from the two actual traversals.
An overflow on a disappearing key must also discard the candidate. -/
theorem replay_counter_refusal (key : Row → Key) (before after : List Row)
    (old next : Bag Key) (row : Row) (seen : row ∈ before ∨ row ∈ after)
    (bad : next (key row) < 0 ∨ 9223372036854775807 < next (key row)) :
    install old next ((before ++ after).map key) true = old :=
  rejected_path old next _ (key row) (List.mem_map.mpr ⟨row, List.mem_append.mpr seen, rfl⟩) bad

theorem boundary_miss :
    let read := fun grants => replayRows [] [(10, 20)] grants id (fun _ => true) [7]
    exhaust 0 (read [(20, 7)]) = true ∧ exhaust 0 (read [(10, 7)]) = false ∧
      read [(10, 7), (19, 7)] = [7] ∧ read [(10, 8)] = [] := by
  decide

/-- A table-wide posting can be read once for a nonempty place run. -/
theorem whole_once (first : Key) (rest : List Key) (whole : Prop) (exact : Key → Prop) :
    (∃ k ∈ first :: rest, whole ∨ exact k) ↔ whole ∨ ∃ k ∈ first :: rest, exact k := by
  constructor
  · rintro ⟨k, member, wide | hit⟩
    · exact Or.inl wide
    · exact Or.inr ⟨k, member, hit⟩
  · rintro (wide | ⟨k, member, hit⟩)
    · exact ⟨first, by simp, Or.inl wide⟩
    · exact ⟨k, member, Or.inr hit⟩

/-- A component scope includes its rank kind. Empty windows still have a
scope. Combining the dependencies may happen only after exhausting both lists. -/
def bindWindows {Scope : Type} [DecidableEq Scope] :
    List Scope → List (Scope × List Row) → Option (List (List Row))
  | [], [] => some []
  | q :: qs, (s, rows) :: rest =>
      if q = s then (bindWindows qs rest).map (rows :: ·) else none
  | _, _ => none

theorem bindWindows_exact {Scope : Type} [DecidableEq Scope]
    (queries : List Scope) (windows : List (Scope × List Row)) :
    bindWindows queries windows =
      if queries = windows.map Prod.fst then some (windows.map Prod.snd) else none := by
  induction queries generalizing windows with
  | nil => cases windows <;> simp [bindWindows]
  | cons q qs ih =>
    cases windows with
    | nil => simp [bindWindows]
    | cons w rest =>
      obtain ⟨s, rows⟩ := w
      by_cases same : q = s
      · subst s
        simp only [bindWindows, ih]
        by_cases tail : qs = rest.map Prod.fst <;> simp [tail]
      · simp [bindWindows, same]

theorem omitted_shared_window :
    bindWindows [1, 1] [(1, ([] : List Nat))] = none ∧
    bindWindows [1, 1] [(1, ([] : List Nat)), (1, [7])] = some [[], [7]] := by
  decide

/-- Scoring sees a candidate before applying the closed ceiling or the page
limit. The input is the admitted, scored stream in rank order. -/
def vectorWindow (limit ceiling : Nat) (scores : List Nat) :=
  ((scores.filter (· ≤ ceiling)).take limit, scores.length,
    (scores.filter (ceiling < ·)).length)

/-- A suffix behind a full page can be omitted from winner selection.
Its contribution to both counters is still required. -/
theorem vector_tail (limit ceiling : Nat) (front tail : List Nat)
    (full : limit ≤ (front.filter (· ≤ ceiling)).length) :
    vectorWindow limit ceiling (front ++ tail) =
      ((front.filter (· ≤ ceiling)).take limit, front.length + tail.length,
        (front.filter (ceiling < ·)).length + (tail.filter (ceiling < ·)).length) := by
  simp only [vectorWindow, List.filter_append, List.length_append, List.take_append_of_le_length full]

theorem off_page_ceiling :
    vectorWindow 1 1 [0, 1, 2] = ([0], 3, 1) ∧
    vectorWindow 1 1 [0, 1, 1] = ([0], 3, 0) := by
  decide

namespace Cursor

def lookahead (committed staged limit : Nat) : Prop := limit < committed + staged

def needsContinuation (exhausted : Bool) (selected taken : Nat) : Prop :=
  exhausted = false ∨ taken < selected

theorem settled_prefix_continues {committed staged limit taken : Nat}
    (seen : lookahead committed staged limit) (fits : taken ≤ limit) (exhausted : Bool) :
    needsContinuation exhausted (committed + staged) taken :=
  Or.inr (Nat.lt_of_le_of_lt fits seen)

def cursorAddress (place id : Nat) : Prop := 0 < place ∧ 0 < id

def selectedCommit (matched shadowed past : Bool) : Prop :=
  matched = true ∧ shadowed = false ∧ past = true

theorem no_shadowed_commit (matched past : Bool) : ¬ selectedCommit matched true past := by
  simp [selectedCommit]

theorem address_has_both_parts (place id : Nat) :
    cursorAddress place id ↔ place ≠ 0 ∧ id ≠ 0 := by
  unfold cursorAddress
  omega

def spend (remaining cost : Nat) : Option Nat :=
  if cost ≤ remaining then some (remaining - cost) else none

theorem spend_iff {remaining cost left : Nat} :
    spend remaining cost = some left ↔ cost + left = remaining := by
  unfold spend
  split <;> simp <;> omega

def initial (count : Nat) (prior : Option Nat) : Option Nat :=
  match prior with
  | none => some 0
  | some n => if 0 < n ∧ n < count then some n else none

def through (count delivered taken : Nat) (more : Bool) : Option Nat :=
  let total := delivered + taken
  if more then
    if taken = 0 ∨ count ≤ total then none else some total
  else if total = count then some total else none

theorem through_iff (count delivered taken : Nat) (more : Bool) :
    through count delivered taken more = some (delivered + taken) ↔
      (more = true ∧ 0 < taken ∧ delivered + taken < count) ∨
      (more = false ∧ delivered + taken = count) := by
  cases more <;> simp [through] <;> omega

/-- A resumed page names the ordinal through its actual last row. A
terminal response consumes the rest, including the empty initial count. -/
def progress (after : Option Nat) (returned count : Nat) (next : Option Nat) : Prop :=
  (after = none ∨ 0 < after.getD 0 ∧ after.getD 0 < count) ∧
    match next with
    | none => after.getD 0 + returned = count
    | some n => 0 < returned ∧ after.getD 0 + returned = n ∧ n < count

theorem progress_iff (after : Option Nat) (returned count : Nat) (next : Option Nat) :
    progress after returned count next ↔
      initial count after = some (after.getD 0) ∧
      through count (after.getD 0) returned next.isSome =
        some (after.getD 0 + returned) ∧
      ∀ n, next = some n → n = after.getD 0 + returned := by
  rw [through_iff]
  cases after <;> cases next <;> simp [progress, initial] <;> omega

variable {T K : Type}

/-- Check adjacent coordinates, starting with the predecessor's last
actual delivery. No global ordering of the source walk is assumed. -/
def follows (lt : T → T → Prop) (prior : Option T) : List T → Prop
  | [] => True
  | a :: rest => (∀ p, prior = some p → lt p a) ∧ follows lt (some a) rest

theorem follows_append (lt : T → T → Prop) (prior : Option T) (xs ys : List T)
    (populated : xs ≠ []) (left : follows lt prior xs)
    (right : follows lt xs.getLast? ys) : follows lt prior (xs ++ ys) := by
  induction xs generalizing prior with
  | nil => contradiction
  | cons a xs ih =>
    rw [List.cons_append, follows]
    rw [follows] at left
    refine ⟨left.1, ?_⟩
    cases xs with
    | nil => exact right
    | cons b rest => exact ih (some a) (by simp) left.2 right

theorem follows_strict (lt : T → T → Prop) (trans : ∀ a b c, lt a b → lt b c → lt a c)
    (prior : Option T) (xs : List T) (steps : follows lt prior xs) :
    xs.Pairwise lt ∧ ∀ p, prior = some p → ∀ x ∈ xs, lt p x := by
  induction xs generalizing prior with
  | nil => simp
  | cons a rest ih =>
    rw [follows] at steps
    obtain ⟨ordered, after⟩ := ih (some a) steps.2
    refine ⟨List.pairwise_cons.mpr ⟨after a rfl, ordered⟩, ?_⟩
    intro p previous x member
    rcases List.mem_cons.mp member with rfl | later
    · exact steps.1 p previous
    · exact trans p a x (steps.1 p previous) (after a rfl x later)

/-- A completed redemption starts at zero and echoes each next position.
A standalone request with a caller-chosen offset is not a redemption. -/
def drain (lt : T → T → Prop) (eligible : T → Prop) (count : Nat)
    (prior : Option T) (delivered : Nat) : List (List T) → Prop
  | [] => False
  | page :: rest =>
    (∀ x ∈ page, eligible x) ∧ follows lt prior page ∧
      through count delivered page.length (!rest.isEmpty) = some (delivered + page.length) ∧
      (rest = [] ∨ drain lt eligible count page.getLast? (delivered + page.length) rest)

theorem drain_exact (lt : T → T → Prop) (eligible : T → Prop) (count : Nat)
    (prior : Option T) (delivered : Nat) (pages : List (List T))
    (ok : drain lt eligible count prior delivered pages) :
    (∀ x ∈ pages.flatten, eligible x) ∧ follows lt prior pages.flatten ∧
      delivered + pages.flatten.length = count := by
  induction pages generalizing prior delivered with
  | nil => simp [drain] at ok
  | cons page rest ih =>
    rw [drain, through_iff] at ok
    obtain ⟨members, ordered, size, next⟩ := ok
    rw [List.flatten_cons]
    by_cases done : rest = []
    · subst rest
      simp only [List.flatten_nil, List.append_nil]
      exact ⟨members, ordered, by simpa using size⟩
    · have nonempty : rest.isEmpty = false := List.isEmpty_eq_false_iff.mpr done
      simp only [nonempty, Bool.not_false, Bool.true_eq_false, false_and, or_false, true_and] at size
      obtain ⟨suffix, chained, total⟩ := ih _ _ (next.resolve_left done)
      refine ⟨?_, follows_append lt prior _ _ (List.ne_nil_of_length_pos size.1) ordered chained, ?_⟩
      · intro x member
        exact (List.mem_append.mp member).elim (members x) (suffix x)
      · rw [List.length_append]
        omega

/-- Membership and strict cursor progress suffice. Exact cardinality at
the terminal page forces coverage even for an arbitrary window schedule. -/
theorem redeemed (key : T → K) (lt : K → K → Prop)
    (trans : ∀ a b c, lt a b → lt b c → lt a c) (strict : ∀ a, ¬ lt a a)
    (eligible : T → Prop) (held : List T) (pages : List (List T))
    (members : ∀ x, eligible x → x ∈ held)
    (canonical : held.Pairwise (fun a b => lt (key a) (key b)))
    (ok : drain (fun a b => lt (key a) (key b)) eligible held.length none 0 pages) :
    pages.flatten = held ∧ (pages.flatten.map key).Nodup := by
  obtain ⟨admitted, steps, total⟩ := drain_exact _ _ _ _ _ _ ok
  have ordered := (follows_strict _ (fun a b c => trans (key a) (key b) (key c)) _ _ steps).1
  have different (a b : T) (less : lt (key a) (key b)) : key a ≠ key b := by
    intro same
    rw [same] at less
    exact strict _ less
  have unique : pages.flatten.Nodup :=
    ordered.imp (fun {a b} less eq => different a b less (congrArg key eq))
  have uniqueHeld : held.Nodup :=
    canonical.imp (fun {a b} less eq => different a b less (congrArg key eq))
  have subset : pages.flatten ⊆ held := fun {x} mem => members x (admitted x mem)
  have complete : held ⊆ pages.flatten := by
    intro x member
    apply Classical.byContradiction
    intro missing
    have longer : (x :: pages.flatten).Nodup := List.nodup_cons.mpr ⟨missing, unique⟩
    have impossible := longer.length_le_of_subset (l₂ := held) (by
      intro y mem
      rcases List.mem_cons.mp mem with rfl | later
      · exact member
      · exact subset later)
    rw [List.length_cons] at impossible
    omega
  have perm := (List.perm_ext_iff_of_nodup unique uniqueHeld).mpr
    (fun _ => ⟨fun h => subset h, fun h => complete h⟩)
  refine ⟨List.Perm.eq_of_pairwise (fun a b _ _ ab ba =>
    False.elim (strict _ (trans (key a) (key b) (key a) ab ba))) ordered canonical perm, ?_⟩
  exact List.pairwise_map.mpr (ordered.imp (fun {a b} => different a b))

/-- Reaching the exact total and staying within the selection still
admits duplicate deliveries if the cursor comparison is removed. -/
theorem repeated_boundary :
    through 2 0 1 true = some 1 ∧ through 2 1 1 false = some 2 ∧
      ¬ drain (· < ·) (fun n : Nat => n ∈ [1, 2]) 2 none 0 [[1], [1]] ∧
      drain (· < ·) (fun n : Nat => n ∈ [1, 2]) 2 none 0 [[1], [2]] := by
  simp [drain, follows, through]

/-- A standalone cursor can claim a skipped prefix, even when the last
row is genuine. The complete chain must originate at zero. -/
theorem claimed_prefix :
    initial 2 (some 1) = some 1 ∧
      drain (· < ·) (fun n : Nat => n ∈ [1, 2]) 2 (some 1) 1 [[2]] ∧
      ¬ drain (· < ·) (fun n : Nat => n ∈ [1, 2]) 2 none 0 [[2]] := by
  simp [initial, drain, follows, through]

/-- Maximal ordered prefix under two independent caps. The cost is the
projected amount debited at admission. It may be zero. -/
def fill (cost : T → Nat) : Nat → Nat → List T → List T
  | 0, _, _ => []
  | _ + 1, _, [] => []
  | n + 1, remaining, x :: xs =>
    match spend remaining (cost x) with
    | none => []
    | some left => x :: fill cost n left xs

def Fits (cost : T → Nat) (slots limit : Nat) (page : List T) : Prop :=
  page.length ≤ slots ∧ (page.map cost).sum ≤ limit

theorem fill_prefix (cost : T → Nat) (slots limit : Nat) (rows : List T) :
    Fits cost slots limit (fill cost slots limit rows) ∧
    fill cost slots limit rows ++ rows.drop (fill cost slots limit rows).length = rows := by
  induction slots generalizing limit rows with
  | zero => simp [fill, Fits]
  | succ n ih =>
    cases rows with
    | nil => simp [fill, Fits]
    | cons x xs =>
      cases paid : spend limit (cost x) with
      | none => simp [fill, paid, Fits]
      | some left =>
        obtain ⟨⟨size, bytes⟩, tail⟩ := ih left xs
        have debit := spend_iff.mp paid
        simp only [fill, paid, Fits, List.length_cons, List.map_cons, List.sum_cons,
          List.drop_succ_cons, List.cons_append, List.cons.injEq]
        exact ⟨⟨Nat.succ_le_succ size, by omega⟩, trivial, tail⟩

theorem fill_maximal (cost : T → Nat) (slots limit : Nat) (page tail : List T)
    (legal : Fits cost slots limit page) :
    page.length ≤ (fill cost slots limit (page ++ tail)).length := by
  induction page generalizing slots limit with
  | nil => exact Nat.zero_le _
  | cons x xs ih =>
    cases slots with
    | zero => simp [Fits] at legal
    | succ n =>
      simp only [Fits, List.length_cons, List.map_cons, List.sum_cons] at legal
      have paid : spend limit (cost x) = some (limit - cost x) := spend_iff.mpr (by omega)
      have next := ih n (limit - cost x) ⟨by omega, by omega⟩
      simpa only [List.cons_append, fill, paid, List.length_cons] using Nat.succ_le_succ next

variable {ε : Type}

/-- The page probe returns the number to project and the single charge.
Only the next measurement is inspected, and only while a slot remains.
An oversized first row and a failed measurement are distinct refusals. -/
def measured (probe : T → Except ε Nat) (limit : Nat) :
    Nat → Nat → Nat → List T → Except ε (Option (Nat × Nat))
  | 0, i, remaining, _ => .ok (some (i, limit - remaining))
  | _ + 1, i, remaining, [] => .ok (some (i, limit - remaining))
  | n + 1, i, remaining, x :: xs =>
    match probe x with
    | .error e => .error e
    | .ok bytes =>
      match spend remaining bytes with
      | none => .ok (if i = 0 then none else some (i, limit - remaining))
      | some left => measured probe limit n (i + 1) left xs

/-- A measurement failure is reported exactly when a slot is available
after a completely measured, affordable prefix. A malformed row beyond
either stopping boundary cannot affect this page. -/
theorem measured_error_iff (probe : T → Except ε Nat) (limit slots i remaining : Nat)
    (rows : List T) (e : ε) :
    measured probe limit slots i remaining rows = .error e ↔
      ∃ (pre : List T) (bad : T) (tail : List T) (prices : List Nat),
        rows = pre ++ bad :: tail ∧ pre.length < slots ∧
        pre.map probe = prices.map Except.ok ∧ prices.sum ≤ remaining ∧ probe bad = .error e := by
  constructor
  · intro failed
    induction slots generalizing i remaining rows with
    | zero => simp [measured] at failed
    | succ n ih =>
      cases rows with
      | nil => simp [measured] at failed
      | cons x xs =>
        cases read : probe x with
        | error reason =>
          have same : reason = e := by simpa [measured, read] using failed
          exact ⟨[], x, xs, [], rfl, Nat.zero_lt_succ _, rfl, Nat.zero_le _, by rw [read, same]⟩
        | ok price =>
          cases paid : spend remaining price with
          | none => simp [measured, read, paid] at failed
          | some left =>
            have rest : measured probe limit n (i + 1) left xs = .error e := by
              simpa [measured, read, paid] using failed
            obtain ⟨pre, bad, tail, prices, eq, room, reads, fits, broken⟩ := ih _ _ _ rest
            have debit := spend_iff.mp paid
            refine ⟨x :: pre, bad, tail, price :: prices, ?_, Nat.succ_lt_succ room, ?_, ?_, broken⟩
            · rw [eq, List.cons_append]
            · rw [List.map_cons, List.map_cons, read, reads]
            · rw [List.sum_cons]; omega
  · rintro ⟨pre, bad, tail, prices, rfl, room, reads, fits, broken⟩
    induction pre generalizing slots i remaining prices with
    | nil =>
      cases slots with
      | zero => simp at room
      | succ n => simp [measured, broken]
    | cons x xs ih =>
      cases slots with
      | zero => simp at room
      | succ n =>
        cases prices with
        | nil => simp at reads
        | cons price rest =>
          simp only [List.map_cons, List.cons.injEq] at reads
          rw [List.sum_cons] at fits
          have paid : spend remaining price = some (remaining - price) := spend_iff.mpr (by omega)
          have next := ih n (i + 1) (remaining - price) rest
            (Nat.lt_of_succ_lt_succ room) reads.2 (by omega)
          simpa [measured, reads.1, paid] using next

/-- On total measurements the cursor charges exactly the maximal prefix
used by the minimum-request schedule. This includes zero-price rows
after an exact fit. -/
theorem measured_fill (cost : T → Nat) (limit slots i remaining : Nat)
    (rows : List T) (available : 0 < i + slots) (bound : remaining ≤ limit) :
    let page := fill cost slots remaining rows
    measured (fun x => (Except.ok (cost x) : Except ε Nat)) limit slots i remaining rows =
      .ok (if i + page.length = 0 ∧ 0 < rows.length then none
           else some (i + page.length, limit - remaining + (page.map cost).sum)) := by
  induction slots generalizing i remaining rows with
  | zero =>
    have started : i ≠ 0 := by omega
    simp [fill, measured, started]
  | succ n ih =>
    cases rows with
    | nil => simp [fill, measured]
    | cons x xs =>
      cases paid : spend remaining (cost x) with
      | none => simp [fill, measured, paid]
      | some left =>
        have debit := spend_iff.mp paid
        have balance : limit - left = limit - remaining + cost x := by omega
        have rest := ih (i + 1) left xs (by omega) (by omega)
        simpa [fill, measured, paid, balance, Nat.succ_add, Nat.add_assoc] using rest

/-- A legal schedule preserves order, charges every row exactly once and
never sends an empty page. The empty selection requires no requests. -/
def Schedule (cost : T → Nat) (slots limit requests : Nat) (rows : List T)
    (pages : List (List T)) : Prop :=
  pages.flatten = rows ∧ pages.length ≤ requests ∧
    ∀ page ∈ pages, page ≠ [] ∧ Fits cost slots limit page

def Feasible (cost : T → Nat) (slots limit requests : Nat) (rows : List T) : Prop :=
  ∃ pages, Schedule cost slots limit requests rows pages

theorem Fits.drop {cost : T → Nat} {slots limit : Nat} {page : List T}
    (legal : Fits cost slots limit page) (n : Nat) :
    Fits cost slots limit (page.drop n) := by
  have split := congrArg (fun xs => (xs.map cost).sum) (List.take_append_drop n page)
  simp only [List.map_append, List.sum_append_nat] at split
  unfold Fits at *
  rw [List.length_drop]
  omega

/-- Discarding any prefix of a legal schedule never increases its request
budget. The cut may fall inside a page. -/
theorem Feasible.drop {cost : T → Nat} {slots limit requests : Nat} {rows : List T}
    (ok : Feasible cost slots limit requests rows) (n : Nat) :
    Feasible cost slots limit requests (rows.drop n) := by
  obtain ⟨pages, rfl, count, legal⟩ := ok
  induction pages generalizing n with
  | nil => exact ⟨[], by simp [Schedule]⟩
  | cons p ps ih =>
    have rest := fun q h => legal q (List.mem_cons_of_mem p h)
    simp only [List.length_cons] at count
    rw [List.flatten_cons, List.drop_append]
    by_cases inside : n < p.length
    · have kept : p.drop n ≠ [] := by simp [List.drop_eq_nil_iff, Nat.not_le.mpr inside]
      refine ⟨p.drop n :: ps, ?_, count, ?_⟩
      · simp [Nat.sub_eq_zero_of_le (Nat.le_of_lt inside)]
      · intro q h
        rcases List.mem_cons.mp h with rfl | later
        · exact ⟨kept, (legal p (by simp)).2.drop n⟩
        · exact rest q later
    · rw [List.drop_eq_nil_of_le (by omega : p.length ≤ n), List.nil_append]
      exact ih (n - p.length) (by omega) rest

/-- Consume at most the given request budget. Failure means the budget
ran out or the leading row could not be sent even on an empty page. -/
def greedy (cost : T → Nat) (slots limit : Nat) : Nat → List T → Option (List (List T))
  | 0, [] => some []
  | 0, _ :: _ => none
  | _ + 1, [] => some []
  | n + 1, x :: xs =>
    let rows := x :: xs
    let first := fill cost slots limit rows
    if first.isEmpty then none else
    (greedy cost slots limit n (rows.drop first.length)).map (first :: ·)

theorem greedy_sound {cost : T → Nat} {slots limit requests : Nat} {rows : List T}
    {pages : List (List T)} (sent : greedy cost slots limit requests rows = some pages) :
    Schedule cost slots limit requests rows pages := by
  induction requests generalizing rows pages with
  | zero =>
    cases rows <;> simp [greedy] at sent
    subst pages
    simp [Schedule]
  | succ n ih =>
    cases rows with
    | nil =>
      simp [greedy] at sent
      subst pages
      simp [Schedule]
    | cons x xs =>
      let first := fill cost slots limit (x :: xs)
      have bound := fill_prefix cost slots limit (x :: xs)
      by_cases empty : first.isEmpty
      · simp [greedy, show (fill cost slots limit (x :: xs)).isEmpty = true from empty] at sent
      · have kept : first ≠ [] := List.isEmpty_eq_false_iff.mp (by simpa using empty)
        simp only [greedy, show (fill cost slots limit (x :: xs)).isEmpty = false from
          List.isEmpty_eq_false_iff.mpr kept, Bool.false_eq_true, ite_false] at sent
        obtain ⟨rest, step, rfl⟩ := Option.map_eq_some_iff.mp sent
        obtain ⟨covers, count, legal⟩ := ih step
        refine ⟨?_, Nat.succ_le_succ count, ?_⟩
        · rw [List.flatten_cons, covers]
          exact bound.2
        · intro q h
          rcases List.mem_cons.mp h with rfl | later
          · exact ⟨kept, bound.1⟩
          · exact legal q later

/-- After taking the maximal first page, a legal schedule for the rest
fits in the remaining requests. Dropping the extra prefix is the exchange
argument. It does not depend on the costs being positive or uniform. -/
theorem greedy_complete {cost : T → Nat} {slots limit requests : Nat} {rows : List T}
    (ok : Feasible cost slots limit requests rows) :
    ∃ pages, greedy cost slots limit requests rows = some pages := by
  induction requests generalizing rows with
  | zero =>
    obtain ⟨pages, rfl, count, _⟩ := ok
    have empty : pages = [] := by simpa using count
    exact ⟨[], by simp [empty, greedy]⟩
  | succ n ih =>
    cases rows with
    | nil => exact ⟨[], rfl⟩
    | cons x xs =>
      obtain ⟨pages, covers, count, legal⟩ := ok
      cases pages with
      | nil => simp at covers
      | cons p ps =>
        rw [List.flatten_cons] at covers
        have first := legal p (by simp)
        have max := fill_maximal cost slots limit p ps.flatten first.2
        rw [covers] at max
        let head := fill cost slots limit (x :: xs)
        have progress : head ≠ [] := by
          have pos := List.length_pos_iff.mpr first.1
          exact List.length_pos_iff.mp (Nat.lt_of_lt_of_le pos max)
        have tail : Feasible cost slots limit n ps.flatten :=
          ⟨ps, rfl, Nat.le_of_succ_le_succ count, fun q h => legal q (List.mem_cons_of_mem p h)⟩
        have rest : Feasible cost slots limit n ((x :: xs).drop head.length) := by
          have eq : (x :: xs).drop head.length = ps.flatten.drop (head.length - p.length) := by
            rw [← covers, List.drop_append, List.drop_eq_nil_of_le max, List.nil_append]
          rw [eq]
          exact tail.drop _
        obtain ⟨later, sent⟩ := ih rest
        refine ⟨head :: later, ?_⟩
        rw [greedy]
        change (if head.isEmpty then none else
          (greedy cost slots limit n ((x :: xs).drop head.length)).map (head :: ·)) = _
        rw [List.isEmpty_eq_false_iff.mpr progress, sent]
        rfl

theorem greedy_iff (cost : T → Nat) (slots limit requests : Nat) (rows : List T) :
    (∃ pages, greedy cost slots limit requests rows = some pages) ↔
      Feasible cost slots limit requests rows :=
  ⟨fun ⟨pages, ok⟩ => ⟨pages, greedy_sound ok⟩, greedy_complete⟩

/-- Aggregate bounds are necessary. They need not be sufficient for a
specific order, as shown by `order_matters`. -/
theorem Schedule.capacity {cost : T → Nat} {slots limit requests : Nat} {rows : List T}
    {pages : List (List T)} (ok : Schedule cost slots limit requests rows pages) :
    rows.length ≤ requests * slots ∧ (rows.map cost).sum ≤ requests * limit := by
  obtain ⟨rfl, count, legal⟩ := ok
  induction pages generalizing requests with
  | nil => simp
  | cons p ps ih =>
    cases requests with
    | zero => simp at count
    | succ n =>
      have ⟨size, bytes⟩ := (legal p (by simp)).2
      have ⟨items, total⟩ := ih (Nat.le_of_succ_le_succ count)
        (fun q h => legal q (List.mem_cons_of_mem p h))
      simp only [List.flatten_cons, List.length_append, List.map_append, List.sum_append_nat,
        Nat.succ_mul]
      exact ⟨by omega, by omega⟩

theorem greedy_mono {cost : T → Nat} {slots limit requests more : Nat} {rows : List T}
    {pages : List (List T)} (sent : greedy cost slots limit requests rows = some pages)
    (increase : requests ≤ more) : greedy cost slots limit more rows = some pages := by
  induction requests generalizing more rows pages with
  | zero =>
    cases rows with
    | nil => cases more <;> exact sent
    | cons => contradiction
  | succ n ih =>
    cases more with
    | zero => omega
    | succ m =>
      cases rows with
      | nil => exact sent
      | cons x xs =>
        simp only [greedy] at sent ⊢
        split at sent
        · contradiction
        · rename_i h
          simp only [h]
          obtain ⟨rest, step, rfl⟩ := Option.map_eq_some_iff.mp sent
          rw [ih step (Nat.le_of_succ_le_succ increase)]
          rfl

/-- A successful run uses the fewest requests among *all* legal ordered
partitions, even those planned with complete knowledge of future costs. -/
theorem greedy_minimum {cost : T → Nat} {slots limit requests : Nat} {rows : List T}
    {pages : List (List T)} (sent : greedy cost slots limit requests rows = some pages)
    (budget : Nat) :
    Feasible cost slots limit budget rows ↔ pages.length ≤ budget := by
  have ⟨covers, count, legal⟩ := greedy_sound sent
  refine ⟨fun ok => ?_, fun h => ⟨pages, covers, h, legal⟩⟩
  obtain ⟨other, plan⟩ := greedy_complete ok
  have eq : pages = other := Option.some.inj <|
    (greedy_mono sent (Nat.le_max_left requests budget)).symm.trans
      (greedy_mono plan (Nat.le_max_right requests budget))
  exact eq.symm ▸ (greedy_sound plan).2.1

/-- Fixed cardinality, total cost and multiset, but different legal budgets. -/
theorem order_matters :
    Feasible id 2 10 2 [6, 4, 6, 4] ∧ ¬ Feasible id 2 10 2 [6, 6, 4, 4] ∧
    Feasible id 2 10 3 [6, 6, 4, 4] := by
  rw [← greedy_iff, ← greedy_iff, ← greedy_iff]
  exact ⟨⟨[[6, 4], [6, 4]], rfl⟩, fun ⟨pages, h⟩ => by
    change none = some pages at h
    contradiction,
    ⟨[[6], [6, 4], [4]], rfl⟩⟩

end Cursor

end RTDB.Read.Contributors
