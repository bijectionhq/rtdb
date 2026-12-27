import Std
import RTDB.Writer.ClaimCut
import RTDB.Query.TypedRange
import RTDB.Writer.Window

namespace RTDB.Writer.SessionClaim

def resolution (digest single empty : Bool) : Prop :=
  digest = true ∧ single = true ∧ empty = true

def vacant (validation session missed : Bool) : Prop :=
  validation = true ∨ (session = true ∧ missed = true)

/-- Of the decisions for an ordinary write, only a session miss can leave its intent key unused. -/
theorem retry_iff_resolution_missed (digest single empty session missed : Bool)
    (shape : session = true ↔ resolution digest single empty) :
    vacant false session missed ↔
      digest = true ∧ single = true ∧ empty = true ∧ missed = true := by
  simp [vacant, shape, resolution, and_assoc]

theorem alternative_writes_consume_the_key (digest single session missed : Bool)
    (shape : session = true ↔ resolution digest single false) : ¬ vacant false session missed := by
  simp [vacant, shape, resolution]

def keyInRange (lower upper : Option Int) (key : Int) : Prop :=
  (lower.map (· ≤ key)).getD True ∧ (upper.map (key < ·)).getD True

def touchesRange (lower upper : Option Int) (historyKeys : List Int) : Prop :=
  ∃ key ∈ historyKeys, keyInRange lower upper key

def crosses (cut now boundary : Int) : Prop :=
  cut < boundary ∧ boundary ≤ now

def changed (cut now written validFrom validTo : Int) : Prop :=
  cut < written ∨ crosses cut now validFrom ∨ crosses cut now validTo

theorem a_former_range_member_still_counts (lower upper previous current : Int)
    (within : lower ≤ previous ∧ previous < upper) :
    touchesRange (some lower) (some upper) [current, previous] :=
  ⟨previous, by simp, within⟩

theorem a_key_at_the_upper_endpoint_does_not_match (lower upper : Int) :
    ¬ keyInRange (some lower) (some upper) upper := by
  simp [keyInRange]

theorem a_valid_time_expiry_at_the_decision_clock_changes_the_claim
    (cut now written validFrom : Int) (advanced : cut < now) :
    changed cut now written validFrom now :=
  Or.inr (Or.inr ⟨advanced, Int.le_refl _⟩)

/-!
Point, table and byte index validation in `transact::decide::claim_unchanged`.
Keys are order ranks in the finite set of observed byte keys and bounds.
An absent key represents a delete or an image lacking the indexed value.
Use the position whenever present, otherwise the event's system time, as in `claim_step::written_after`; the link area `claim_step` binds `crosses`, `boundary` and `later`.
-/
structure Version where
  key : Option Int
  stamp : Nat ⊕ Int
  validFrom : Int
  validTo : Int

def later (position : Nat) (cut : Int) (v : Version) : Prop :=
  match v.stamp with
  | .inl p => position < p
  | .inr t => cut < t

def numbered (transaction : Int) : Option Nat :=
  if 0 ≤ transaction then some transaction.toNat else none

inductive EraseSeen where
  | retired (through : Nat)
  | closing (version : Nat)
  | entry (reflected : Option Nat)
  | mask (version : Nat) (named : Bool)
  | record (written : Option Nat) (writtenAt : Int)

def takenSince (position : Nat) (cut : Int) : EraseSeen → Prop
  | .retired through => position < through
  | .closing closed => position < closed
  | .entry none => True
  | .entry (some localVersion) => position < localVersion
  | .mask version named => named = false ∧ position < version
  | .record (some version) _ => later position cut ⟨none, .inl version, 0, 0⟩
  | .record none writtenAt => later position cut ⟨none, .inr writtenAt, 0, 0⟩

theorem named_mask_needs_a_local_entry (position foreignVersion : Nat) (cut : Int)
    (reflected : Option Nat) :
    (¬ takenSince position cut (.mask foreignVersion true) ∧
      ¬ takenSince position cut (.entry reflected)) ↔
      ∃ localVersion, reflected = some localVersion ∧ localVersion ≤ position := by
  cases reflected <;> simp [takenSince]

theorem recorded_erase_uses_the_position (position : Nat) (cut transaction writtenAt : Int) :
    takenSince position cut (.record (numbered transaction) writtenAt) ↔
      (if transaction < 0 then cut < writtenAt else position < transaction.toNat) := by
  by_cases neg : transaction < 0
  · simp [takenSince, later, numbered, neg, Int.not_le.mpr neg]
  · simp [takenSince, later, numbered, neg, Int.not_lt.mp neg]

def boundary (start stop : Int) (v : Version) : Prop :=
  crosses start stop v.validFrom ∨ crosses start stop v.validTo

def touches (lo hi : Option Int) (history : List Version) : Prop :=
  touchesRange lo hi (history.filterMap Version.key)

def validHistory (position : Nat) (cut now : Int) (history : List Version) : Prop :=
  ∀ v ∈ history, ¬ later position cut v ∧ ¬ boundary cut now v

def validRange (lo hi : Option Int) (position : Nat) (cut now : Int)
    (histories : List (List Version)) : Prop :=
  ∀ h ∈ histories, touches lo hi h → validHistory position cut now h

/-- Each pair holds the newest first additions and the retained suffix for one entity.
An insertion has empty suffix, and an untouched entity has empty additions.
Erasure and redeclaration are checked separately before this scan. -/
def disjoint (lo hi : Option Int) (start stop : Int)
    (edits : List (List Version × List Version)) : Prop :=
  ∀ e ∈ edits, ¬ touches lo hi e.1 ∧
    (touches lo hi e.2 → e.1 = [] ∧ ∀ v ∈ e.2, ¬ boundary start stop v)

private theorem touches_append (lo hi : Option Int) (a b : List Version) :
    touches lo hi (a ++ b) ↔ touches lo hi a ∨ touches lo hi b := by
  simp only [touches, touchesRange, List.filterMap_append, List.mem_append]
  constructor
  · rintro ⟨k, ha | hb, hk⟩
    · exact .inl ⟨k, ha, hk⟩
    · exact .inr ⟨k, hb, hk⟩
  · rintro (⟨k, ha, hk⟩ | ⟨k, hb, hk⟩)
    · exact ⟨k, .inl ha, hk⟩
    · exact ⟨k, .inr hb, hk⟩

private theorem boundary_split {cut start stop : Int} (a : cut ≤ start) (b : start ≤ stop)
    (v : Version) : boundary cut stop v ↔ boundary cut start v ∨ boundary start stop v := by
  unfold boundary crosses
  omega

/-- In one table, the planner selects an IID or the entire table.
The retained history contains just the selected versions, possibly none.
The intervening writes include other IIDs as well. -/
def selected (iid : Option Nat) (writes : List (Nat × Version)) : List Version :=
  (writes.filter fun w => iid.isNone || iid == some w.1).map Prod.snd

/-- For a previously validated point this is the conflict window followed by
the clock test in `RebindableAppend::rebind_order`.
A whole table uses the fresh scan, including when its old answer was empty. -/
theorem revalidation_iff {position : Nat} {cut start stop : Int}
    (iid : Option Nat) {history : List Version} {writes : List (Nat × Version)}
    (a : cut ≤ start) (b : start ≤ stop)
    (fresh : ∀ w ∈ writes, later position cut w.2)
    (pending : validHistory position cut start history) :
    validHistory position cut stop (selected iid writes ++ history) ↔
      (∀ w ∈ writes, iid ≠ none ∧ iid ≠ some w.1) ∧
      ∀ v ∈ history, ¬ boundary start stop v := by
  constructor
  · intro valid
    constructor
    · intro w hw
      have miss : ¬ (iid.isNone || iid == some w.1) = true := by
        intro hit
        have mem : w.2 ∈ selected iid writes := by
          unfold selected
          exact List.mem_map.mpr ⟨w, List.mem_filter.mpr ⟨hw, hit⟩, rfl⟩
        exact (valid w.2 (List.mem_append.mpr (.inl mem))).1 (fresh w hw)
      exact ⟨fun eq => miss (by simp [eq]), fun eq => miss (by simp [eq])⟩
    · intro v hv crossed
      exact (valid v (List.mem_append.mpr (.inr hv))).2
        ((boundary_split a b v).mpr (.inr crossed))
  · rintro ⟨apart, quiet⟩ v hv
    rcases List.mem_append.mp hv with added | retained
    · unfold selected at added
      obtain ⟨w, mem, _⟩ := List.mem_map.mp added
      obtain ⟨hw, hit⟩ := List.mem_filter.mp mem
      obtain ⟨point, other⟩ := apart w hw
      cases iid with
      | none => exact False.elim (point rfl)
      | some n =>
        have same : some n = some w.1 := by simpa using hit
        exact False.elim (other same)
    · have before := pending v retained
      exact ⟨before.1, fun cross =>
        ((boundary_split a b v).mp cross).elim before.2 (quiet v retained)⟩

/-- Exact support of the range scan over an arbitrary concurrent suffix.
A new key can enter an empty answer, and even a keyless delete can change a former member. -/
theorem disjoint_extension_iff {lo hi : Option Int} {position : Nat} {cut start stop : Int}
    {edits : List (List Version × List Version)}
    (a : cut ≤ start) (b : start ≤ stop)
    (fresh : ∀ e ∈ edits, ∀ v ∈ e.1, later position cut v)
    (pending : validRange lo hi position cut start (edits.map Prod.snd)) :
    validRange lo hi position cut stop (edits.map fun e => e.1 ++ e.2) ↔
      disjoint lo hi start stop edits := by
  constructor
  · intro valid e he
    have scan := valid (e.1 ++ e.2) (List.mem_map.mpr ⟨e, he, rfl⟩)
    have empty : touches lo hi (e.1 ++ e.2) → e.1 = [] := by
      intro hit
      cases eq : e.1 with
      | nil => rfl
      | cons v vs =>
        have hv : v ∈ e.1 := by rw [eq]; simp
        exact False.elim ((scan hit v (List.mem_append.mpr (.inl hv))).1 (fresh e he v hv))
    constructor
    · intro hit
      rw [empty ((touches_append ..).mpr (.inl hit))] at hit
      simp [touches, touchesRange] at hit
    · intro hit
      have both := (touches_append lo hi e.1 e.2).mpr (.inr hit)
      refine ⟨empty both, ?_⟩
      intro v hv crossed
      exact (scan both v (List.mem_append.mpr (.inr hv))).2
        ((boundary_split a b v).mpr (.inr crossed))
  · intro apart h hh
    obtain ⟨e, he, rfl⟩ := List.mem_map.mp hh
    intro hit
    have old := ((touches_append ..).mp hit).resolve_left (apart e he).1
    obtain ⟨empty, quiet⟩ := (apart e he).2 old
    rw [empty, List.nil_append]
    intro v hv
    have before := pending e.2 (List.mem_map.mpr ⟨e, he, rfl⟩) old v hv
    exact ⟨before.1, fun cross => ((boundary_split a b v).mp cross).elim before.2 (quiet v hv)⟩

open RTDB.Multi.ClaimCut in
/-- Resolve the claim's cut from its recorded batch time before applying the range scan.
Unknown and undone cuts cannot satisfy this judgment. -/
theorem placed_validation_iff {head : Head} {pos : Nat} {undone : Nat → Bool}
    (batchTime : Nat → Option Int) (kept : undone pos = false) (valid : head.position ≤ head.applied)
    (older : pos < head.position) {cut start stop : Int} (found : batchTime pos = some cut)
    {lo hi : Option Int} {edits : List (List Version × List Version)}
    (a : cut ≤ start) (b : start ≤ stop)
    (fresh : ∀ e ∈ edits, ∀ v ∈ e.1, later pos cut v)
    (pending : validRange lo hi pos cut start (edits.map Prod.snd)) :
    (∃ t, claimCut undone head head.db pos batchTime = .cut t ∧
      validRange lo hi pos t stop (edits.map fun e => e.1 ++ e.2)) ↔
      disjoint lo hi start stop edits := by
  rw [an_older_basis_takes_its_recorded_time (head := head) batchTime kept valid older found]
  constructor
  · rintro ⟨t, eq, valid⟩
    cases eq
    exact (disjoint_extension_iff a b fresh pending).mp valid
  · exact fun apart => ⟨cut, rfl, (disjoint_extension_iff a b fresh pending).mpr apart⟩

section
open RTDB.Writer.Window
variable {K B : Type} [DecidableEq K] [DecidableEq B]

private theorem other_keys_preserve_slot (s : State K B) (k : K)
    (group : List (Request K B × Witness)) (other : ∀ i ∈ group, i.1.key ≠ k) :
    (stepAll s group).2.staged k = s.staged k ∧
    (stepAll s group).2.durable k = s.durable k := by
  induction group generalizing s with
  | nil => exact ⟨rfl, rfl⟩
  | cons i rest ih =>
    have diff : k ≠ i.1.key := Ne.symm (other i (by simp))
    have tail := ih (step s i.1 i.2).2 (fun j hj => other j (by simp [hj]))
    simp only [stepAll, tail.1, tail.2]
    unfold step
    cases decideRequest s i.1 i.2 <;> simp [stageDecided, update, diff]

/-- The writer window projects retry and timing only.
Keep the guard judgment separate, using the same group's physical writes and the new grant.
No assertion here that passing these checks applies an effect or delivers a reply. -/
theorem group_revalidation (s : State K B) (r : Request K B) (w : Witness)
    (group : List (Request K B × Witness)) (other : ∀ i ∈ group, i.1.key ≠ r.key)
    (idle : s.staged r.key = none) (absent : s.durable r.key = none)
    (eligible : pendingWindow r.window w.lo = none)
    {position : Nat} {cut start : Int} (iid : Option Nat)
    {history : List Version} (atPosition : Nat → List (Nat × Version))
    (stamped : ∀ p, ∀ x ∈ atPosition p, x.2.stamp = .inl p)
    (basis : position ≤ s.position)
    (a : cut ≤ start) (funded : start ≤ w.hi)
    (pending : validHistory position cut start history) :
    let next := (stepAll s group).2
    let grant := decidedReceipt next r w
    let writes := (List.range (next.position - s.position)).flatMap fun i => atPosition (s.position + i + 1)
    decideRequest next r w = .decided grant ∧
      (validHistory position cut grant.time (selected iid writes ++ history) ↔
        (∀ x ∈ writes, iid ≠ none ∧ iid ≠ some x.1) ∧
        ∀ v ∈ history, ¬ boundary start grant.time v) := by
  obtain ⟨staged, durable⟩ := other_keys_preserve_slot s r.key group other
  constructor
  · simp only [decideRequest, staged, idle, durable, absent, eligible]
  · have advanced := Int.le_trans funded (assign_ge_hi (stepAll s group).2.predecessor w.hi)
    refine revalidation_iff iid a advanced ?_ pending
    intro x hx
    obtain ⟨i, _, atSlot⟩ := List.mem_flatMap.mp hx
    unfold later
    rw [stamped (s.position + i + 1) x atSlot]
    change position < s.position + i + 1
    omega

end

theorem one_insert_distinguishes_empty_ranges :
    validRange (some 10) none 1 5 5 [] ∧ validRange (some 11) none 1 5 5 [] ∧
    ¬ validRange (some 10) none 1 5 5 [[⟨some 10, .inl 2, 0, 20⟩]] ∧
    validRange (some 11) none 1 5 5 [[⟨some 10, .inl 2, 0, 20⟩]] := by
  simp [validRange, validHistory, touches, touchesRange, keyInRange, later, boundary, crosses]

theorem one_delete_invalidates_a_former_member :
    ¬ validRange (some 10) none 1 5 5 [[⟨none, .inl 2, 0, 20⟩, ⟨some 10, .inl 1, 0, 20⟩]] := by
  simp [validRange, validHistory, touches, touchesRange, keyInRange, later, boundary, crosses]

theorem without_a_write_the_next_tick_can_invalidate :
    validRange (some 10) none 1 5 5 [[⟨some 10, .inl 1, 0, 6⟩]] ∧
    ¬ validRange (some 10) none 1 5 6 [[⟨some 10, .inl 1, 0, 6⟩]] := by
  simp [validRange, validHistory, touches, touchesRange, keyInRange, later, boundary, crosses]

theorem a_future_row_enters_an_empty_table_answer_at_the_grant :
    validHistory 1 5 5 [⟨some 10, .inl 1, 6, 9⟩] ∧
    ¬ validHistory 1 5 6 [⟨some 10, .inl 1, 6, 9⟩] := by
  simp [validHistory, later, boundary, crosses]

open RTDB.Writer.Window in
theorem a_distinct_retry_key_can_force_the_next_grant_over_a_boundary :
    let s : State Nat Nat := ⟨fun _ => none, fun _ => none, 1, some 4⟩
    let w : Witness := ⟨5, 5⟩
    let a : Request Nat Nat := ⟨1, 0, ⟨none, none⟩⟩
    let b : Request Nat Nat := ⟨2, 0, ⟨none, none⟩⟩
    let next := (stepAll s [(b, w)]).2
    let history : List Version := [⟨some 10, .inl 1, 6, 9⟩]
    next.staged a.key = none ∧ next.position = 2 ∧
      validHistory 1 4 (decidedReceipt s a w).time history ∧
      ¬ validHistory 1 4 (decidedReceipt next a w).time history := by
  change (none : Option (Receipt Nat)) = none ∧ (2 : Nat) = 2 ∧
    validHistory 1 4 5 [⟨some 10, .inl 1, 6, 9⟩] ∧
    ¬ validHistory 1 4 6 [⟨some 10, .inl 1, 6, 9⟩]
  simp [validHistory, later, boundary, crosses]

/-! ## A tracked read judges its two time rules at two instants

A query outside a transaction shows a row if the row is valid at the clock of its node (`ReadSettings::at`) and had not expired
at the cut of the read (`rtdb_query_scan::expiry_instant`). `ClaimEvidence` carries both as `valid_at` and `live_at`, and
`claim_unchanged` compares each with the commit time `now`. The versions themselves are the subject of `validRange`. -/

namespace TimedRead

/-- The times of one stored version. -/
structure Row where
  validFrom : Int
  validTo : Int
  expires : Option Int

/-- `expiry_live_at`. -/
def alive (time : Int) (r : Row) : Bool :=
  match r.expires with
  | none => true
  | some expires => decide (time < expires)

/-- The read shows the row. The decision itself reads both rules at the commit time. -/
def shown (validAt liveAt : Int) (r : Row) : Bool :=
  decide (r.validFrom ≤ validAt) && decide (validAt < r.validTo) && alive liveAt r

/-- `claim_step::crosses_boundary` between the two instants, whichever is later. -/
def crossed (validAt now edge : Int) : Bool :=
  decide (min validAt now < edge ∧ edge ≤ max validAt now)

/-- The part of `claim_unchanged` that judges time. -/
def holds (validAt liveAt now : Int) (r : Row) : Bool :=
  !crossed validAt now r.validFrom && !crossed validAt now r.validTo && (alive liveAt r == alive now r)

/-- A claim that holds misses no boundary: the commit sees exactly the rows that the read showed. -/
theorem a_claim_that_holds_reads_the_same_rows {validAt liveAt now : Int} {r : Row}
    (held : holds validAt liveAt now r = true) : shown validAt liveAt r = shown now now r := by
  simp only [holds, crossed, Bool.and_eq_true, Bool.not_eq_true', decide_eq_false_iff_not, beq_iff_eq] at held
  obtain ⟨⟨lower, upper⟩, life⟩ := held
  have starts : decide (r.validFrom ≤ validAt) = decide (r.validFrom ≤ now) := decide_eq_decide.mpr (by omega)
  have ends : decide (validAt < r.validTo) = decide (now < r.validTo) := decide_eq_decide.mpr (by omega)
  unfold shown
  rw [starts, ends, life]

/-- Without a boundary after the instant that a rule was read at, time alone fails no claim, however old the cut is. -/
theorem a_quiet_read_holds {validAt liveAt now : Int} {r : Row}
    (starts : ¬ (min validAt now < r.validFrom ∧ r.validFrom ≤ max validAt now))
    (ends : ¬ (min validAt now < r.validTo ∧ r.validTo ≤ max validAt now))
    (life : alive liveAt r = alive now r) : holds validAt liveAt now r = true := by
  simp only [holds, crossed, Bool.and_eq_true, Bool.not_eq_true', decide_eq_false_iff_not, beq_iff_eq]
  exact ⟨⟨starts, ends⟩, life⟩

/-- **Control.** The cut is at 10. One instant for both rules is wrong whichever it is.

- The clock, 12: the row expired at 11, the read still showed it, and the claim passes at 13.
- The cut, with the clock of the node ahead of the commit: the read at 12 showed a row that starts at 12, and the claim
  passes at 11.
- The cut, with a row that started at 11: the read at 12 showed it, nothing changed, and the claim fails at 13. -/
theorem one_instant_for_both_rules_is_wrong :
    let expiring : Row := ⟨0, 100, some 11⟩
    let early : Row := ⟨12, 100, none⟩
    let started : Row := ⟨11, 100, none⟩
    (shown 12 10 expiring = true ∧ shown 13 13 expiring = false ∧
        holds 12 12 13 expiring = true ∧ holds 12 10 13 expiring = false) ∧
      (shown 12 10 early = true ∧ shown 11 11 early = false ∧
        holds 10 10 11 early = true ∧ holds 12 10 11 early = false) ∧
      (shown 12 10 started = shown 13 13 started ∧
        holds 10 10 13 started = false ∧ holds 12 10 13 started = true) := by
  decide

end TimedRead

end RTDB.Writer.SessionClaim

namespace RTDB.Query.TypedRange

open RTDB.Recovery.OrderedIndex (Hit)
open RTDB.Writer.SessionClaim (Version validRange later boundary disjoint_extension_iff)

/-- Compare supports on the same ordered key domain. The conservative
history validator also watches keys beyond the typed page frontier.
A retained captured key rules out *any* new version of that IID,
including a keyless delete, and any newly crossed valid boundary. -/
theorem valid_extension_protects_capture (q : OrderedGuard) (old : GuardCut)
    {position : Nat} {cut start stop : Int} {edits : List (List Version × List Version)}
    (prior : cut ≤ start) (advance : start ≤ stop)
    (fresh : ∀ e ∈ edits, ∀ v ∈ e.1, later position cut v)
    (pending : validRange (some q.lower) (some q.upper) position cut start (edits.map Prod.snd))
    (valid : validRange (some q.lower) (some q.upper) position cut stop
      (edits.map fun e => e.1 ++ e.2))
    (h : Hit) (held : captured q (route q old)[q.limit]? h = true)
    (added retained : List Version) (member : (added, retained) ∈ edits) :
    h.1 ∉ added.filterMap Version.key ∧
      (h.1 ∈ retained.filterMap Version.key →
        added = [] ∧ ∀ v ∈ retained, ¬ boundary start stop v) := by
  simp only [captured, insideRun, Bool.and_eq_true, decide_eq_true_eq] at held
  have inside := held.1.1
  have apart := (disjoint_extension_iff prior advance fresh pending).mp valid
  obtain ⟨absent, stable⟩ := apart (added, retained) member
  exact ⟨fun hit => absent ⟨h.1, hit, inside⟩, fun hit => stable ⟨h.1, hit, inside⟩⟩

#print axioms valid_extension_protects_capture

end RTDB.Query.TypedRange
