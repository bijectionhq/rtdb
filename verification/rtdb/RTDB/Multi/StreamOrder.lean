import Std
import RTDB.Multi.ShardFence

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 V1 at home's append (stage 1; V3, V9, §0, §3 "Aborts: never", §11 F2): arrival order across streams, version
order along each.

(a) Home admits a frame iff its epochs are current (V9, `RTDB.Multi.ShardFence`) and its version lies above the last
one appended for its own stream; another stream's versions never refuse it, so a single-shard transaction never aborts
for another shard's progress.
(b) Every stream's versions strictly increase through the log: a group's frames each lie above their stream's last and
the group lands in version order. Home's own writer batch above a begun, unappended global record outside the group is
deferred, so home's stream does not regress when that record lands.
(c) Within one group the frames land in version order, so a fencing `Place` lands after every frame of a lower version
the group holds; a frame of the fenced epoch queued after it is refused (`the_fence_s_place_fences_the_rest_of_its_group`
in `RTDB.Multi.ShardFence`).
(d) The header's offset is `version − lsn`, signed: zero is elided, a nonnegative offset carries no sign flag (N = 1
bytes unchanged), a negative one sets the sign flag over its nonzero magnitude, a sign with no offset is refused, and every
offset in the `i64` range has exactly one encoding.
(e) A `StreamIndex` refuses a frame not above its stream's last in both coordinates, so its frames increase in both and
each coordinate finds the other.
(f) At N = 1 `require_aligned` refuses a negative offset, another stream or a nonzero ordinal.

Production correspondence (`shells/stream-order.json`):
- `rust/crates/shard/src/multi/home.rs`: `Home::admit_batch` (`framesFit`), `Home::append_group` (the deferral,
  `frames.sort_by_key`), `HomeState::streams`.
- `rust/crates/log/src/frame_header.rs`: `FrameHeader::{encode, decode}` (`encodeOffset`, `decodeOffset`), `signed`,
  `nonzero`, `FrameCoordinates::require_aligned`.
- `rust/crates/tx/src/replay.rs`: `StreamIndex::push` (`push`), `StreamIndex::{lsn, version}`.

A log is a list of `(stream, version)` frames in log order. Offsets are `Int`s; the `u64` magnitude is nonnegative.
-/

namespace RTDB.Multi.StreamOrder

open RTDB.Multi.ShardFence (Batch Placement admits current framesFit)

/-! ## (a) Only the stream's own last version bounds a frame -/

/-- `streams` with `shard`'s last version moved to `v`. -/
def bump (streams : Nat → Option Nat) (shard v : Nat) : Nat → Option Nat :=
  fun s => if s = shard then some v else streams s

theorem another_stream_s_progress_never_refuses_a_frame (writer : Nat) (p : Placement) (streams : Nat → Option Nat)
    (outstanding : Nat → List Nat) (b : Batch) {other v : Nat} (elsewhere : other ≠ b.shard) :
    admits writer p (bump streams other v) outstanding b = admits writer p streams outstanding b := by
  unfold admits
  have same : bump streams other v b.shard = streams b.shard := by
    unfold bump
    rw [ite_eq_right (fun h => elsewhere h.symm)]
  rw [same]

theorem a_frame_at_or_below_its_stream_s_last_is_refused (outstanding : List Nat) {last v : Nat} (rest : List Nat)
    (behind : v ≤ last) : framesFit outstanding (some last) (v :: rest) = false := by
  have n : decide (last < v) = false := decide_eq_false (by omega)
  show ((decide (last < v)) && decide (v ∈ outstanding) && framesFit outstanding (some v) rest) = false
  rw [n]
  all_goals rfl

/-- Every version `framesFit` accepts lies above the stream's last. -/
theorem fitted_frames_lie_above_the_last (outstanding : List Nat) :
    ∀ (rest : List Nat) (last : Nat), framesFit outstanding (some last) rest = true → ∀ v ∈ rest, last < v := by
  intro rest
  induction rest with
  | nil =>
    intro last _ v hv
    cases hv
  | cons x tail ih =>
    intro last fits v hv
    have unfolded : ((decide (last < x)) && decide (x ∈ outstanding) && framesFit outstanding (some x) tail) = true := fits
    simp only [Bool.and_eq_true, decide_eq_true_eq] at unfolded
    rcases List.mem_cons.mp hv with hx | ht
    · rw [hx]
      exact unfolded.1.1
    · exact Nat.lt_trans unfolded.1.1 (ih x unfolded.2 v ht)

/-! ## (b), (c) Each stream increases through the log -/

/-- A stream's versions in log order. -/
def streamOf (s : Nat) (log : List (Nat × Nat)) : List Nat := (log.filter (fun f => decide (f.1 = s))).map (·.2)

theorem pairwise_filter {α : Type} {R : α → α → Prop} (q : α → Bool) :
    ∀ (l : List α), l.Pairwise R → (l.filter q).Pairwise R := by
  intro l
  induction l with
  | nil =>
    intro _
    exact List.Pairwise.nil
  | cons a rest ih =>
    intro h
    cases h with
    | cons head tail =>
      by_cases hq : q a = true
      · have e : (a :: rest).filter q = a :: rest.filter q := List.filter_cons_of_pos hq
        rw [e]
        exact List.Pairwise.cons (fun b hb => head b ((List.mem_filter.mp hb).1)) (ih tail)
      · have e : (a :: rest).filter q = rest.filter q := List.filter_cons_of_neg hq
        rw [e]
        exact ih tail

theorem pairwise_map_of {α β : Type} {R : β → β → Prop} (f : α → β) :
    ∀ (l : List α), l.Pairwise (fun a b => R (f a) (f b)) → (l.map f).Pairwise R := by
  intro l
  induction l with
  | nil =>
    intro _
    exact List.Pairwise.nil
  | cons a rest ih =>
    intro h
    cases h with
    | cons head tail =>
      exact List.Pairwise.cons (fun b hb => by
        obtain ⟨c, hc, rfl⟩ := List.mem_map.mp hb
        exact head c hc) (ih tail)

theorem mem_streamOf {s v : Nat} {log : List (Nat × Nat)} (h : v ∈ streamOf s log) : (s, v) ∈ log := by
  unfold streamOf at h
  obtain ⟨f, hf, rfl⟩ := List.mem_map.mp h
  rw [List.mem_filter] at hf
  have same : f.1 = s := of_decide_eq_true hf.2
  have e : f = (s, f.2) := by
    cases f
    simp only at same
    rw [same]
  rw [← e]
  exact hf.1

theorem streamOf_append (s : Nat) (log group : List (Nat × Nat)) :
    streamOf s (log ++ group) = streamOf s log ++ streamOf s group := by
  unfold streamOf
  rw [List.filter_append, List.map_append]

/-- A group that lands in version order, each frame above its stream's last version in the log, keeps every stream
strictly increasing through the log. -/
theorem every_stream_increases_through_the_log (s : Nat) (log group : List (Nat × Nat))
    (before : (streamOf s log).Pairwise (· < ·)) (sorted : group.Pairwise (fun a b => a.2 < b.2))
    (above : ∀ v, (s, v) ∈ group → ∀ w ∈ streamOf s log, w < v) :
    (streamOf s (log ++ group)).Pairwise (· < ·) := by
  rw [streamOf_append, List.pairwise_append]
  refine ⟨before, ?_, ?_⟩
  · unfold streamOf
    exact pairwise_map_of (R := (· < ·)) (·.2) _ (pairwise_filter _ group sorted)
  · intro w hw v hv
    exact above v (mem_streamOf hv) w hw

/-- In a version-ordered group, a frame that lands after another holds a higher version: a fencing `Place` lands after
every frame of a lower version the group holds, which covers every frame of the epoch it fences (all granted below it). -/
theorem a_later_frame_of_the_group_holds_a_higher_version (pre mid post : List (Nat × Nat)) (x y : Nat × Nat)
    (sorted : (pre ++ x :: (mid ++ y :: post)).Pairwise (fun a b => a.2 < b.2)) : x.2 < y.2 := by
  have rest := (List.pairwise_append.mp sorted).2.1
  cases rest with
  | cons head _ => exact head y (List.mem_append.mpr (Or.inr (List.mem_cons.mpr (Or.inl rfl))))

/-- `append_group`'s deferral of home's own batch: deferred while a begun record below its first frame lies outside
the group. -/
def defers (begun inGroup : List Nat) (first : Nat) : Bool := begun.any (fun g => decide (g < first) && decide (g ∉ inGroup))

theorem an_undeferred_home_batch_lands_with_every_begun_record_below_it {begun inGroup : List Nat} {first : Nat}
    (goes : defers begun inGroup first = false) : ∀ g ∈ begun, g < first → g ∈ inGroup := by
  intro g hg below
  apply Classical.byContradiction
  intro outside
  have hit : defers begun inGroup first = true := by
    unfold defers
    rw [List.any_eq_true]
    exact ⟨g, hg, by simp [below, outside]⟩
  rw [goes] at hit
  cases hit

/-! ## (d) The header's signed offset -/

/-- The header's offset fields: the `OFFSET` flag, the `NEGATIVE` flag, the `u64` magnitude. -/
structure Encoded where
  flag : Bool
  negative : Bool
  magnitude : Int
  deriving DecidableEq, Repr

/-- `FrameHeader::encode`: zero elided; otherwise `OFFSET`, `NEGATIVE` when below zero, and `unsigned_abs`. -/
def encodeOffset (o : Int) : Encoded :=
  if o = 0 then ⟨false, false, 0⟩ else if o < 0 then ⟨true, true, -o⟩ else ⟨true, false, o⟩

/-- `signed`: a magnitude no `i64` of its sign holds is refused. -/
def signed (m : Int) (negative : Bool) : Option Int :=
  if negative then (if m ≤ 9223372036854775808 then some (-m) else none)
  else (if m ≤ 9223372036854775807 then some m else none)

/-- `FrameHeader::decode`'s offset: no flags is zero, a sign with no offset is refused, a zero magnitude is refused
(`nonzero`). -/
def decodeOffset (e : Encoded) : Option Int :=
  match e.flag, e.negative with
  | false, false => some 0
  | false, true => none
  | true, negative => if e.magnitude = 0 then none else signed e.magnitude negative

theorem a_nonnegative_offset_carries_no_sign (o : Int) (nonneg : 0 ≤ o) : (encodeOffset o).negative = false := by
  unfold encodeOffset
  by_cases z : o = 0
  · rw [ite_eq_left z]
  · have n : ¬ (o < 0) := by omega
    rw [ite_eq_right z, ite_eq_right n]

theorem a_sign_without_an_offset_is_refused (m : Int) : decodeOffset ⟨false, true, m⟩ = none := rfl

theorem an_offset_decodes_to_itself (o : Int) (lo : -9223372036854775808 ≤ o) (hi : o ≤ 9223372036854775807) :
    decodeOffset (encodeOffset o) = some o := by
  unfold encodeOffset
  by_cases z : o = 0
  · rw [ite_eq_left z, z]
    rfl
  · rw [ite_eq_right z]
    by_cases n : o < 0
    · rw [ite_eq_left n]
      show (if -o = 0 then none else signed (-o) true) = some o
      have nz : ¬ (-o = 0) := by omega
      have fits : -o ≤ 9223372036854775808 := by omega
      rw [ite_eq_right nz]
      unfold signed
      rw [ite_eq_left rfl, ite_eq_left fits, Int.neg_neg]
    · rw [ite_eq_right n]
      show (if o = 0 then none else signed o false) = some o
      unfold signed
      rw [ite_eq_right z]
      show (if o ≤ 9223372036854775807 then some o else none) = some o
      rw [ite_eq_left hi]

/-- Every decoded offset has exactly the encoding it was read from: a header has one encoding. -/
theorem a_header_offset_has_one_encoding {e : Encoded} {o : Int} (nonneg : 0 ≤ e.magnitude)
    (decoded : decodeOffset e = some o) : encodeOffset o = ⟨e.flag, e.negative, if e.flag then e.magnitude else 0⟩ := by
  obtain ⟨f, n, m⟩ := e
  simp only at nonneg ⊢
  have nf : ¬ (false = true) := by decide
  cases f <;> cases n
  · have d : (some 0 : Option Int) = some o := decoded
    have zero : o = 0 := (Option.some.inj d).symm
    rw [zero]
    all_goals rfl
  · have d : (none : Option Int) = some o := decoded
    cases d
  · have unfolded : (if m = 0 then none else signed m false) = some o := decoded
    by_cases z : m = 0
    · rw [ite_eq_left z] at unfolded
      cases unfolded
    · rw [ite_eq_right z] at unfolded
      unfold signed at unfolded
      rw [ite_eq_right nf] at unfolded
      by_cases b : m ≤ 9223372036854775807
      · rw [ite_eq_left b] at unfolded
        have same : o = m := (Option.some.inj unfolded).symm
        have hn : ¬ (m < 0) := by omega
        rw [same]
        unfold encodeOffset
        rw [ite_eq_right z, ite_eq_right hn, ite_eq_left (rfl : true = true)]
      · rw [ite_eq_right b] at unfolded
        cases unfolded
  · have unfolded : (if m = 0 then none else signed m true) = some o := decoded
    by_cases z : m = 0
    · rw [ite_eq_left z] at unfolded
      cases unfolded
    · rw [ite_eq_right z] at unfolded
      unfold signed at unfolded
      rw [ite_eq_left (rfl : true = true)] at unfolded
      by_cases b : m ≤ 9223372036854775808
      · rw [ite_eq_left b] at unfolded
        have same : o = -m := (Option.some.inj unfolded).symm
        have h1 : ¬ (-m = 0) := by omega
        have h2 : -m < 0 := by omega
        rw [same]
        unfold encodeOffset
        rw [ite_eq_right h1, ite_eq_left h2, Int.neg_neg, ite_eq_left (rfl : true = true)]
      · rw [ite_eq_right b] at unfolded
        cases unfolded

/-! ## (e) A stream's index -/

/-- `StreamIndex`: its frames as `(lsn, version)` in log order, and its last frame (`StreamIndex::last`). -/
structure Index where
  frames : List (Nat × Nat)
  last : Option (Nat × Nat)
  deriving DecidableEq, Repr

/-- Both coordinates increase along the index. -/
def Increasing (frames : List (Nat × Nat)) : Prop := frames.Pairwise (fun a b => a.1 < b.1 ∧ a.2 < b.2)

/-- The last frame bounds every frame in both coordinates; with no last frame there is none. -/
def Bounded (idx : Index) : Prop :=
  (idx.last = none → idx.frames = []) ∧ ∀ f ∈ idx.frames, ∀ l, idx.last = some l → f.1 ≤ l.1 ∧ f.2 ≤ l.2

/-- `StreamIndex::push`: a frame above the last in both its log position and its version, else `rtdb/stream-regressed`
(`none`). -/
def push (idx : Index) (lsn version : Nat) : Option Index :=
  match idx.last with
  | some l => if lsn ≤ l.1 ∨ version ≤ l.2 then none else some ⟨idx.frames ++ [(lsn, version)], some (lsn, version)⟩
  | none => some ⟨idx.frames ++ [(lsn, version)], some (lsn, version)⟩

theorem a_push_keeps_both_coordinates_increasing {idx next : Index} {lsn version : Nat}
    (inc : Increasing idx.frames) (bounded : Bounded idx) (pushed : push idx lsn version = some next) :
    Increasing next.frames ∧ Bounded next := by
  obtain ⟨frames, last⟩ := idx
  cases last with
  | none =>
    have p : some (⟨frames ++ [(lsn, version)], some (lsn, version)⟩ : Index) = some next := pushed
    cases p
    unfold Bounded at bounded ⊢
    have empty : frames = [] := bounded.1 rfl
    rw [empty]
    refine ⟨List.Pairwise.cons (fun _ h => by cases h) List.Pairwise.nil, fun h => (by cases h), ?_⟩
    intro f hf l hl
    have e : l = (lsn, version) := (Option.some.inj hl).symm
    have hf' : f = (lsn, version) := List.mem_singleton.mp hf
    rw [hf', e]
    exact ⟨Nat.le_refl _, Nat.le_refl _⟩
  | some l =>
    have p : (if lsn ≤ l.1 ∨ version ≤ l.2 then none
        else some (⟨frames ++ [(lsn, version)], some (lsn, version)⟩ : Index)) = some next := pushed
    by_cases behind : lsn ≤ l.1 ∨ version ≤ l.2
    · rw [ite_eq_left behind] at p
      cases p
    · rw [ite_eq_right behind] at p
      cases p
      unfold Bounded at bounded ⊢
      have below : ∀ f ∈ frames, f.1 < lsn ∧ f.2 < version := by
        intro f hf
        have bound := bounded.2 f hf l rfl
        exact ⟨by omega, by omega⟩
      refine ⟨?_, fun h => (by cases h), ?_⟩
      · show (frames ++ [(lsn, version)]).Pairwise (fun a b => a.1 < b.1 ∧ a.2 < b.2)
        rw [List.pairwise_append]
        refine ⟨inc, List.Pairwise.cons (fun _ h => by cases h) List.Pairwise.nil, ?_⟩
        intro f hf g hg
        rw [List.mem_singleton.mp hg]
        exact below f hf
      · intro f hf l' hl'
        have e : l' = (lsn, version) := (Option.some.inj hl').symm
        rw [e]
        rcases List.mem_append.mp hf with old | new
        · have lt := below f old
          exact ⟨Nat.le_of_lt lt.1, Nat.le_of_lt lt.2⟩
        · rw [List.mem_singleton.mp new]
          exact ⟨Nat.le_refl _, Nat.le_refl _⟩

/-- `StreamIndex::version`: the version of the stream's frame at `lsn`. -/
def versionAt (frames : List (Nat × Nat)) (lsn : Nat) : Option Nat := (frames.find? (fun f => decide (f.1 = lsn))).map (·.2)

/-- `StreamIndex::lsn`: the log position of the stream's frame at `version`. -/
def lsnOf (frames : List (Nat × Nat)) (version : Nat) : Option Nat :=
  (frames.find? (fun f => decide (f.2 = version))).map (·.1)

theorem each_coordinate_finds_the_other : ∀ (frames : List (Nat × Nat)), Increasing frames →
    ∀ lsn version, (lsn, version) ∈ frames → versionAt frames lsn = some version ∧ lsnOf frames version = some lsn := by
  intro frames
  induction frames with
  | nil =>
    intro _ lsn version h
    cases h
  | cons a rest ih =>
    intro inc lsn version h
    cases inc with
    | cons head tail =>
      unfold versionAt lsnOf
      rw [List.find?_cons, List.find?_cons]
      rcases List.mem_cons.mp h with ha | hr
      · rw [← ha]
        simp
      · have later := head (lsn, version) hr
        have n1 : decide (a.1 = lsn) = false := decide_eq_false (by omega)
        have n2 : decide (a.2 = version) = false := decide_eq_false (by omega)
        rw [n1, n2]
        exact ih tail lsn version hr

/-! ## (f) At N = 1 -/

/-- `FrameCoordinates::require_aligned`: home's stream, ordinal 0, a nonnegative offset. -/
def requireAligned (stream : Nat) (offset : Int) (ordinal : Nat) : Bool :=
  decide (0 ≤ offset) && decide (stream = 0) && decide (ordinal = 0)

theorem at_one_shard_a_negative_offset_is_refused (stream ordinal : Nat) {offset : Int} (negative : offset < 0) :
    requireAligned stream offset ordinal = false := by
  have n : decide (0 ≤ offset) = false := decide_eq_false (by omega)
  unfold requireAligned
  rw [n]
  all_goals rfl

/-! ## Controls -/

namespace Controls

/-- Mutation: a frame refused unless above the log's highest version of any stream. -/
def fitsGlobalOrder (appended v : Nat) : Bool := decide (appended < v)

theorem refusing_below_another_stream_s_last_livelocks_a_slow_shard :
    fitsGlobalOrder 9 5 = false ∧ framesFit [5] (some 3) [5] = true := by
  decide

/-- Mutation: the per-stream check dropped; a regression lands and replay refuses it. -/
def framesFitAnyOrder (outstanding : List Nat) (frames : List Nat) : Bool := frames.all (fun v => decide (v ∈ outstanding))

theorem dropping_the_per_stream_check_lands_a_regression :
    framesFitAnyOrder [2] [2] = true ∧ framesFit [2] (some 4) [2] = false ∧ push ⟨[(10, 4)], some (10, 4)⟩ 11 2 = none := by
  decide

/-- Mutation: home's batch appended past a begun global record outside the group; home's stream regresses. -/
theorem appending_past_a_begun_record_regresses_home_s_stream :
    defers [3] [] 5 = true ∧ ¬ ((streamOf 0 [(0, 5), (0, 3)]).Pairwise (· < ·)) := by
  refine ⟨by decide, ?_⟩
  intro h
  have : (streamOf 0 [(0, 5), (0, 3)]) = [5, 3] := by decide
  rw [this] at h
  cases h with
  | cons head _ =>
    have := head 3 (by simp)
    omega

/-- Mutation: a nonnegative offset encoded with the sign flag; an aligned header's bytes change. -/
def encodeSigningAll (o : Int) : Encoded := if o = 0 then ⟨false, false, 0⟩ else ⟨true, true, if o < 0 then -o else o⟩

theorem signing_every_offset_changes_aligned_bytes :
    encodeSigningAll 7 = ⟨true, true, 7⟩ ∧ encodeOffset 7 = ⟨true, false, 7⟩ := by
  decide

/-- Mutation: a sign flag with no offset accepted as zero: offset 0 then has two encodings. -/
def decodeSignAsZero (e : Encoded) : Option Int :=
  match e.flag, e.negative with
  | false, _ => some 0
  | true, negative => if e.magnitude = 0 then none else signed e.magnitude negative

theorem accepting_a_bare_sign_gives_zero_two_encodings :
    decodeSignAsZero ⟨false, true, 0⟩ = some 0 ∧ decodeSignAsZero ⟨false, false, 0⟩ = some 0 ∧
      decodeOffset ⟨false, true, 0⟩ = none := by
  decide

/-- Mutation: the index checks the version alone; a frame at an earlier log position lands. -/
def pushByVersion (idx : Index) (lsn version : Nat) : Option Index :=
  match idx.last with
  | some l => if version ≤ l.2 then none else some ⟨idx.frames ++ [(lsn, version)], some (lsn, version)⟩
  | none => some ⟨idx.frames ++ [(lsn, version)], some (lsn, version)⟩

theorem checking_the_version_alone_lands_an_earlier_position :
    pushByVersion ⟨[(10, 4)], some (10, 4)⟩ 9 6 = some ⟨[(10, 4), (9, 6)], some (9, 6)⟩ ∧
      push ⟨[(10, 4)], some (10, 4)⟩ 9 6 = none := by
  decide

end Controls

end RTDB.Multi.StreamOrder
