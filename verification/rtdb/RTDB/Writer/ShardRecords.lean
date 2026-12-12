import Std

/-!
Reserved shard records under SHARD-v1 (`format/src/log_record/shard.rs` `ShardRecord`).

Append: `reserve_control` and `append_group` (`writer/src/pipeline/writer.rs`) refuse every `Record::Shard` other
than `Place` and `Adopted` with `ShardRecord::unsupported()` before a position is reserved, so a refused append
leaves the writer as it was and every reserved shard record is a `Place` or an `Adopted`.

Replay: `fold_global` (`tx/src/replay.rs`) folds exactly the global shard set, `Place` through `fold_place` and
`Prepare`, `Stream` and `VersionLease` through `fold_control(stage_2_effect(..))`, and folds no other shard kind
into global state. `Committed::apply` refuses, before the entry's witness folds, every shard kind other than
`Place` and `Adopted` that is not a cross-shard or stage-2 record of home's multiplexed log.
-/

namespace RTDB.Writer.ShardRecords

inductive ShardKind where
  | slot | settle | apply | void | place | adopted | prepare | stream | versionLease
  deriving DecidableEq, Repr

inductive Record where
  | shard (kind : ShardKind)
  | other (tag : Nat)
  deriving DecidableEq, Repr

/-- `matches!(record, ShardRecord::Place { .. } | ShardRecord::Adopted { .. })`. -/
def appendable : ShardKind → Bool
  | .place | .adopted => true
  | _ => false

/-- The shard records `fold_global` folds into global state. -/
def foldsGlobally : ShardKind → Bool
  | .place | .prepare | .stream | .versionLease => true
  | _ => false

/-- `cross_shard`. -/
def crossShard : ShardKind → Bool
  | .slot | .settle | .apply | .void => true
  | _ => false

/-- `stage_2`. -/
def stage2 : ShardKind → Bool
  | .prepare | .stream | .versionLease => true
  | _ => false

/-- The record a refused append or replay would have taken. -/
def refused : Record → Bool
  | .shard kind => !appendable kind
  | .other _ => false

structure Writer where
  next : Nat
  reserved : List (Nat × Record)

inductive Refusal where
  | shardRecordUnsupported (kind : ShardKind)
  deriving DecidableEq, Repr

/-- `writer.reserve()` and the `Append` entry it carries. -/
def reserve (w : Writer) (record : Record) : Writer × Nat :=
  (⟨w.next + 1, w.reserved ++ [(w.next, record)]⟩, w.next)

/-- `reserve_control`: the refusal precedes the reservation. -/
def reserveControl (w : Writer) : Record → Except Refusal (Writer × Nat)
  | .shard kind => if appendable kind then .ok (reserve w (.shard kind)) else .error (.shardRecordUnsupported kind)
  | .other tag => .ok (reserve w (.other tag))

/-- The reservations of a group, one `reserve_control` after another. -/
def reserveAll (w : Writer) : List Record → Except Refusal Writer
  | [] => .ok w
  | record :: rest =>
    match reserveControl w record with
    | .error cause => .error cause
    | .ok result => reserveAll result.1 rest

/-- `append_group`: find the first refused shard record and refuse the whole group before any reservation. -/
def appendGroup (w : Writer) (records : List Record) : Except Refusal Writer :=
  match records.find? refused with
  | some (.shard kind) => .error (.shardRecordUnsupported kind)
  | _ => reserveAll w records

/-- Every reserved shard record is a `Place` or an `Adopted`. -/
def reservesOnlyAppendable (w : Writer) : Prop :=
  ∀ entry ∈ w.reserved, ∀ kind, entry.2 = .shard kind → appendable kind = true

theorem reserve_control_refuses_before_reserving (w : Writer) {kind : ShardKind} (refuse : appendable kind = false) :
    reserveControl w (.shard kind) = .error (.shardRecordUnsupported kind) := by
  simp [reserveControl, refuse]

theorem reserve_control_reserves_only_appendable {w next : Writer} {record : Record} {at_ : Nat}
    (kept : reservesOnlyAppendable w) (reserved : reserveControl w record = .ok (next, at_)) :
    reservesOnlyAppendable next := by
  have extend : ∀ (r : Record), (∀ kind, r = .shard kind → appendable kind = true) →
      reservesOnlyAppendable (reserve w r).1 := by
    intro r allowed entry member kind same
    rcases List.mem_append.mp member with old | new
    · exact kept entry old kind same
    · rw [List.mem_singleton] at new
      subst new
      exact allowed kind same
  cases record with
  | shard kind =>
    by_cases allowed : appendable kind = true
    · have taken : reserveControl w (.shard kind) = .ok (reserve w (.shard kind)) := by
        simp [reserveControl, allowed]
      rw [taken] at reserved
      have first : (reserve w (.shard kind)).1 = next := congrArg Prod.fst (Except.ok.inj reserved)
      rw [← first]
      exact extend (.shard kind) fun _ same => by
        cases same
        exact allowed
    · simp [reserveControl, allowed] at reserved
  | other tag =>
    have taken : reserveControl w (.other tag) = .ok (reserve w (.other tag)) := rfl
    rw [taken] at reserved
    have first : (reserve w (.other tag)).1 = next := congrArg Prod.fst (Except.ok.inj reserved)
    rw [← first]
    exact extend (.other tag) fun _ same => by cases same

theorem reserve_all_reserves_only_appendable :
    ∀ (records : List Record) (w next : Writer), reservesOnlyAppendable w → reserveAll w records = .ok next →
      reservesOnlyAppendable next
  | [], w, next, kept, done => by
    have same : w = next := Except.ok.inj done
    subst same
    exact kept
  | record :: rest, w, next, kept, done => by
    cases step : reserveControl w record with
    | error _ => simp [reserveAll, step] at done
    | ok result =>
      simp only [reserveAll, step] at done
      exact reserve_all_reserves_only_appendable rest result.1 next
        (reserve_control_reserves_only_appendable kept (show reserveControl w record = .ok (result.1, result.2) from step))
        done

/-- A group holding a refused shard record is refused as a whole before any position is reserved, naming the
first refused record; a successful group reserves only `Place` and `Adopted` among shard records. -/
theorem append_group_refuses_before_reserving (w : Writer) {records : List Record}
    (holds : ∃ record ∈ records, refused record = true) :
    ∃ kind, appendable kind = false ∧ appendGroup w records = .error (.shardRecordUnsupported kind) := by
  cases found : records.find? refused with
  | none =>
    obtain ⟨record, member, bad⟩ := holds
    exact absurd bad (List.find?_eq_none.mp found record member)
  | some record =>
    have bad : refused record = true := List.find?_some found
    cases record with
    | shard kind =>
      refine ⟨kind, ?_, ?_⟩
      · simpa [refused] using bad
      · simp [appendGroup, found]
    | other _ => simp [refused] at bad

theorem append_group_reserves_only_appendable {w next : Writer} {records : List Record}
    (kept : reservesOnlyAppendable w) (appended : appendGroup w records = .ok next) : reservesOnlyAppendable next := by
  unfold appendGroup at appended
  split at appended
  · cases appended
  · exact reserve_all_reserves_only_appendable records w next kept appended

/-- `fold_global` on a shard record: which global effect it folds, if any. -/
inductive GlobalFold where
  | place
  | control (kind : ShardKind)
  | none
  deriving DecidableEq, Repr

def foldGlobal : ShardKind → GlobalFold
  | .place => .place
  | .prepare => .control .prepare
  | .stream => .control .stream
  | .versionLease => .control .versionLease
  | _ => .none

/-- `fold_global` folds exactly the allowed set, and `stage_2_effect` only ever receives a stage-2 record. -/
theorem fold_global_folds_exactly_the_global_set (kind : ShardKind) :
    (foldGlobal kind ≠ .none ↔ foldsGlobally kind = true) ∧
      (∀ control, foldGlobal kind = .control control → stage2 control = true ∧ control = kind) := by
  cases kind <;> simp [foldGlobal, foldsGlobally, stage2]

/-- `Committed::apply`'s refusal, checked before the header witness folds. -/
def replayRefuses (multiplexed : Bool) (kind : ShardKind) : Bool :=
  !appendable kind && !(multiplexed && (crossShard kind || stage2 kind))

/-- A database of one stream refuses at replay every shard kind it never appends; home's multiplexed log also
admits the cross-shard and stage-2 records, and every globally folded kind is admitted there. -/
theorem replay_refuses_what_one_stream_never_appends (kind : ShardKind) :
    (replayRefuses false kind = true ↔ appendable kind = false) ∧
      (foldsGlobally kind = true → replayRefuses true kind = false) := by
  cases kind <;> simp [replayRefuses, appendable, crossShard, stage2, foldsGlobally]

/-- The mutant `reserve_control` that reserves before refusing leaves a reserved position behind a refusal. -/
def reserveThenRefuse (w : Writer) : Record → Writer × Except Refusal Nat
  | .shard kind => if appendable kind then ((reserve w (.shard kind)).1, .ok w.next)
    else ((reserve w (.shard kind)).1, .error (.shardRecordUnsupported kind))
  | record => ((reserve w record).1, .ok w.next)

theorem reserving_before_refusing_breaks_the_writer :
    let w : Writer := ⟨3, []⟩
    (reserveThenRefuse w (.shard .prepare)).2 = .error (.shardRecordUnsupported .prepare) ∧
      ¬ reservesOnlyAppendable (reserveThenRefuse w (.shard .prepare)).1 := by
  refine ⟨rfl, fun only => ?_⟩
  have := only (3, .shard .prepare) (by simp [reserveThenRefuse, reserve, appendable]) .prepare rfl
  simp [appendable] at this

end RTDB.Writer.ShardRecords
