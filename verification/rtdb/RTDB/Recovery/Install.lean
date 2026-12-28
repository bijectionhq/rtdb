import RTDB.Log.Contract
import Logkeeper.FoldableLog
import RTDB.Recovery.Image

namespace RTDB.Recovery.Install

open RTDB.Recovery.Image (supported)
open _root_.Logkeeper.Recovery (Resumable)

structure ImageHeader where
  incarnation : Nat
  through : Nat
  chain : Nat
  root : Nat
  codec : Nat
  keys : List Nat
  fold : Nat
  deriving DecidableEq, Repr

structure Evidence where
  incarnation : Nat
  floor : Nat
  head : Nat
  deriving DecidableEq, Repr

structure CandidateSummary where
  evidence : Option Evidence
  announceAt : Nat
  announced : ImageHeader
  decoded : ImageHeader
  currentCodec : Nat
  target : Nat
  suffix : Option (Nat × Nat)
  deriving DecidableEq, Repr

inductive Refusal
  | unverified
  | unannounced
  | incarnationMismatch
  | rootMismatch
  | codecUnsupported
  | headerMismatch
  | foldMismatch
  | regressed
  | trimmed
  | inexactSuffix
  deriving DecidableEq, Repr

structure CutPlan where
  evidence : Evidence
  through : Nat
  target : Nat
  deriving DecidableEq, Repr

def announcedInEvidence (floor head position through : Nat) : Bool :=
  decide (0 < floor ∧ floor ≤ position ∧ position ≤ head ∧ through < position)

def suffixRefusal (through target floor : Nat) (range : Option (Nat × Nat)) : Option Refusal :=
  match range with
  | none => if target = through then none else some .inexactSuffix
  | some (first, last) =>
    if target ≤ through then some .inexactSuffix
    else if first < floor ∨ through + 1 < floor then some .trimmed
    else if first = through + 1 ∧ last = target then none else some .inexactSuffix

def admitCandidate (summary : CandidateSummary) : Except Refusal CutPlan :=
  match summary.evidence with
  | none => .error .unverified
  | some evidence =>
    let announced := summary.announced
    let decoded := summary.decoded
    if !announcedInEvidence evidence.floor evidence.head summary.announceAt announced.through then
      .error .unannounced
    else if evidence.incarnation ≠ announced.incarnation ∨ announced.incarnation ≠ decoded.incarnation then
      .error .incarnationMismatch
    else if announced.root ≠ decoded.root then .error .rootMismatch
    else if !supported summary.currentCodec announced.codec then .error .codecUnsupported
    else if announced.through ≠ decoded.through ∨ announced.chain ≠ decoded.chain ∨
        announced.codec ≠ decoded.codec ∨ announced.keys ≠ decoded.keys then .error .headerMismatch
    else if announced.fold ≠ decoded.fold then .error .foldMismatch
    else if summary.target < announced.through ∨ evidence.head < summary.target then .error .regressed
    else
      match suffixRefusal announced.through summary.target evidence.floor summary.suffix with
      | some refusal => .error refusal
      | none => .ok ⟨evidence, announced.through, summary.target⟩

theorem unverified_refusal (summary : CandidateSummary) (absent : summary.evidence = none) :
    admitCandidate summary = .error .unverified := by
  simp [admitCandidate, absent]

theorem install_refuses_cleanly (summary : CandidateSummary) (failure : Refusal)
    (refused : admitCandidate summary = .error failure) :
    ¬ ∃ plan, admitCandidate summary = .ok plan := by
  intro candidate
  obtain ⟨plan, accepted⟩ := candidate
  rw [refused] at accepted
  contradiction

theorem admit_requires_supported_codec (summary : CandidateSummary) (plan : CutPlan)
    (accepted : admitCandidate summary = .ok plan) :
    supported summary.currentCodec summary.announced.codec = true := by
  cases hasEvidence : summary.evidence with
  | none => simp [admitCandidate, hasEvidence] at accepted
  | some evidence =>
    cases supportedVersion : supported summary.currentCodec summary.announced.codec
    · simp [admitCandidate, hasEvidence, supportedVersion] at accepted
      split at accepted
      · contradiction
      · split at accepted
        · contradiction
        · split at accepted <;> contradiction
    · rfl

/-- A base that stands for the log through its cut, and the exact records after it. The base need not be the folded state:
an image whose merges dropped expired rows only covers it. -/
structure VerifiedCut (log : Resumable E S) where
  source : List E
  through : Nat
  target : Nat
  readableBase : S
  suffix : List E
  ordered : through ≤ target
  withinSource : target ≤ source.length
  certifiedBase : log.Covers readableBase (source.take through)
  exactSuffix : suffix = (source.take target).drop through

def install {log : Resumable E S} (cut : VerifiedCut log) : S :=
  cut.suffix.foldl log.step cut.readableBase

/-- The installed state stands for the log through the target. -/
theorem install_covers {log : Resumable E S} (cut : VerifiedCut log) :
    log.Covers (install cut) (cut.source.take cut.target) := by
  rw [install, cut.exactSuffix]
  exact cut.certifiedBase.to_cut cut.ordered

/-- From the bytes of an image: its root binds the state it was encoded from, which covers the log through the cut. -/
theorem certified_image_installs {log : Resumable E S} {hashed : Encoded → Prop} (codec : Image.Codec S Encoded Digest)
    (version : Nat) (kept : S) (image : Encoded) (source : List E) (through target : Nat)
    (ordered : through ≤ target) (available : target ≤ source.length)
    (covers : log.Covers kept (source.take through))
    (allowed : supported codec.current version = true)
    (rootMatches : codec.root image = codec.root (codec.checkpoint version kept))
    (bindsImage : ∀ left right, hashed left → hashed right → codec.root left = codec.root right → left = right)
    (read : hashed image) (built : hashed (codec.checkpoint version kept)) :
    ∃ cut : VerifiedCut log, codec.restore image = .ok cut.readableBase ∧ cut.through = through ∧
      cut.suffix = (source.take target).drop through ∧ log.Covers (install cut) (source.take target) := by
  let cut : VerifiedCut log := {
    source := source
    through := through
    target := target
    readableBase := kept
    suffix := (source.take target).drop through
    ordered := ordered
    withinSource := available
    certifiedBase := covers
    exactSuffix := rfl
  }
  exact ⟨cut, Image.certified_restore codec version kept image allowed rootMatches bindsImage read built, rfl, rfl,
    install_covers cut⟩

theorem replay_suffix_from_checkpoint (applyEntry : S → E → S) (init : S)
    (source : List E) (through target : Nat) (ordered : through ≤ target) :
    ((source.take target).drop through).foldl applyEntry ((source.take through).foldl applyEntry init) =
      (source.take target).foldl applyEntry init := by
  have held : (Resumable.plain init applyEntry).Covers ((source.take through).foldl applyEntry init)
      (source.take through) := rfl
  exact held.to_cut ordered

inductive CursorReplay (source : List E) : Nat → Nat → List E → Prop where
  | stop (cut : Nat) : CursorReplay source cut cut []
  | retry : CursorReplay source start target delivered → CursorReplay source start target delivered
  | deliver (original : source[start]? = some entry)
      (rest : CursorReplay source (start + 1) target delivered) :
      CursorReplay source start target (entry :: delivered)

theorem cursor_replay_covers_exact_segment
    (replay : CursorReplay source start target delivered) :
    start ≤ target ∧ delivered = (source.take target).drop start := by
  have suffix : start ≤ target ∧ delivered.length = target - start ∧
      delivered ++ source.drop target = source.drop start := by
    induction replay with
    | stop => simp
    | retry _ ih => exact ih
    | @deliver position entry _ _ original _ ih =>
      obtain ⟨present, same⟩ := List.getElem?_eq_some_iff.mp original
      obtain ⟨ordered, count, exactSuffix⟩ := ih
      refine ⟨by omega, by simp only [List.length_cons]; omega, ?_⟩
      rw [List.cons_append, exactSuffix, List.drop_eq_getElem_cons present, same]
  obtain ⟨ordered, count, exactSuffix⟩ := suffix
  refine ⟨ordered, ?_⟩
  have selected := congrArg (List.take (target - start)) exactSuffix
  rw [List.take_drop, Nat.add_sub_of_le ordered] at selected
  rw [← count, List.take_append_of_le_length (Nat.le_refl _), List.take_length] at selected
  exact selected

theorem certified_checkpoint_with_retried_delivery
    (applyEntry : S → E → S) (init : S) (replay : CursorReplay source start target delivered) :
    delivered.foldl applyEntry ((source.take start).foldl applyEntry init) =
      (source.take target).foldl applyEntry init := by
  obtain ⟨ordered, exactSuffix⟩ := cursor_replay_covers_exact_segment replay
  rw [exactSuffix]
  exact replay_suffix_from_checkpoint applyEntry init source start target ordered

def snapshotAt (applyEntry : S → E → S) (init : S) (source : List E) (basis : Nat) : Option S :=
  if basis ≤ source.length then some ((source.take basis).foldl applyEntry init) else none

theorem snapshot_reply_is_at_the_requested_basis
    (applyEntry : S → E → S) (init : S) (source : List E) (basis : Nat) (value : S)
    (reply : snapshotAt applyEntry init source basis = some value) :
    basis ≤ source.length ∧ value = (source.take basis).foldl applyEntry init := by
  unfold snapshotAt at reply
  split at reply <;> simp_all

theorem VerifiedCut.base_exact {applyEntry : S → E → S} {init : S}
    (cut : VerifiedCut (Resumable.plain init applyEntry)) :
    cut.readableBase = (cut.source.take cut.through).foldl applyEntry init :=
  cut.certifiedBase

theorem install_exact {applyEntry : S → E → S} {init : S} (cut : VerifiedCut (Resumable.plain init applyEntry)) :
    install cut = (cut.source.take cut.target).foldl applyEntry init :=
  install_covers cut

theorem any_base_same_state {applyEntry : S → E → S} {init : S}
    (left right : VerifiedCut (Resumable.plain init applyEntry))
    (source : left.source = right.source) (target : left.target = right.target) :
    install left = install right := by
  rw [install_exact left, install_exact right, source, target]

theorem install_complete {applyEntry : S → E → S} {init : S}
    (source : List E) (through target : Nat) (image : S) (suffix : List E)
    (ordered : through ≤ target) (covered : target ≤ source.length)
    (certified : image = (source.take through).foldl applyEntry init)
    (exact : suffix = (source.take target).drop through) :
    ∃ cut : VerifiedCut (Resumable.plain init applyEntry), cut.source = source ∧ cut.target = target ∧
      install cut = (source.take target).foldl applyEntry init := by
  let cut : VerifiedCut (Resumable.plain init applyEntry) :=
    ⟨source, through, target, image, suffix, ordered, covered, certified, exact⟩
  exact ⟨cut, rfl, rfl, install_exact cut⟩

end RTDB.Recovery.Install
