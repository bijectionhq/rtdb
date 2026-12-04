import Std

namespace RTDB.Core.FoldMetaLaws

abbrev Database := Nat
abbrev Position := Nat
abbrev Time := Int

structure Cut where
  database : Database
  position : Position
  time : Time
  deriving DecidableEq

def advances (before next : Cut) : Prop :=
  next.database = before.database ∧ before.position < next.position ∧ before.time ≤ next.time

theorem successive_advances_preserve_order {before middle next : Cut}
    (first : advances before middle) (second : advances middle next) : advances before next :=
  ⟨second.1.trans first.1, Nat.lt_trans first.2.1 second.2.1, Int.le_trans first.2.2 second.2.2⟩

structure Group where
  origin : Database
  created : Cut
  revoked : Option Cut := none
  terminalReleases : List Nat := []
  deriving DecidableEq

def create (id : Nat) (group : Option Group) (cutNow : Cut) : Option Group :=
  if id = 0 ∨ group.isSome then none else some ⟨cutNow.database, cutNow, none, []⟩

def revoke (group : Option Group) (cutNow : Cut) : Option Group :=
  group.map fun current => { current with revoked := current.revoked.or (some cutNow) }

theorem group_creation_preserves_the_original (id : Nat) (group : Group) (cutNow : Cut) :
    create id (some group) cutNow = none := by simp [create]

theorem first_revocation_ends_the_live_group (group : Group) (cutNow : Cut)
    (live : group.revoked = none) : revoke (some group) cutNow = some { group with revoked := some cutNow } := by
  simp [revoke, live]

theorem a_repeated_revocation_cannot_change_its_first_cut (group : Group) (cutNow first : Cut)
    (revoked : group.revoked = some first) : revoke (some group) cutNow = some group := by
  cases group
  simp_all [revoke]

abbrev atCut (event cut : Cut) : Prop := event.position ≤ cut.position ∧ event.time ≤ cut.time

def clipForkGroup (group : Group) (child : Database) (cut : Cut) : Option Group :=
  if atCut group.created cut then
    some { group with
      created := { group.created with database := child }
      revoked := (group.revoked.filter fun event => decide (atCut event cut)).map
        fun event => { event with database := child } }
  else none

def clipRestoredGroup (group : Group) (cut : Cut) : Option Group :=
  if atCut group.created cut ∨ group.revoked.isSome ∨ !group.terminalReleases.isEmpty then some group else none

theorem fork_rebases_positions_and_keeps_custody_origin {group next : Group} {child cut}
    (forked : clipForkGroup group child cut = some next) :
    next.origin = group.origin ∧ next.created = { group.created with database := child } := by
  unfold clipForkGroup at forked
  split at forked
  · cases forked
    exact ⟨rfl, rfl⟩
  · contradiction

theorem restoration_keeps_revocation_and_terminal_release (group : Group) (cut : Cut)
    (terminal : group.revoked.isSome = true ∨ group.terminalReleases.isEmpty = false) :
    clipRestoredGroup group cut = some group := by
  rcases terminal with released | settled
  · simp [clipRestoredGroup, released]
  · simp [clipRestoredGroup, settled]

structure Fence where
  epoch : Nat
  writer : Option Nat
  deriving DecidableEq

def nextFence (own database : Database) (handoff : Bool) (current : Option Fence) (next : Fence) : Prop :=
  database = own ∧ 0 < next.epoch ∧ handoff = false ∧
    ∀ fence, current = some fence →
      (next.writer = none ∧ fence.epoch < next.epoch) ∨
        (fence.writer = none ∧ next.writer.isSome = true ∧ next.epoch = fence.epoch)

theorem accepted_writer_fence_preserves_epoch {own database handoff current next}
    (accepted : nextFence own database handoff (some current) next) : current.epoch ≤ next.epoch := by
  rcases accepted.2.2.2 current rfl with ⟨_, closed⟩ | ⟨_, _, claimed⟩
  · exact Nat.le_of_lt closed
  · exact Nat.le_of_eq claimed.symm

theorem an_open_epoch_cannot_be_reassigned {own database handoff current next}
    (accepted : nextFence own database handoff (some current) next)
    (openWriter : current.writer.isSome = true) : next.writer = none ∧ current.epoch < next.epoch := by
  rcases accepted.2.2.2 current rfl with closing | ⟨closed, _, _⟩
  · exact closing
  · simp [closed] at openWriter

def handoffEpoch (epoch : Nat) : Option Nat :=
  if epoch < 18446744073709551615 then some (epoch + 1) else none

theorem handoff_strictly_increases_epoch {epoch next : Nat}
    (prepared : handoffEpoch epoch = some next) : epoch < next := by
  unfold handoffEpoch at prepared
  split at prepared
  · cases prepared
    omega
  · contradiction

def claimHandoff (own database epoch : Nat) (successor : Option Nat) (fence : Fence) : Prop :=
  database = own ∧ successor.isSome = true ∧ fence.epoch = epoch ∧ fence.writer = successor

theorem handoff_claim_has_the_same_epoch_and_successor {own database epoch successor fence}
    (claimed : claimHandoff own database epoch successor fence) :
    fence.epoch = epoch ∧ fence.writer = successor := claimed.2.2

def expirePins (lo : Option Time) (expiries : List Time) : List Time :=
  match lo with
  | none => expiries
  | some observed => expiries.filter fun expiry => decide (observed < expiry)

theorem a_pin_at_its_expiry_is_removed {lo expiry : Time} {expiries : List Time}
    (expired : expiry ≤ lo) : expiry ∉ expirePins (some lo) expiries := by
  simp [expirePins, Int.not_lt.mpr expired]

structure StoreHold where
  expires : Time
  watch : Bool

def expireStoreHolds (lo : Time) (holds : List StoreHold) : List StoreHold :=
  holds.filter fun hold => hold.watch || decide (lo < hold.expires)

theorem store_hold_expiry_preserves_watches_and_only_live_ordinary_holds {lo holds hold} :
    hold ∈ expireStoreHolds lo holds ↔ hold ∈ holds ∧ (hold.watch = true ∨ lo < hold.expires) := by
  simp [expireStoreHolds]

theorem scoped_hold_expires_at_its_bound {now expires : Time} (expired : expires ≤ now) :
    ¬ now < expires := Int.not_lt.mpr expired

def closedThrough (closed removed : Position) : Position := max closed removed

def coalescedDeadline (previous proposed : Time) : Time := min previous proposed

theorem closing_erases_never_regresses {old removed new : Position}
    (closed : closedThrough old removed = new) : old ≤ new := by
  rw [← closed]
  exact Nat.le_max_left _ _

theorem coalescing_can_only_tighten_deadlines (old proposed : Time) :
    coalescedDeadline old proposed ≤ old ∧ coalescedDeadline old proposed ≤ proposed :=
  ⟨Int.min_le_left _ _, Int.min_le_right _ _⟩

structure Cap where
  pinned : Position
  visible : Position
  time : Time
  deriving DecidableEq

def remainingCaps (materialized : Position) (caps : List Cap) : List Cap :=
  caps.filter fun cap => decide (materialized < cap.pinned)

theorem an_unmaterialized_cap_remains {materialized caps cap}
    (present : cap ∈ caps) (ahead : materialized < cap.pinned) : cap ∈ remainingCaps materialized caps :=
  List.mem_filter.mpr ⟨present, decide_eq_true ahead⟩

theorem a_materialized_cap_is_removed {materialized caps cap}
    (covered : cap.pinned ≤ materialized) : cap ∉ remainingCaps materialized caps := by
  intro present
  exact Nat.not_lt_of_ge covered (of_decide_eq_true (List.mem_filter.mp present).2)

structure Definition where
  basis : Cut
  data : Nat
  deriving DecidableEq

def visibleDefinitions (time : Time) (history : List Definition) : List Definition :=
  history.filter fun definition => decide (definition.basis.time ≤ time)

theorem retained_definition_is_visible {time history definition}
    (kept : definition ∈ visibleDefinitions time history) : definition.basis.time ≤ time := by
  exact of_decide_eq_true (List.mem_filter.mp kept).2

theorem safely_evicted_definition_has_a_visible_successor {floor readTime : Time} {successor : Definition}
    (superseded : successor.basis.time ≤ floor) (retained : floor ≤ readTime) :
    successor.basis.time ≤ readTime := Int.le_trans superseded retained

def attach (names : List Nat) (name : Nat) : Option (List Nat) :=
  if name ∈ names then none else some (name :: names)

theorem attaching_keeps_names_unique {names name next} (unique : names.Nodup)
    (attached : attach names name = some next) : next.Nodup := by
  unfold attach at attached
  split at attached
  · contradiction
  · cases attached
    simp_all

structure Source where
  owner : Database
  boundAt : Position
  rewound : Bool
  next : Nat
  deriving DecidableEq

def advanceSource (source : Source) (database : Database) (boundAt : Position) (endOffset : Nat) : Option Source :=
  if source.owner = database ∧ source.rewound = false ∧ source.boundAt = boundAt then
    some { source with next := max source.next endOffset }
  else none

theorem source_advance_checks_owner_and_binding {source database boundAt endOffset next}
    (changed : advanceSource source database boundAt endOffset = some next) :
    source.owner = database ∧ source.rewound = false ∧ source.boundAt = boundAt ∧ source.next ≤ next.next := by
  unfold advanceSource at changed
  split at changed
  next admitted =>
    cases changed
    exact ⟨admitted.1, admitted.2.1, admitted.2.2, Nat.le_max_left _ _⟩
  next => contradiction

structure LocalState where
  storeWriters : List Fence := []
  storeHolds : List StoreHold := []
  pins : List Time := []
  scopedHolds : List Time := []
  forkPins : List Position := []
  attachments : List Nat := []
  eraseDeadlines : List Time := []
  closedErases : Option Position := none
  restores : List Cap := []
  latestRevocation : Option Cut := none

structure State where
  head : Cut
  witnessLower : Option Time
  family : Nat
  depth : Nat
  ancestors : List (Database × Position)
  caps : List Cap
  storeFloor : Position
  storeReading : Option Time
  formatFloor : Nat
  historyWindow : Nat
  definitionHistory : List Definition
  custody : List Group
  usedPlacements : List Nat
  source : Option Source
  own : LocalState

private def rebased (child : Database) (definition : Definition) : Definition :=
  { definition with basis := { definition.basis with database := child } }

def fork (parent : State) (child : Database) (pinned : Position) (selected : Option Cut) : State :=
  let earlier := selected.filter fun cut => decide (cut.time < parent.head.time)
  let caps := earlier.toList.map fun cut => (⟨pinned, cut.position, cut.time⟩ : Cap)
  { parent with
    head := ⟨child, pinned, parent.head.time⟩
    witnessLower := none
    depth := parent.depth + 1
    ancestors := (parent.head.database, pinned) :: parent.ancestors
    caps := parent.caps ++ caps
    definitionHistory := (earlier.elim parent.definitionHistory
      fun cut => visibleDefinitions cut.time parent.definitionHistory).map (rebased child)
    custody := parent.custody.filterMap fun group => match earlier with
      | none => some { group with
          created := { group.created with database := child }
          revoked := group.revoked.map fun event => { event with database := child } }
      | some cut => clipForkGroup group child cut
    own := {} }

theorem fork_uses_the_pinned_root_and_selected_visibility {parent child pinned cut}
    (earlier : cut.time < parent.head.time) :
    let next := fork parent child pinned (some cut)
    next.head.position = pinned ∧ next.ancestors = (parent.head.database, pinned) :: parent.ancestors ∧
      next.caps = parent.caps ++ [⟨pinned, cut.position, cut.time⟩] := by
  simp [fork, earlier]

theorem fork_carries_nonversioned_state (parent : State) (child pinned : Nat) (selected : Option Cut) :
    let next := fork parent child pinned selected
    next.family = parent.family ∧ next.storeFloor = parent.storeFloor ∧ next.storeReading = parent.storeReading ∧
      next.formatFloor = parent.formatFloor ∧ next.historyWindow = parent.historyWindow ∧
      next.usedPlacements = parent.usedPlacements ∧ next.source = parent.source ∧ next.own = {} := by
  exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

def restore (state : State) (cut : Cut) (position : Position) (kept : Option Position) : State :=
  let cap : Cap := ⟨position, cut.position, cut.time⟩
  let own := state.own
  let restores := own.restores ++ [cap]
  let retained := if 64 < restores.length then restores.tail else restores
  { state with
    caps := state.caps ++ [cap]
    definitionHistory := visibleDefinitions cut.time state.definitionHistory
    custody := state.custody.filterMap fun group => clipRestoredGroup group cut
    source := state.source.map fun bound => { bound with rewound := true }
    own := { own with forkPins := own.forkPins ++ kept.toList, restores := retained } }

theorem restore_keeps_monotone_and_erasure_state (state : State) (cut : Cut) (position : Position) (kept : Option Position) :
    let next := restore state cut position kept
    next.head = state.head ∧ next.witnessLower = state.witnessLower ∧ next.ancestors = state.ancestors ∧
      next.own.storeWriters = state.own.storeWriters ∧ next.own.storeHolds = state.own.storeHolds ∧
      next.own.pins = state.own.pins ∧ next.own.scopedHolds = state.own.scopedHolds ∧
      next.own.attachments = state.own.attachments ∧ next.formatFloor = state.formatFloor ∧
      next.storeFloor = state.storeFloor ∧ next.storeReading = state.storeReading ∧
      next.own.eraseDeadlines = state.own.eraseDeadlines ∧ next.own.closedErases = state.own.closedErases ∧
      next.own.latestRevocation = state.own.latestRevocation ∧ next.usedPlacements = state.usedPlacements := by
  exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

theorem a_restored_source_keeps_its_cursor_but_cannot_advance {state source}
    (prior : state.source = some source) (cut : Cut) (position : Position) (kept : Option Position)
    (database : Database) (binding : Position) (endOffset : Nat) :
    let restored := restore state cut position kept
    restored.source = some { source with rewound := true } ∧
      (restored.source.bind fun bound => advanceSource bound database binding endOffset) = none := by
  simp [restore, prior, advanceSource]

#print axioms accepted_writer_fence_preserves_epoch
#print axioms source_advance_checks_owner_and_binding
#print axioms fork_uses_the_pinned_root_and_selected_visibility
#print axioms restore_keeps_monotone_and_erasure_state

end RTDB.Core.FoldMetaLaws
