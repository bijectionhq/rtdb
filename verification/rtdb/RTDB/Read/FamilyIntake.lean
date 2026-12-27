import Std

namespace RTDB.Read.FamilyIntake

def subjectPosition (routes : Bool) (table part limit : Nat) : Prop :=
  routes = true ∧ table ≤ 1 ∧ part = 0 ∧ 0 < limit

def resumeTable (start current : Nat) : Prop := start = current

def scanMask (opened observed : Nat) : Prop := opened = observed

/-- Skipping a missing binding table starts a fresh attachment scan.
Neither relation can publish under an erase epoch later than its opening. -/
theorem subject_scan_boundaries {routes : Bool} {table part limit current opened observed : Nat}
    (admitted : subjectPosition routes table part limit) (later : table < current)
    (held : scanMask opened observed) :
    routes = true ∧ (table = 0 ∨ table = 1) ∧ part = 0 ∧ 0 < limit ∧
      ¬ resumeTable table current ∧ ¬ scanMask opened (observed + 1) := by
  obtain ⟨selected, bound, onlyPart, funded⟩ := admitted
  unfold scanMask at held
  refine ⟨selected, by omega, onlyPart, funded, Nat.ne_of_lt later, ?_⟩
  unfold scanMask
  omega

def headEdge (earlier first later second : Nat) : Prop := earlier < later ∧ first < second

def expiredHead (position floor : Nat) : Prop := position < floor

def visibleTurn (observed intake : Nat) : Prop := observed ≤ intake

/-- Increasing histories admit two prefix searches.
The selected turn can be trimmed only by a floor strictly above its own position. -/
theorem intake_and_trim_are_prefixes {earlier first later second : Nat}
    (ordered : headEdge earlier first later second) (intake floor : Nat) :
    (visibleTurn later intake → visibleTurn earlier intake) ∧
      (expiredHead second floor → expiredHead first floor) ∧
      ((visibleTurn earlier intake ∧ ¬visibleTurn later intake ∧ ¬expiredHead first floor) ↔
        earlier ≤ intake ∧ intake < later ∧ floor ≤ first) := by
  unfold headEdge at ordered
  unfold visibleTurn expiredHead
  omega

def retirementBase (dropped : Int) (hold : Option Int) : Int :=
  max dropped (hold.getD dropped)

/-- The legal erasure clock starts at the earliest instant satisfying both bounds. -/
theorem erasure_starts_after_hold (dropped limit : Int) (hold : Option Int) :
    retirementBase dropped hold ≤ limit ↔
      dropped ≤ limit ∧ (∀ bound, hold = some bound → bound ≤ limit) := by
  cases hold <;> simp [retirementBase, Int.max_le]

def retainedHistory (owners : Nat) : Prop := 0 < owners

def registeredRoot (parent : Option Bool) : Prop := parent = some false

def directChild (owners : Nat) (sameParent : Bool) (birth : Option Nat) (cut : Nat) : Prop :=
  retainedHistory owners ∧ sameParent = true ∧ birth = some cut

/-- A successor can close only the exact parent cut at which it was born.
Dropping its last owner invalidates the edge without making the member a root. -/
theorem unique_direct_birth {owners cut other : Nat} {sameParent : Bool} {birth : Option Nat}
    (child : directChild owners sameParent birth cut) :
    retainedHistory owners ∧ sameParent = true ∧
      (directChild owners sameParent birth other ↔ cut = other) ∧
      ¬ directChild 0 sameParent birth cut ∧ ¬ registeredRoot (some birth.isSome) := by
  obtain ⟨alive, same, rfl⟩ := child
  refine ⟨alive, same, ?_, ?_, ?_⟩
  · simp [directChild, alive, same]
  · simp [directChild, retainedHistory]
  · simp [registeredRoot]

theorem absent_has_no_root : ¬ registeredRoot none := by simp [registeredRoot]

def holdsHead (found : Option Nat) (head : Nat) : Prop := found = some head

def namedReservation (id : Nat) : Prop := id ≠ 0

def reservedChild (id child : Nat) (root : Option Nat) : Prop :=
  child = id ∧ root ≠ some id

inductive BornDiscard where
  | wrongChild
  | noReservation
  | endChild
  | keepAttached

def bornDiscard (id child : Nat) (root : Option Nat) (attached : Option Bool) : BornDiscard :=
  if child = id ∧ root ≠ some id then
    match attached with
    | none => .noReservation
    | some true => .keepAttached
    | some false => .endChild
  else .wrongChild

theorem discard_ends_only_reserved (id child : Nat) (root : Option Nat) (attached : Option Bool) :
    bornDiscard id child root attached = .endChild ↔
      reservedChild id child root ∧ attached = some false := by
  by_cases same : child = id <;> by_cases founder : root = some id <;>
    simp [bornDiscard, reservedChild, same, founder]
  cases attached with
  | none => simp
  | some won => cases won <;> simp

theorem attach_prevents_discard (id child : Nat) (root : Option Nat) :
    bornDiscard id child root (some true) ≠ .endChild := by
  simp [discard_ends_only_reserved]

/-- The hidden-child gate precedes the directory's membership and liveness checks. -/
theorem discard_excludes_roots_and_substitutions {id child : Nat} {root : Option Nat}
    (named : namedReservation id) (bound : reservedChild id child root) :
    child ≠ 0 ∧ child = id ∧ root ≠ some child ∧ ¬ reservedChild id child (some id) := by
  obtain ⟨rfl, different⟩ := bound
  exact ⟨named, rfl, different, fun bad => bad.2 rfl⟩

/-- A timer firing supplies no authority. The reservation must still be
hidden under this exact identity, with a witnessed lower bound at its end. -/
def expires (id child : Nat) (root : Option Nat) (attached : Option Bool)
    (deadline : Int) (lower : Option Int) : Prop :=
  bornDiscard id child root attached = .endChild ∧
    ∃ clock, lower = some clock ∧ deadline ≤ clock

theorem expiry_needs_hidden_witness (id child : Nat) (root : Option Nat)
    (attached : Option Bool) (deadline clock : Int) :
    expires id child root attached deadline (some clock) ↔
      reservedChild id child root ∧ attached = some false ∧ deadline ≤ clock := by
  simp [expires, discard_ends_only_reserved, and_assoc]

theorem expiry_preserves_attached (id child : Nat) (root : Option Nat)
    (deadline : Int) (lower : Option Int) :
    ¬ expires id child root (some true) deadline lower :=
  fun h => attach_prevents_discard id child root h.1

/-- For a prepared fork to succeed a whole database, it must have left
the reservation protocol and it must carry the full parent history. -/
def preparedSuccessor (owners : Nat) (sameParent : Bool) (birth : Option Nat)
    (cut : Nat) (attached whole : Bool) : Prop :=
  directChild owners sameParent birth cut ∧ attached = true ∧ whole = true

theorem a_prepared_successor_is_whole_and_cannot_expire
    {owners cut : Nat} {birth : Option Nat} {sameParent attached whole : Bool}
    (admit : preparedSuccessor owners sameParent birth cut attached whole)
    (id child : Nat) (root : Option Nat) (deadline : Int) (lower : Option Int) :
    whole = true ∧ ¬ expires id child root (some attached) deadline lower := by
  obtain ⟨_, rfl, full⟩ := admit
  exact ⟨full, expiry_preserves_attached id child root deadline lower⟩

/-- A whole branch copies rows. A continuation rebinds ordinary duties
at birth. Neither proves reconstruction of a keyed lane. -/
def handsOff (first head : Nat) (continues ordinary keyed : Bool) : Prop :=
  first = head ∧ keyed = false ∧ (continues = true ∨ ordinary = false)

theorem a_branch_hands_off_exactly_when_empty (first head : Nat) (ordinary keyed : Bool) :
    handsOff first head false ordinary keyed ↔ first = head ∧ keyed = false ∧ ordinary = false := by
  simp [handsOff]

theorem continuation_still_needs_the_birth_and_no_keyed_debt
    (first head : Nat) (ordinary keyed : Bool) :
    handsOff first head true ordinary keyed ↔ first = head ∧ keyed = false := by
  simp [handsOff]

theorem expiry_without_witness_impossible (id child : Nat) (root : Option Nat)
    (attached : Option Bool) (deadline : Int) :
    ¬ expires id child root attached deadline none := by
  simp [expires]

/-- Every consumer uses the same strict terminal deadline, including
a fork from a sealed parent with a stationary ordered clock. -/
def terminalHeld (deadline : Option Int) (now : Int) : Prop :=
  ∃ untilTime, deadline = some untilTime ∧ now < untilTime

theorem terminal_expiry_stable {deadline : Option Int} {now later : Int}
    (ended : ¬ terminalHeld deadline now) (advances : now ≤ later) :
    ¬ terminalHeld deadline later := by
  rintro ⟨d, bound, live⟩
  exact ended ⟨d, bound, Int.lt_of_le_of_lt advances live⟩

def takesTurn (rewind keep : Bool) : Prop := rewind = true ∨ keep = true

def pendingResume (sameContext : Bool) (issued head : Nat) (inRange : Bool) : Prop :=
  sameContext = true ∧ issued ≤ head ∧ inRange = true

def pendingEvidence (position : Option Nat) (inherited terminal restores hasDues : Bool) : Prop :=
  match position with
  | none => inherited = false ∧ terminal = false ∧ restores = false
  | some 0 => inherited = false ∧ hasDues = false
  | some (Nat.succ _) => True

/-- A hidden cut discloses no progress.
An empty cut can carry restore progress but no dues or ancestral writer. -/
theorem pending_evidence_boundaries (inherited terminal restores hasDues : Bool) (pos : Nat) :
    (pendingEvidence none inherited terminal restores hasDues →
      inherited = false ∧ terminal = false ∧ restores = false) ∧
    (pendingEvidence (some 0) inherited terminal restores hasDues →
      inherited = false ∧ hasDues = false) ∧
    pendingEvidence (some 0) false terminal true false ∧
    pendingEvidence (some (pos + 1)) inherited terminal restores hasDues := by
  exact ⟨fun h => h, fun h => h, ⟨rfl, rfl⟩, trivial⟩

def pendingHead (captured current : Nat) (sameTerminal : Bool) : Prop :=
  captured = current ∧ sameTerminal = true

def pendingFire (terminal undone : Bool) : Prop := terminal = false ∧ undone = false

theorem watermark_outlives_preparation {issued prepared later : Nat}
    (valid : pendingResume true issued prepared true) (advanced : prepared < later) :
    pendingResume true issued later true ∧ ¬ pendingHead prepared later true :=
  ⟨⟨rfl, Nat.le_trans valid.2.1 (Nat.le_of_lt advanced), rfl⟩,
   fun current => (Nat.ne_of_lt advanced) current.1⟩

/-- Older marks survive head growth, but a prepared read cannot cross a head or seal change.
Neither rewound nor terminal pages expose a newly due armed slot. -/
theorem pending_page_boundary {issued captured current : Nat} {sameContext inRange sameTerminal : Bool}
    (mark : pendingResume sameContext issued captured inRange)
    (head : pendingHead captured current sameTerminal) (terminal undone : Bool) :
    pendingResume sameContext issued current inRange ∧ sameTerminal = true ∧
      (pendingFire terminal undone → ¬ (terminal = true ∨ undone = true)) := by
  refine ⟨head.1 ▸ mark, head.2, ?_⟩
  rintro ⟨sealed, restored⟩
  simp [sealed, restored]

/-- Selecting the current head consumes a turn only for the birth of a retained copy. -/
theorem stationary_turn {found : Option Nat} {before after : Nat}
    (old : holdsHead found before) (selected : holdsHead found after) (keep : Bool) :
    takesTurn (decide (before ≠ after)) keep ↔ keep = true := by
  unfold holdsHead at old selected
  have same := Option.some.inj (old.symm.trans selected)
  simp [takesTurn, same]

def rosterFits (retired live epoch : Nat) : Prop := retired + live ≤ epoch

def revisionStep (prior epoch next : Nat) : Prop := next = prior + 1 ∧ next ≤ epoch

/-- Every live member has room for one more retirement in its own root revision.
The global roster consumes the same number of births after that retirement. -/
theorem retirement_preserves_roster {prior retired live epoch : Nat}
    (fits : rosterFits retired live epoch) (member : 0 < live) (root : prior ≤ retired) :
    revisionStep prior epoch (prior + 1) ∧ rosterFits (retired + 1) (live - 1) epoch := by
  unfold rosterFits at fits
  unfold revisionStep rosterFits
  omega

#print axioms retirement_preserves_roster

/-- One turn can add at most one member. -/
def birthSlot (born epoch : Nat) (unique : Bool) : Prop :=
  0 < born ∧ born ≤ epoch ∧ unique = true

def observation (born observed epoch : Nat) : Prop :=
  born ≤ observed ∧ observed ≤ epoch

def liveAncestor (sameRoot : Bool) (ancestor born : Nat) (inherited : Bool) : Prop :=
  sameRoot = true ∧ ancestor < born ∧ inherited = true

/-- Every retained observation follows the births of all its live ancestors,
and those births cannot depend on the observed member in return. -/
theorem ancestor_precedes_observation {born epoch observed ancestor : Nat}
    {unique sameRoot inherited : Bool}
    (birth : birthSlot born epoch unique)
    (head : observation born observed epoch)
    (edge : liveAncestor sameRoot ancestor born inherited) :
    0 < observed ∧ ancestor < observed ∧ observed ≤ epoch ∧
      ¬ liveAncestor sameRoot born ancestor inherited := by
  refine ⟨Nat.lt_of_lt_of_le birth.1 head.1, Nat.lt_of_lt_of_le edge.2.1 head.1, head.2, ?_⟩
  exact fun back => Nat.lt_asymm edge.2.1 back.2.1

/-- Visits, examined candidates, member bytes and returned hits have independent allowances. -/
def funded (visits rows bytes limit : Nat) : Prop :=
  0 < visits ∧ 0 < rows ∧ 0 < bytes ∧ 0 < limit

theorem funded_after_caps (visits rows bytes limit visitCap rowCap : Nat) :
    funded (min visits visitCap) (min rows rowCap) bytes limit ↔
      funded visits rows bytes limit ∧ 0 < visitCap ∧ 0 < rowCap := by
  simp only [funded, Nat.lt_min]
  constructor
  · rintro ⟨⟨v, vc⟩, ⟨r, rc⟩, b, l⟩
    exact ⟨⟨v, r, b, l⟩, vc, rc⟩
  · rintro ⟨⟨v, r, b, l⟩, vc, rc⟩
    exact ⟨⟨v, vc⟩, ⟨r, rc⟩, b, l⟩

/-- An exhausted request always carries a continuation, even on a drained roster. -/
def completed (drained : Bool) (visits rows : Nat) : Prop :=
  drained = true ∧ 0 < visits ∧ 0 < rows

theorem completed_after_work (drained : Bool) (visits rows used examined : Nat) :
    completed drained (visits - used) (rows - examined) ↔
      drained = true ∧ used < visits ∧ examined < rows := by
  cases drained <;> simp [completed] <;> omega

/-- The intake is the last birth the scan may visit.
A cursor within a member names a positive birth epoch. -/
def admitted (sameRequest : Bool) (issued revision intake epoch member : Nat) (positioned : Bool) : Prop :=
  sameRequest = true ∧ issued = revision ∧ member ≤ intake ∧ intake ≤ epoch ∧
    (positioned = false ∨ 0 < member)

/-- Later births preserve a cursor at its original intake.
Changing the retirement revision invalidates it even if the named member survives. -/
theorem stable_intake {sameRequest positioned : Bool} {issued revision intake epoch member later next : Nat}
    (valid : admitted sameRequest issued revision intake epoch member positioned)
    (grows : epoch ≤ later) :
    (admitted sameRequest issued next intake later member positioned ↔ next = revision) ∧
    ∀ born, epoch < born → ¬ admitted sameRequest issued next intake later born positioned := by
  obtain ⟨same, rfl, within, taken, position⟩ := valid
  constructor
  · constructor
    · intro resumed
      exact resumed.2.1.symm
    · intro unchanged
      exact ⟨same, unchanged.symm, within, Nat.le_trans taken grows, position⟩
  · intro born after resumed
    exact Nat.not_lt_of_ge (Nat.le_trans resumed.2.2.1 taken) after

/-- A candidate discloses at most one hit. Normalization can only
reduce what the application funded, even if its output budget is larger. -/
def grant (visits rows hits visitCap rowCap hitCap : Nat) : Nat × Nat × Nat :=
  (min visits visitCap, min rows rowCap, min (min rows rowCap) (min hits hitCap))

theorem granted_hits {visits rows hits visitCap rowCap hitCap returned : Nat}
    (admitted : returned ≤ (grant visits rows hits visitCap rowCap hitCap).2.2) :
    returned ≤ rows ∧ returned ≤ rowCap ∧ returned ≤ hits ∧ returned ≤ hitCap := by
  simp only [grant] at admitted
  omega

theorem grant_idempotent (v r h vc rc hc : Nat) :
    let a := grant v r h vc rc hc
    grant a.1 a.2.1 a.2.2 vc rc hc = a := by
  simp only [grant, Prod.mk.injEq]
  omega

#print axioms granted_hits
#print axioms grant_idempotent

def needsLease (active liveParent : Bool) : Prop := active = true ∧ liveParent = true

def retainsCut (floor head cut : Nat) : Prop := floor ≤ cut ∧ cut ≤ head

def inheritedBirth (cut born : Nat) (inherited : Bool) : Prop :=
  born = cut ∧ inherited = true

def birthPosition (parent : Option Nat) : Nat := parent.getD 0

def fullRoster (count : Nat) (sameIds : Bool) : Prop := 0 < count ∧ sameIds = true

def journalRoster (supplied distinct : Nat) (sameIds : Bool) : Prop :=
  supplied = distinct ∧ sameIds = true

def recordNamed (actual expected : Nat) : Prop := actual = expected

def imageConsumed (bytes records : Nat) : Prop := bytes = 0 ∧ records = 0

/-- Neither duplicate inputs nor trailing data can be hidden behind a matching key set. -/
theorem exact_directory {supplied distinct actual expected bytes records : Nat} {sameIds : Bool}
    (roster : journalRoster supplied distinct sameIds) (owner : recordNamed actual expected)
    (done_ : imageConsumed bytes records) :
    sameIds = true ∧ bytes + records = 0 ∧ ¬ journalRoster (supplied + 1) distinct sameIds ∧
      (∀ other, recordNamed actual other → other = expected) ∧
      ¬ imageConsumed (bytes + 1) records ∧ ¬ imageConsumed bytes (records + 1) := by
  unfold recordNamed at owner ⊢
  unfold journalRoster at roster
  unfold imageConsumed at done_
  refine ⟨roster.2, by rw [done_.1, done_.2], ?_, fun _ other => other.symm.trans owner, ?_, ?_⟩
  · simp [journalRoster, roster.1]
  · simp [imageConsumed]
  · simp [imageConsumed]

/-- Every reopened direct lease names a live pair and a retained birth cut.
Shrinking the retained window past that cut prevents rebuilding the lease. -/
theorem reopened_lease {active liveParent inherited : Bool} {floor head cut born later : Nat}
    (live : needsLease active liveParent) (kept : retainsCut floor head cut)
    (child : inheritedBirth cut born inherited) (trim : born < later) :
    active = true ∧ liveParent = true ∧ inherited = true ∧
      birthPosition (some cut) = born ∧ floor ≤ born ∧ born ≤ head ∧ ¬ retainsCut later head cut := by
  obtain ⟨rfl, restore⟩ := child
  exact ⟨live.1, live.2, restore, rfl, kept.1, kept.2, fun bad => Nat.not_le.mpr trim bad.1⟩

theorem full_image_needs_keys {count : Nat} {sameIds : Bool} (opening : fullRoster count sameIds) :
    count ≠ 0 ∧ sameIds = true := ⟨Nat.ne_of_gt opening.1, opening.2⟩

def earlyWitness (fresh present : Bool) : Prop := fresh = false ∧ present = true

theorem fresh_keeps_witness_inside (present : Bool) : ¬ earlyWitness true present := by
  simp [earlyWitness]

def namesMember (held asked : Nat) : Prop := held = asked

def purgeHistory (held asked : Nat) (sameLedger : Bool) : Prop :=
  held = asked ∧ sameLedger = true

theorem collection_names_one_member {held asked other : Nat} {sameLedger : Bool}
    (owner : purgeHistory held asked sameLedger) (otherName : namesMember held other) :
    asked = other ∧ sameLedger = true := ⟨owner.1.symm.trans otherName, owner.2⟩

def progressNeeded (pending : Bool) (targets : Nat) : Prop := pending = true ∨ 0 < targets

def scanPeers (members : Nat) : Prop := 1 < members

def awaitingMember (owners : Option Nat) : Prop := owners ≠ none ∧ owners ≠ some 0

def erasePending (live keys : Bool) : Prop := live = true ∨ keys = true

def latestKeyTarget (prior next : Nat) : Nat := max prior next

def snapshotTarget (issuer : Nat) (target : Option Nat) (published : Bool) : Prop :=
  match target with
  | none => True
  | some position => position = issuer ∧ published = false

theorem publication_discharges_target (issuer : Nat) (target : Option Nat) :
    snapshotTarget issuer target true ↔ target = none := by
  cases target <;> simp [snapshotTarget]

theorem surviving_target_is_local {issuer position told : Nat} {published : Bool}
    (restored : snapshotTarget issuer (some position) published) (kept : told ≤ position) :
    told ≤ issuer ∧ published = false :=
  ⟨restored.1 ▸ kept, restored.2⟩

/-- Collecting past the latest local resolution drops exactly the keys of both resolutions. -/
theorem both_keys_released (prior next told : Nat) :
    latestKeyTarget prior next < told ↔ prior < told ∧ next < told := by
  unfold latestKeyTarget
  omega

theorem live_debt {members owners : Nat} (peer : scanPeers members) (keys : Bool) :
    2 ≤ members ∧ (awaitingMember (some owners) ↔ retainedHistory owners) ∧
      (erasePending (decide (owners ≠ 0)) keys ↔ retainedHistory owners ∨ keys = true) := by
  refine ⟨peer, ?_, ?_⟩
  · simp [awaitingMember, retainedHistory, Nat.pos_iff_ne_zero]
  · simp [erasePending, retainedHistory, Nat.pos_iff_ne_zero]

theorem keys_outlast_settlement (targets : Nat) :
    erasePending false (decide (0 < targets)) ↔ progressNeeded false targets := by
  simp [erasePending, progressNeeded]

def settlementChanged (resolved : Nat) : Prop := resolved ≠ 0

def collectionChanged (before moved retained : Bool) : Prop :=
  before = true ∨ moved = true ∨ retained = false

/-- Releasing the last key is progress at a stationary floor.
Neither an outstanding target nor an earlier settlement may be forgotten. -/
theorem stationary_collection {targets resolved : Nat} (debt : 0 < targets) (retained : Bool) :
    progressNeeded false targets ∧
      (collectionChanged (decide (resolved ≠ 0)) false retained ↔
        settlementChanged resolved ∨ retained = false) := by
  exact ⟨Or.inr debt, by simp [collectionChanged, settlementChanged]⟩

/-- RTDB marks a family turn on the first mutable borrow. Multiple edits
share a single publication. The eventual reply never erases a dirty turn. -/
inductive Access where
  | observe | stationary | decision | directory
  deriving DecidableEq

def needsPublication (accesses : List Access) : Bool :=
  accesses.any fun a => decide (a ≠ .observe)

theorem pure_turn (accesses : List Access) :
    needsPublication accesses = false ↔ ∀ a ∈ accesses, a = .observe := by
  simp [needsPublication]

theorem stationary_survives (before after : List Access) :
    needsPublication (before ++ .stationary :: after) = true := by
  simp [needsPublication]

#print axioms pure_turn
#print axioms stationary_survives

/-- Keep one predecessor of the retained interval for cumulative evidence. -/
def evidenceBaseline (floor : Nat) (predecessor : Option Nat) : Nat :=
  match predecessor with
  | some p => if p < floor then p else floor
  | none => floor

theorem baseline_keeps_latest (floor p query : Nat) (prior : p ≤ floor) (kept : floor ≤ query) :
    evidenceBaseline floor (some p) = p ∧ p ≤ query := by
  simp only [evidenceBaseline]
  split <;> omega

def receiptEvidence (inherits : Bool) (birth head pos : Nat) (expired : Bool) : Prop :=
  0 < pos ∧ pos ≤ head ∧ (inherits = true ∨ birth < pos) ∧ expired = false

theorem receipt_survives_collection (birth head pos floor : Nat) (recorded : 0 < pos)
    (collected : pos < floor) (valid : floor ≤ head) :
    receiptEvidence true birth head pos false :=
  ⟨recorded, by omega, Or.inl rfl, rfl⟩

theorem filtered_excludes_inherited (birth head pos : Nat) (expired : Bool) (prior : pos ≤ birth) :
    ¬ receiptEvidence false birth head pos expired := by
  intro h
  exact Nat.not_lt_of_le prior (h.2.2.1.resolve_left (by decide))

/-- A retained retry key can never authorize a different child.
    The same key index is reconstructed from live births and closed orders. -/
def keyConflict (held : Option Nat) (asked : Nat) : Prop :=
  held ≠ none ∧ held ≠ some asked

theorem retained_key_has_one_child (child asked : Nat) :
    ¬ keyConflict (some child) asked ↔ child = asked := by
  simp [keyConflict]

/-- Retirement drops the selection commitment even when a replay key remains. -/
inductive BirthRecord where
  | prepared (child source cut : Nat) (digest : Option Nat)
  | attached (child source cut : Nat) (digest : Option Nat)
  | retired (child : Nat)

def BirthRecord.attach : BirthRecord → BirthRecord
  | .prepared child source cut digest => .attached child source cut digest
  | other => other

def BirthRecord.binding : BirthRecord → Option (Nat × Nat × Nat × Option Nat)
  | .prepared child source cut digest | .attached child source cut digest =>
    some (child, source, cut, digest)
  | .retired _ => none

def BirthRecord.retire : BirthRecord → BirthRecord
  | .prepared child _ _ _ | .attached child _ _ _ | .retired child => .retired child

theorem attach_preserves_commitment (b : BirthRecord) :
    b.attach.binding = b.binding := by cases b <;> rfl

theorem retirement_cannot_authorize (b : BirthRecord) :
    b.retire.attach = b.retire ∧ b.retire.binding = none := by
  cases b <;> exact ⟨rfl, rfl⟩

/-- Times are the deadlines already converted to the native clock domain.
An absent deadline or lower bound supplies no expiry evidence. -/
def lapsed (deadline lower : Option Int) : Prop :=
  ∃ d t, deadline = some d ∧ lower = some t ∧ d ≤ t

def mayAttach (retry reservation : Option Int) (lower : Int) : Prop :=
  ¬ lapsed retry (some lower) ∧ ¬ lapsed reservation (some lower)

theorem no_expiry_without_time (deadline : Option Int) : ¬ lapsed deadline none := by
  simp [lapsed]

theorem reservation_ends_at_deadline (deadline : Int) (retry : Option Int) :
    ¬ mayAttach retry (some deadline) deadline :=
  fun h => h.2 ⟨deadline, deadline, rfl, rfl, Int.le_refl _⟩

theorem late_preparation (retry reservation now : Int) (closed : retry ≤ now)
    (held : now < reservation) :
    ¬ mayAttach (some retry) (some reservation) now ∧ ¬ lapsed (some reservation) (some now) := by
  refine ⟨fun h => h.1 ⟨retry, now, rfl, rfl, closed⟩, ?_⟩
  simp [lapsed, Int.not_le.mpr held]

/-- A family authenticates its writer discipline on recovery.
A registered order borrows the live register under the embedding's exclusive turn. -/
inductive WriterMode where
  | standalone
  | registered
  deriving DecidableEq

inductive SealLoan where
  | standalone
  | registered (member epoch : Nat) (suspended : Bool)

/-- Apply this predicate to the parent of a split and both members of succession. -/
def permitsSeal (stored opened : WriterMode) (member epoch : Nat) (loan : SealLoan) : Prop :=
  stored = opened ∧ match loan with
    | .standalone => opened = .standalone
    | .registered owner standing held =>
      opened = .registered ∧ owner = member ∧ standing = epoch ∧ held = false

theorem registered_seal_requires_live_writer
    (opened : WriterMode) (member epoch : Nat) (loan : SealLoan) :
    permitsSeal .registered opened member epoch loan ↔
      opened = .registered ∧ loan = .registered member epoch false := by
  cases opened <;> cases loan <;> simp [permitsSeal]

/-- The order and the actual loan must agree. Witness equality is the
embedding's comparison of the whole custody decision with the held receipt.
The epoch bound matters only when a marker will be issued. -/
def managedRestore (member epoch limit : Nat) (loan : SealLoan)
    (held : Option Nat) (permission : Nat) (rewind : Bool) (after : SealLoan) : Prop :=
  loan = .registered member epoch true ∧ held = some permission ∧
  match rewind with
  | false => after = loan
  | true => epoch < limit ∧ after = .registered member (epoch + 1) false

theorem managed_rewind_excludes_old_writer
    {member epoch limit permission : Nat} {loan after : SealLoan} {held : Option Nat}
    (ordered : managedRestore member epoch limit loan held permission true after) :
    held = some permission ∧ epoch < limit ∧
    ¬ permitsSeal .registered .registered member epoch loan ∧
    ¬ permitsSeal .registered .registered member epoch after ∧
    permitsSeal .registered .registered member (epoch + 1) after := by
  obtain ⟨rfl, fence, room, rfl⟩ := ordered
  exact ⟨fence, room, by simp [permitsSeal], by simp [permitsSeal], by simp [permitsSeal]⟩

theorem managed_copy_preserves_stop
    (member epoch permission : Nat) (after : SealLoan) :
    managedRestore member epoch epoch (.registered member epoch true)
      (some permission) permission false after ↔
      takesTurn false true ∧ after = .registered member epoch true := by
  simp [managedRestore, takesTurn]

/-- A read of the target itself has to reach the held position. A read of
its owner's different database has no comparable position. Parent retirement
and a custody exemption have independent evidence and are outside this case. -/
def registeredReadDrop (member epoch : Nat) (loan : SealLoan)
    (held stated : Option Nat) (read : Option Nat) : Prop :=
  loan = .registered member epoch true ∧
  ∃ fence, held = some fence ∧ stated = some fence ∧ ∀ atRead, read = some atRead → fence ≤ atRead

theorem managed_read_drop_rejects_stale_evidence
    {member epoch fence named through : Nat} {loan : SealLoan}
    (stale : named ≠ fence ∨ through < fence) :
    ¬ registeredReadDrop member epoch loan (some fence) (some named) (some through) := by
  rintro ⟨_, atFence, actual, told, reached⟩
  have observed := reached through rfl
  have same := Option.some.inj actual
  have matchesFence := Option.some.inj told
  omega

theorem resume_invalidates_prior_split
    (opened : WriterMode) (member epoch : Nat) (held : Bool) :
    ¬ permitsSeal .registered opened member epoch (.registered member (epoch + 1) held) := by
  rw [registered_seal_requires_live_writer]
  simp

/-- The state here is the authenticated discipline, excluding any live lease.
An unclaimed independent root can join either directory. A WAL can only
open a root of the corresponding kind and cannot confer a directory lease. -/
inductive WriterHistory (source : Option WriterMode) : Option WriterMode → Prop where
  | start : WriterHistory source source
  | copy {mode} : WriterHistory source mode → WriterHistory source mode
  | bind {mode} (chosen : WriterMode) : WriterHistory source mode →
      (mode = none ∨ mode = some chosen) → WriterHistory source (some chosen)
  | journal {mode} (installation : Bool) : WriterHistory source mode →
      (installation = true ↔ mode = some .registered) → WriterHistory source mode

theorem bound_history_preserves_mode (stored : WriterMode) {result : Option WriterMode}
    (path : WriterHistory (some stored) result) : result = some stored := by
  induction path with
  | start => rfl
  | copy _ ih => exact ih
  | bind chosen _ allowed ih =>
      rw [ih] at allowed
      exact (allowed.resolve_left (by simp)).symm
  | journal _ _ _ ih => exact ih

theorem registered_recovery_requires_live_writer
    {mode : WriterMode} (path : WriterHistory (some .registered) (some mode))
    (opened : WriterMode) (member epoch : Nat) (loan : SealLoan) :
    permitsSeal mode opened member epoch loan ↔
      opened = .registered ∧ loan = .registered member epoch false := by
  have same : mode = .registered := Option.some.inj (bound_history_preserves_mode _ path)
  rw [same, registered_seal_requires_live_writer]

namespace Registered

/-- Only the image is persistent. Commitment denotes the exact Standing
identity, including the suspension receipt or the identity of a resume. -/
structure Image where
  member : Nat
  epoch : Nat
  held : Bool
  commitment : Nat
  deriving DecidableEq

/-- Lease and version are abstract identities for a live membership and
one register installation. They are never decoded from an image. -/
structure Link where
  lease : Nat
  version : Nat
  image : Image
  deriving DecidableEq

structure Member where
  saved : Image
  live : Option Link
  deriving DecidableEq

def reopen (saved : Image) : Member := ⟨saved, none⟩

def bind (m : Member) (candidate : Link) : Option Member :=
  if m.live = none ∧ m.saved = candidate.image then
    some ⟨m.saved, some candidate⟩
  else none

theorem rebind_exact (saved : Image) (link : Link) :
    bind (reopen saved) link = some ⟨saved, some link⟩ ↔ saved = link.image := by
  by_cases same : saved = link.image <;> simp [bind, reopen, same]

theorem single_registration (saved : Image) (first second : Link) :
    bind ⟨saved, some first⟩ second = none := by
  simp [bind]

/-- Supply the member and epoch from the order independently of the link. -/
structure Demand where
  member : Nat
  epoch : Nat
  deriving DecidableEq

def current (m : Member) (d : Demand) (link : Link) : Prop :=
  m.live = some link ∧ m.saved = link.image ∧
  m.saved.member = d.member ∧ m.saved.epoch = d.epoch

def fresh (m : Member) (d : Demand) (link : Link) : Prop :=
  current m d link ∧ m.saved.held = false

theorem no_link_after_reopen (saved : Image) (d : Demand) (link : Link) :
    ¬ current (reopen saved) d link := by
  simp [current, reopen]

theorem rebind_excludes_original (old next : Link) (d : Demand)
    (changed : old.lease ≠ next.lease ∨ old.version ≠ next.version) :
    ¬ current ⟨next.image, some next⟩ d old := by
  intro valid
  have same : next = old := Option.some.inj valid.1
  subst next
  simp at changed

theorem copied_suspension_stays_closed (saved : Image) (link : Link) (d : Demand)
    (held : saved.held = true) :
    ¬ fresh ⟨saved, some link⟩ d link := by
  simp [fresh, held]

/-- The first stamp has no host receipt. Reopening an existing member
cannot reset it to that stamp, even if the old and new epochs agree. -/
def first (member : Nat) : Image := ⟨member, 1, false, 0⟩

theorem first_binding (member : Nat) (candidate : Link) :
    bind (reopen (first member)) candidate = some ⟨first member, some candidate⟩ ↔
      candidate.image = ⟨member, 1, false, 0⟩ := by
  exact (rebind_exact (first member) candidate).trans eq_comm

/-- A suspension preserves the epoch. Resume and rewind spend one.
A head copy does not replace the register. -/
def changes (old next : Image) : Bool :=
  if old.held then
    decide (next.held = false ∧ old.epoch < 2 ^ 64 - 1 ∧ next.epoch = old.epoch + 1)
  else
    decide (next.held = true ∧ next.epoch = old.epoch)

def replace (m : Member) (old next : Link) : Option Member :=
  if m.live = some old ∧ m.saved = old.image ∧ next.lease = old.lease ∧
      next.image.member = old.image.member ∧ changes old.image next.image = true ∧
      next.version ≠ old.version then
    some ⟨next.image, some next⟩
  else none

theorem publication_invalidates_prior_link {m out : Member} {old next : Link}
    (issued : replace m old next = some out) (d : Demand) :
    out.saved = next.image ∧ ¬ current out d old := by
  unfold replace at issued
  split at issued
  · rename_i h
    have same := Option.some.inj issued
    subst out
    exact ⟨rfl, rebind_excludes_original old next d (Or.inr (Ne.symm h.2.2.2.2.2))⟩
  · contradiction

theorem release_consumes_epoch {m out : Member} {old next : Link}
    (issued : replace m old next = some out) (held : old.image.held = true) :
    out.saved.held = false ∧ old.image.epoch < 2 ^ 64 - 1 ∧
      out.saved.epoch = old.image.epoch + 1 := by
  unfold replace at issued
  split at issued
  · rename_i h
    have same := Option.some.inj issued
    subst out
    simpa [changes, held] using h.2.2.2.2.1
  · contradiction

/-- The engine supplies the opened head. An absent time differs from every
present time, even at the same position. -/
structure NativeHead where
  database : Nat
  position : Nat
  time : Option Int
  deriving DecidableEq

structure Opening where
  register : Member
  published : Bool
  terminal : Bool
  head : NativeHead

def orderedReplace (opened : Opening) (requested : NativeHead) (old next : Link) : Option Member :=
  if opened.published = true ∧ opened.terminal = false ∧
      old.image.member = opened.head.database ∧ opened.head = requested then
    replace opened.register old next
  else none

theorem ordered_release_exact {opened : Opening} {requested : NativeHead}
    {old next : Link} {out : Member}
    (issued : orderedReplace opened requested old next = some out)
    (held : old.image.held = true) :
    opened.published = true ∧ opened.terminal = false ∧ old.image.member = opened.head.database ∧
      opened.head = requested ∧ out.saved.held = false ∧ old.image.epoch < 2 ^ 64 - 1 ∧
      out.saved.epoch = old.image.epoch + 1 := by
  unfold orderedReplace at issued
  split at issued
  · rename_i h
    exact ⟨h.1, h.2.1, h.2.2.1, h.2.2.2, release_consumes_epoch issued held⟩
  · contradiction

theorem moved_head_rejected {opened : Opening} {requested : NativeHead}
    (moved : opened.head ≠ requested) (old next : Link) :
    orderedReplace opened requested old next = none := by
  simp [orderedReplace, moved]

theorem suspension_blocks_all {m out : Member} {old next : Link}
    (issued : replace m old next = some out) (active : old.image.held = false) :
    out.saved.epoch = old.image.epoch ∧ ∀ d l, ¬ fresh out d l := by
  unfold replace at issued
  split at issued
  · rename_i h
    have same := Option.some.inj issued
    subst out
    have step : next.image.held = true ∧ next.image.epoch = old.image.epoch := by
      simpa [changes, active] using h.2.2.2.2.1
    exact ⟨step.2, fun _ _ => by simp [fresh, step.1]⟩
  · contradiction

/-- A caller cannot supply a shorter list for a two-party operation.
This describes fresh authority only. Replay and inherited settlement
carry no fresh order. Restore and disposal have separate fence rules. -/
inductive Order where
  | submit (writer : Demand)
  | control (writer : Demand)
  | reserve (parent : Demand)
  | split (parent : Demand)
  | succeed (parent child : Demand)

def required : Order → List Demand
  | .submit w | .control w | .reserve w | .split w => [w]
  | .succeed p c => [p, c]

abbrev Directory := Nat → Option Member
abbrev Loans := Nat → Option Link

def borrow (dir : Directory) (links : Loans) (d : Demand) : Prop :=
  ∃ m l, dir d.member = some m ∧ links d.member = some l ∧ fresh m d l

def admits (dir : Directory) (links : Loans) (order : Order) : Prop :=
  ∀ d ∈ required order, borrow dir links d

theorem succession_borrows_both (dir : Directory) (links : Loans) (parent child : Demand) :
    admits dir links (.succeed parent child) ↔
      borrow dir links parent ∧ borrow dir links child := by
  simp [admits, required]

theorem member_exact {dir : Directory} {links : Loans} {order : Order}
    (ok : admits dir links order) {d : Demand} (needed : d ∈ required order) :
    ∃ m l, dir d.member = some m ∧ links d.member = some l ∧
      m.live = some l ∧ m.saved = l.image ∧ l.image.member = d.member ∧
      l.image.epoch = d.epoch ∧ l.image.held = false := by
  obtain ⟨m, l, found, lent, ⟨bound, same, owner, epoch⟩, active⟩ := ok d needed
  rw [same] at owner epoch active
  exact ⟨m, l, found, lent, bound, same, owner, epoch, active⟩

theorem supplies_seal {dir : Directory} {links : Loans} {order : Order}
    (ok : admits dir links order) {d : Demand} (needed : d ∈ required order) :
    ∃ l, links d.member = some l ∧ permitsSeal .registered .registered d.member d.epoch
      (.registered l.image.member l.image.epoch l.image.held) := by
  obtain ⟨_, l, _, lent, _, _, owner, epoch, active⟩ := member_exact ok needed
  exact ⟨l, lent, by simp [permitsSeal, owner, epoch, active]⟩

end Registered

end RTDB.Read.FamilyIntake
