import Std

namespace RTDB.Erase.Keys

inductive KeyState where
  | absent | live | destroyed
  deriving DecidableEq

inductive CreateKey where
  | provision | alreadyLive | refuseDestroyed
  deriving DecidableEq

inductive DestroyKey where
  | writeTombstone | alreadyDestroyed
  deriving DecidableEq

def create : KeyState → CreateKey
  | .absent => .provision
  | .live => .alreadyLive
  | .destroyed => .refuseDestroyed

def destroy : KeyState → DestroyKey
  | .absent | .live => .writeTombstone
  | .destroyed => .alreadyDestroyed

def decode_state (tag : Nat) : KeyState :=
  match tag with
  | 0 => .absent
  | 1 => .live
  | _ => .destroyed

def creation_tag (tag : Nat) : Nat :=
  match create (decode_state tag) with
  | .provision => 0
  | .alreadyLive => 1
  | .refuseDestroyed => 2

def destruction_tag (tag : Nat) : Nat :=
  match destroy (decode_state tag) with
  | .writeTombstone => 0
  | .alreadyDestroyed => 1

def context_suffix (domain : UInt8) (bytes : List UInt8) : List UInt8 := domain :: bytes

def applyCreate (before : KeyState) : KeyState :=
  match create before with
  | .provision => .live
  | .alreadyLive | .refuseDestroyed => before

def applyDestroy (before : KeyState) : KeyState :=
  match destroy before with
  | .writeTombstone => .destroyed
  | .alreadyDestroyed => before

inductive Op where
  | create | destroy

def step (op : Op) (state : KeyState) : KeyState :=
  match op with
  | .create => applyCreate state
  | .destroy => applyDestroy state

theorem step_fn_sound (op : Op) (state : KeyState) :
    (step op state = .live ↔ op = .create ∧ state ≠ .destroyed) ∧
    (step op state = .destroyed ↔ op = .destroy ∨ state = .destroyed) := by
  cases op <;> cases state <;> simp [step, applyCreate, applyDestroy, create, destroy]

theorem key_never_recreated (operations : List Op) :
    operations.foldl (fun state op => step op state) .destroyed = .destroyed := by
  induction operations with
  | nil => rfl
  | cons op tail ih =>
      have closed := (step_fn_sound op .destroyed).2.mpr (Or.inr rfl)
      simpa only [List.foldl_cons, closed] using ih

theorem pending_create_cannot_reopen_destroyed_slot :
    destroy .absent = .writeTombstone ∧
    create (applyDestroy .absent) = .refuseDestroyed := by
  exact ⟨rfl, rfl⟩

theorem destroyed_mirrors_reject_delayed_creation
    (primary secondary : KeyState) (primaryWrites secondaryWrites : List Op) :
    primaryWrites.foldl (fun state op => step op state) (applyDestroy primary) = .destroyed ∧
    secondaryWrites.foldl (fun state op => step op state) (applyDestroy secondary) = .destroyed := by
  have destroyed (state : KeyState) : applyDestroy state = .destroyed := by
    cases state <;> rfl
  simpa only [destroyed] using
    And.intro (key_never_recreated primaryWrites) (key_never_recreated secondaryWrites)

end RTDB.Erase.Keys
