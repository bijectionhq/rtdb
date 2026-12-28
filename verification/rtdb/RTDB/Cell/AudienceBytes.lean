import RTDB.Transaction.DecisionEncoding

set_option autoImplicit false
set_option warningAsError true

/-!
# The bytes of an audience

A birth signs a digest of whom its database admits. `RTDB.Cell.FixedAudience` takes that digest as a function of the
access. This module writes the bytes that are hashed, and proves that two audiences never share them (`audience_binds`).
An opener that compares the signed digest with the digest of the audience it expects therefore learns the audience,
unless SHA-256 collides on the two (`digest_binds`).

Production correspondence: `domain/src/birth_terms/audience/layout.rs` and, for an identity, `domain/src/tenant/layout.rs`. The Verus area `reply_inputs` proves that `digest`
hashes exactly these bytes under its domain, and the link area `decision_encoding` equates the layouts. The birth signs that
digest under a salt (`under_salt`), so that its reader can test no guess of the audience. That is not proved: it needs that
SHA-256 hides its input behind 32 random bytes.
-/

namespace RTDB.Cell.AudienceBytes

open RTDB.Core.Values (Byte)
open RTDB.Transaction.DecisionEncoding

/-- `TenantSelector`, by the bytes of its fields. -/
inductive Identity where
  /-- Realm, subject and incarnation. -/
  | account (fields : List Byte × List Byte × List Byte)
  /-- Issuer and subject. -/
  | oidc (fields : List Byte × List Byte)
  /-- Cell and key digest. -/
  | key (fields : List Byte × List Byte)

abbrev account := framed.pair (framed.pair (fixed 16))
abbrev oidc := framed.pair framed
abbrev key := framed.pair (fixed 32)

def Identity.enc : Identity → List Byte
  | .account fields => 0 :: AudienceBytes.account.enc fields
  | .oidc fields => 1 :: AudienceBytes.oidc.enc fields
  | .key fields => 2 :: AudienceBytes.key.enc fields

def Identity.ok : Identity → Prop
  | .account fields => AudienceBytes.account.ok fields
  | .oidc fields => AudienceBytes.oidc.ok fields
  | .key fields => AudienceBytes.key.ok fields

/-- One tag before two strings is one string of the same case, and another tag is another string. -/
theorem tagged {α : Type} (f : Code α) (t : Byte) {a b : α} {x y : List Byte} (ha : f.ok a) (hb : f.ok b)
    (h : t :: (f.enc a ++ x) = t :: (f.enc b ++ y)) : a = b ∧ x = y :=
  f.sep a b x y ha hb (List.cons.inj h).2

theorem parted {t u : Byte} {a b : List Byte} (distinct : t ≠ u) (h : t :: a = u :: b) : False :=
  distinct (List.cons.inj h).1

theorem Identity.sep : ∀ (a b : Identity) (x y : List Byte), a.ok → b.ok → a.enc ++ x = b.enc ++ y → a = b ∧ x = y
  | .account a, .account b, x, y, ha, hb, h =>
    have parts := tagged (x := x) (y := y) AudienceBytes.account 0 ha hb h
    ⟨congrArg Identity.account parts.1, parts.2⟩
  | .oidc a, .oidc b, x, y, ha, hb, h =>
    have parts := tagged (x := x) (y := y) AudienceBytes.oidc 1 ha hb h
    ⟨congrArg Identity.oidc parts.1, parts.2⟩
  | .key a, .key b, x, y, ha, hb, h =>
    have parts := tagged (x := x) (y := y) AudienceBytes.key 2 ha hb h
    ⟨congrArg Identity.key parts.1, parts.2⟩
  | .account a, .oidc b, x, y, _, _, h => (parted (t := 0) (u := 1) (a := AudienceBytes.account.enc a ++ x)
      (b := AudienceBytes.oidc.enc b ++ y) (by decide) h).elim
  | .account a, .key b, x, y, _, _, h => (parted (t := 0) (u := 2) (a := AudienceBytes.account.enc a ++ x)
      (b := AudienceBytes.key.enc b ++ y) (by decide) h).elim
  | .oidc a, .account b, x, y, _, _, h => (parted (t := 1) (u := 0) (a := AudienceBytes.oidc.enc a ++ x)
      (b := AudienceBytes.account.enc b ++ y) (by decide) h).elim
  | .oidc a, .key b, x, y, _, _, h => (parted (t := 1) (u := 2) (a := AudienceBytes.oidc.enc a ++ x)
      (b := AudienceBytes.key.enc b ++ y) (by decide) h).elim
  | .key a, .account b, x, y, _, _, h => (parted (t := 2) (u := 0) (a := AudienceBytes.key.enc a ++ x)
      (b := AudienceBytes.account.enc b ++ y) (by decide) h).elim
  | .key a, .oidc b, x, y, _, _, h => (parted (t := 2) (u := 1) (a := AudienceBytes.key.enc a ++ x)
      (b := AudienceBytes.oidc.enc b ++ y) (by decide) h).elim

def identity : Code Identity := ⟨Identity.enc, Identity.ok, Identity.sep⟩

/-- An identity and the byte of its rights: bit 0 grants Erase and bit 1 grants Export. -/
abbrev ceiling := identity.pair (fixed 1)

/-- `Audience`: nobody, everybody, or the listed identities with their explicit ceilings. -/
inductive Audience where
  | closed
  | everyone
  | only (members : List Identity × List (Identity × List Byte))

def Audience.enc : Audience → List Byte
  | .closed => [0]
  | .everyone => [1]
  | .only members => 2 :: (identity.many.pair ceiling.many).enc members

def Audience.ok : Audience → Prop
  | .only members => (identity.many.pair ceiling.many).ok members
  | _ => True

/-- Two audiences with one encoding are one audience, explicit ceilings included. -/
theorem audience_binds : ∀ {a b : Audience}, a.ok → b.ok → a.enc = b.enc → a = b
  | .closed, .closed, _, _, _ => rfl
  | .everyone, .everyone, _, _, _ => rfl
  | .only a, .only b, ha, hb, h =>
    congrArg Audience.only (Code.binds (identity.many.pair ceiling.many) ha hb (List.cons.inj h).2)
  | .closed, .everyone, _, _, h => (parted (t := 0) (u := 1) (a := []) (b := []) (by decide) h).elim
  | .everyone, .closed, _, _, h => (parted (t := 1) (u := 0) (a := []) (b := []) (by decide) h).elim
  | .closed, .only b, _, _, h =>
    (parted (t := 0) (u := 2) (a := []) (b := (identity.many.pair ceiling.many).enc b) (by decide) h).elim
  | .everyone, .only b, _, _, h =>
    (parted (t := 1) (u := 2) (a := []) (b := (identity.many.pair ceiling.many).enc b) (by decide) h).elim
  | .only a, .closed, _, _, h =>
    (parted (t := 2) (u := 0) (a := (identity.many.pair ceiling.many).enc a) (b := []) (by decide) h).elim
  | .only a, .everyone, _, _, h =>
    (parted (t := 2) (u := 1) (a := (identity.many.pair ceiling.many).enc a) (b := []) (by decide) h).elim

/-- An opener whose expected audience has the signed digest knows the audience, unless the hash collides on the two
strings that were hashed. -/
theorem digest_binds {D : Type} (hash : List Byte → D) (domain : List Byte) {signed expected : Audience}
    (hs : signed.ok) (he : expected.ok)
    (free : hash (domain ++ signed.enc) = hash (domain ++ expected.enc) → domain ++ signed.enc = domain ++ expected.enc)
    (same : hash (domain ++ signed.enc) = hash (domain ++ expected.enc)) : signed = expected :=
  audience_binds hs he (List.append_cancel_left (free same))

/-- What a birth signs of its audience: the digest above, after a salt of 32 bytes. -/
def salted (salt hidden : List Byte) : List Byte := salt ++ hidden

/-- **An opener that is told the salt still learns the audience.** `shown` is the salt of the reply, and it can be false: the
strings agree only where both the salt and the digest do. -/
theorem salted_binds {salt shown signed expected : List Byte} (hs : salt.length = 32) (ht : shown.length = 32)
    (same : salted salt signed = salted shown expected) : salt = shown ∧ signed = expected :=
  List.append_inj same (hs.trans ht.symm)

end RTDB.Cell.AudienceBytes
