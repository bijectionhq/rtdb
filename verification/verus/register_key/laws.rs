// No key lies in two families.
use crate::key_step::*;
use vstd::prelude::*;

verus! {

/// What a family writes behind the scope: its class, its owner and its name, each after a slash.
pub open spec fn behind(class: Seq<u8>, owner: Seq<u8>, name: Seq<u8>) -> Seq<u8> {
    seq![47u8] + class + seq![47u8] + owner + seq![47u8] + name
}

proof fn a_word_has_no_slash(word: Seq<u8>)
    requires plain(word),
    ensures forall|i: int| 0 <= i < word.len() ==> #[trigger] word[i] != 47,
{
    assert forall|i: int| 0 <= i < word.len() implies #[trigger] word[i] != 47 by { assert(word_byte(word[i])); }
}

/// Where the slashes of [`behind`] stand, and where they don't.
proof fn slashes(class: Seq<u8>, owner: Seq<u8>, name: Seq<u8>)
    requires plain(class), plain(owner), plain(name),
    ensures ({
        let text = behind(class, owner, name);
        let second = 1 + class.len() as int;
        let third = second + 1 + owner.len() as int;
        &&& text.len() == third + 1 + name.len()
        &&& text[0] == 47 && text[second] == 47 && text[third] == 47
        &&& forall|i: int| 0 < i < second ==> #[trigger] text[i] != 47
        &&& forall|i: int| second < i < third ==> #[trigger] text[i] != 47
        &&& forall|i: int| third < i < text.len() ==> #[trigger] text[i] != 47
        &&& text.subrange(1, second) == class
        &&& text.subrange(second + 1, third) == owner
        &&& text.subrange(third + 1, text.len() as int) == name
    }),
{
    a_word_has_no_slash(class);
    a_word_has_no_slash(owner);
    a_word_has_no_slash(name);
    let text = behind(class, owner, name);
    let second = 1 + class.len() as int;
    let third = second + 1 + owner.len() as int;
    assert forall|i: int| 0 < i < second implies #[trigger] text[i] != 47 by { assert(text[i] == class[i - 1]); }
    assert forall|i: int| second < i < third implies #[trigger] text[i] != 47 by { assert(text[i] == owner[i - second - 1]); }
    assert forall|i: int| third < i < text.len() implies #[trigger] text[i] != 47 by { assert(text[i] == name[i - third - 1]); }
    assert(text.subrange(1, second) =~= class);
    assert(text.subrange(second + 1, third) =~= owner);
    assert(text.subrange(third + 1, text.len() as int) =~= name);
}

/// REGISTER-KEY-1: a key that lies in two families of one scope kind lies in one, so a record is deleted only by the family
/// that owns it.
proof fn a_key_has_one_family(
    key: Seq<u8>, before: Seq<u8>, end: int, other_end: int,
    class: Seq<u8>, owner: Seq<u8>, name: Seq<u8>, other_class: Seq<u8>, other_owner: Seq<u8>, other_name: Seq<u8>,
)
    requires
        plain(class), plain(owner), plain(name), plain(other_class), plain(other_owner), plain(other_name),
        lies_in(key, before, end, behind(class, owner, name)),
        lies_in(key, before, other_end, behind(other_class, other_owner, other_name)),
    ensures end == other_end, class == other_class, owner == other_owner, name == other_name,
{
    if end < other_end { assert(key[end] != 47); }
    if other_end < end { assert(key[other_end] != 47); }
    slashes(class, owner, name);
    slashes(other_class, other_owner, other_name);
    let a = behind(class, owner, name);
    let b = behind(other_class, other_owner, other_name);
    assert forall|i: int| 0 <= i < a.len() && i < b.len() implies #[trigger] a[i] == b[i] by {
        assert(key[end + i] == a[i]);
        assert(key[end + i] == b[i]);
    }
    let a2 = 1 + class.len() as int;
    let b2 = 1 + other_class.len() as int;
    if a2 < b2 { assert(a[a2] == b[a2]); }
    if b2 < a2 { assert(a[b2] == b[b2]); }
    assert(a2 == b2);
    let a3 = a2 + 1 + owner.len() as int;
    let b3 = b2 + 1 + other_owner.len() as int;
    if a3 < b3 { assert(a[a3] == b[a3]); }
    if b3 < a3 { assert(a[b3] == b[b3]); }
    assert(a3 == b3);
    if a.len() < b.len() {
        assert(key[end + a.len()] == b[a.len() as int]);
        assert(b[a.len() as int] != 47);
    }
    if b.len() < a.len() {
        assert(key[end + b.len()] == a[b.len() as int]);
        assert(a[b.len() as int] != 47);
    }
    assert(a.len() == b.len());
    assert(a =~= b);
}

/// REGISTER-KEY-2: a key of another family of the scope kind is refused, however long its own words are.
fn a_key_of_another_family_is_refused(
    key: &[u8], before: &[u8], after: &[u8], Ghost(end): Ghost<int>,
    Ghost(class): Ghost<Seq<u8>>, Ghost(owner): Ghost<Seq<u8>>, Ghost(name): Ghost<Seq<u8>>,
    Ghost(other_class): Ghost<Seq<u8>>, Ghost(other_owner): Ghost<Seq<u8>>, Ghost(other_name): Ghost<Seq<u8>>,
)
    requires
        plain(class), plain(owner), plain(name), plain(other_class), plain(other_owner), plain(other_name),
        after@ == behind(class, owner, name),
        lies_in(key@, before@, end, behind(other_class, other_owner, other_name)),
        class != other_class || owner != other_owner || name != other_name,
{
    let found = scope_end(key, before, after);
    proof {
        if let Some(at) = found {
            a_key_has_one_family(key@, before@, at as int, end, class, owner, name, other_class, other_owner, other_name);
        }
    }
    assert(found is None);
}

/// REGISTER-KEY-3: a plain word holds no slash, and a key that fits is neither empty nor longer than a store takes.
fn a_word_cannot_reach_another_family(word: &[u8], length: usize) {
    let taken = is_plain(word);
    let fitting = fits(length);
    proof { if taken { a_word_has_no_slash(word@); } }
    assert(taken ==> forall|i: int| 0 <= i < word@.len() ==> #[trigger] word@[i] != 47);
    assert(fitting ==> 0 < length <= 1024);
}

/// REGISTER-KEY-4: cursors never stall or accept empty continuations, proper prefixes strictly extend their root,
/// and removable roots require a trailing slash outside `rtdb/`.
fn key_guards_enforce_progress_and_root_boundaries(
    left: &[u8], right: &[u8], previous: Option<&[u8]>, next: &[u8], key: &[u8], prefix: &[u8], directory: &[u8],
) {
    let same = same_bytes(left, right);
    assert(same <==> left@ == right@);
    let adv = continuation_advances(previous, next);
    assert(adv ==> next@.len() > 0);
    if let Some(prev) = previous {
        assert(adv ==> prev@ != next@);
    }
    let under = has_proper_prefix(key, prefix);
    assert(under ==> prefix@.len() < key@.len() && stands_at(key@, 0, prefix@));
    let slashed = has_trailing_slash(directory);
    assert(slashed ==> directory@.len() > 0 && directory@[directory@.len() - 1] == 47);
    let reserved = is_reserved_rtdb_root(directory);
    assert(reserved ==> directory@.len() >= 5 && directory@[4] == 47);
}

}
