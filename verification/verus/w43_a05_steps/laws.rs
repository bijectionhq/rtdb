//! Writing and reading an Arrow extension preserve both its type and its exact spelling.

use crate::extension_type::ExtensionType;
use crate::extension_w43_step::{canonical, recognized};
use vstd::prelude::*;

verus! {

proof fn every_type_round_trips(kind: ExtensionType)
    ensures recognized(canonical(kind)) == Some(kind),
{
    reveal_strlit("arrow.uuid");
    reveal_strlit("rtdb.keyword");
    reveal_strlit("rtdb.uri");
    reveal_strlit("rtdb.oid");
    reveal_strlit("rtdb.regclass");
    reveal_strlit("rtdb.regproc");
    reveal_strlit("rtdb.set");
    reveal_strlit("rtdb.tstz-range");
    reveal_strlit("rtdb.interval");
    assert("arrow.uuid"@[5] == '.');
    assert("rtdb.keyword"@[5] == 'k');
    assert("rtdb.uri"@[5] == 'u');
    assert("rtdb.oid"@[5] == 'o');
    assert("rtdb.regclass"@[5] == 'r');
    assert("rtdb.regproc"@[5] == 'r');
    assert("rtdb.regclass"@[8] == 'c');
    assert("rtdb.regproc"@[8] == 'p');
    assert("rtdb.set"@[5] == 's');
    assert("rtdb.tstz-range"@[5] == 't');
    assert("rtdb.interval"@[5] == 'i');
}

proof fn every_accepted_name_is_canonical(name: Seq<char>, kind: ExtensionType)
    requires recognized(name) == Some(kind),
    ensures canonical(kind) == name,
{
}

}
