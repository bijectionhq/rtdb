//! What was written reads back, so no two sections share their bytes.

use vstd::prelude::*;

use crate::{
    fields::one_form,
    newest::DecidedThrough,
    plain::{HistoryFloorRaised, HistoryPinRequestRefused, HistoryWindow, Punctured, RootCovered},
    record::IndexRows,
};

verus! {

fn refused(section: HistoryPinRequestRefused) {
    let bytes = section.payload();
    let read = HistoryPinRequestRefused::read_payload(bytes.as_slice());
    proof {
        if let Ok(held) = read { one_form((held.request, 0u64, 0u64), (section.request, 0u64, 0u64)); }
    }
    assert(read matches Ok(held) && held == section);
}

fn window(section: HistoryWindow) {
    let bytes = section.payload();
    let read = HistoryWindow::read_payload(bytes.as_slice());
    proof {
        if let Ok(held) = read { one_form((held.micros, 0u64, 0u64), (section.micros, 0u64, 0u64)); }
    }
    assert(read matches Ok(held) && held == section);
}

fn floor(section: HistoryFloorRaised) {
    let bytes = section.payload();
    let read = HistoryFloorRaised::read_payload(bytes.as_slice());
    proof {
        if let Ok(held) = read { one_form((held.position.0, held.time, 0u64), (section.position.0, section.time, 0u64)); }
    }
    assert(read matches Ok(held) && held == section);
}

fn punctured(section: Punctured) {
    let bytes = section.payload();
    let read = Punctured::read_payload(bytes.as_slice());
    proof {
        if let Ok(held) = read { one_form((held.issuer.0, held.erase.0, 0u64), (section.issuer.0, section.erase.0, 0u64)); }
    }
    assert(read matches Ok(held) && held == section);
}

fn covered(section: RootCovered) {
    if let Some(bytes) = section.payload() {
        let read = RootCovered::read_payload(bytes.as_slice());
        proof {
            if let Ok(held) = read {
                one_form((held.publication, held.through, held.root), (section.publication, section.through, section.root));
            }
        }
        assert(read matches Ok(held) && held == section);
    }
}

fn decided(section: DecidedThrough) {
    if let Some(bytes) = section.payload() {
        let read = DecidedThrough::read_payload(bytes.as_slice());
        proof {
            if let Ok(held) = read {
                one_form((held.0->Some_0.0, 0u64, 0u64), (section.0->Some_0.0, 0u64, 0u64));
            }
        }
        assert(read matches Ok(held) && held == section);
    }
}

fn index_rows(section: IndexRows) {
    if let Some(bytes) = section.payload() {
        let read = IndexRows::read_payload(bytes.as_slice());
        proof {
            if let Ok(held) = read {
                one_form((held.0->Some_0, 0u64, 0u64), (section.0->Some_0, 0u64, 0u64));
            }
        }
        assert(read matches Ok(held) && held == section);
    }
}

}
