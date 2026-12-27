//! What the walk through a request says that Prost may allocate, against what Prost asks of the allocator. The factors of the
//! walk are an assumption about the private growth of the containers, so a new Prost or toolchain is checked here.

use std::{alloc::{GlobalAlloc, Layout, System}, cell::Cell};

use prost::{Message, Name, bytes::Bytes, encoding::{WireType, encode_key, encode_varint}};
use rtdb_adapter_api::{operator::v1 as operator, data::v1 as data, evidence::retired_wire::check_request_fields};
use rtdb_wire::v1 as native;

thread_local! {
    static HELD: Cell<usize> = const { Cell::new(0) };
    static MOST: Cell<usize> = const { Cell::new(0) };
}

/// The bytes that this thread holds, and the most it held.
struct Counting;

fn took(bytes: usize) {
    let _ = HELD.try_with(|held| {
        held.set(held.get() + bytes);
        let _ = MOST.try_with(|most| most.set(most.get().max(held.get())));
    });
}

fn gave(bytes: usize) { let _ = HELD.try_with(|held| held.set(held.get().saturating_sub(bytes))); }

#[global_allocator]
static GLOBAL: Counting = Counting;

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        took(layout.size());
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        gave(layout.size());
        unsafe { System.dealloc(at, layout) }
    }
    // Both buffers count, since a move may need both.
    unsafe fn realloc(&self, at: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        took(size);
        gave(layout.size());
        unsafe { System.realloc(at, layout, size) }
    }
}

/// `count` fields of the number `tag`, each with `body`.
fn fields(tag: u32, body: &[u8], count: usize) -> Vec<u8> {
    let mut field = Vec::new();
    encode_key(tag, WireType::LengthDelimited, &mut field);
    encode_varint(body.len() as u64, &mut field);
    field.extend_from_slice(body);
    field.repeat(count)
}

/// Decodes `wire` from one buffer that it may keep, and from a slice that it must copy.
fn covers<M: Name + Default>(shape: &str, wire: Vec<u8>) {
    let walked = check_request_fields::<M>(&wire).unwrap().memory;
    let frame = Bytes::from(wire);
    let copied = frame.clone();
    for kept in [true, false] {
        let start = HELD.get();
        MOST.set(start);
        let message = if kept { M::decode(frame.clone()) } else { M::decode(&copied[..]) }.unwrap();
        let most = MOST.get() - start + size_of::<M>() + frame.len();
        assert!(most <= walked, "{shape}: {most} bytes for {} on the wire, {walked} charged", frame.len());
        drop(message);
    }
}

#[test]
fn a_walk_covers_what_prost_allocates() {
    for count in (0..70).chain([127, 128, 129, 1023, 1024, 1025, 4097, 20_000]) {
        covers::<data::SubmitRequest>("empty mutations", fields(5, &[], count));
        covers::<data::SubmitRequest>("empty guards", fields(4, &[], count));
        covers::<data::SubmitRequest>("mutations with debits", fields(5, &fields(26, &[], count % 9), count));
        covers::<data::SubmitRequest>("rows", fields(10, &fields(2, &[7; 40], 1), count));
        covers::<data::ReadRequest>("empty queries", fields(3, &[], count));
        covers::<operator::RotateGrantRootRequest>("empty signatures", fields(5, &[], count));
        covers::<operator::RotateGrantRootRequest>("signatures", fields(5, &[1; 64], count));
        covers::<native::Otherwise>("packed numbers", fields(1, &vec![1; count], 1));
        covers::<native::Otherwise>("packed numbers of one", fields(1, &[1], count));
        covers::<native::Otherwise>("numbers", [1 << 3, 1].repeat(count));
        covers::<native::Index>("columns", fields(3, b"name", count));
        covers::<native::Index>("a name that is sent again and again", (0..count).flat_map(|size| fields(1, &vec![b'n'; size % 100], 1)).collect());
        let entries = (0..count).flat_map(|key| fields(1, &fields(1, key.to_string().as_bytes(), 1), 1)).collect();
        covers::<native::Row>("a map", entries);
    }
}

#[test]
fn a_real_request_is_charged_a_few_times_its_size() {
    let put = data::Mutation { op: Some(data::mutation::Op::Put(data::Put::default())), ..Default::default() };
    let rows = data::TableRows { arrow_ipc: vec![1; 1 << 20].into(), ..Default::default() };
    let request = data::SubmitRequest { mutations: vec![put; 100], rows: vec![rows], within: Some(data::HistoryWindow::open()), bound: Some(data::submit_request::Bound::of(None)), incarnation: Some(data::submit_request::Incarnation::of(None)), ..Default::default() }.encode_to_vec();
    let walked = check_request_fields::<data::SubmitRequest>(&request).unwrap();
    assert!(walked.memory < 4 * request.len(), "{} for {}", walked.memory, request.len());
}
