//! The one walk through the bytes of a message by its schema. It admits a message only if its table has every field that it
//! carries, because Prost drops the others. The same walk sums what Prost may allocate for the message, so that a codec can
//! charge the memory before it decodes.
//!
//! `rtdb_adapter_api::evidence::retired_wire` walks the messages of the adapter's protocols with rules of their own.
//! [`check`] is for a protocol of this crate that has none, such as the mark that a peer asks for.

use std::{collections::{BTreeMap, BTreeSet}, convert::Infallible, fmt, sync::LazyLock};

use prost::{
    DecodeError, Message, Name,
    encoding::{DecodeContext, WireType, decode_key, decode_varint, skip_field},
};
use prost_types::{
    DescriptorProto, FieldDescriptorProto, FileDescriptorSet, field_descriptor_proto::{Label, Type},
};

use crate::told::table::{Outside, field_at};

/// Judges the bytes of a whole message, after its fields were found in its table.
pub type Admit<E> = fn(&[u8]) -> Result<(), E>;

/// What a protocol says of its messages beside their schema. The name of a message starts with a dot.
pub struct Rules<'a, E> {
    /// Numbers of a message that carry evidence which this build cannot check.
    pub extensions: &'a dyn Fn(&str) -> &'static [u32],
    /// The most entries that a field of a message may have, by the names of both.
    pub most: &'a dyn Fn(&str, &str) -> Option<usize>,
    pub admit: &'a dyn Fn(&str) -> Option<Admit<E>>,
}

/// The messages of some descriptors.
pub struct Schemas<E> {
    messages: Vec<MessageSchema<E>>,
    places: BTreeMap<String, usize>,
}

pub struct MessageSchema<E> {
    /// The full name, as a refusal tells it.
    pub name: String,
    extensions: &'static [u32],
    /// The number of each field, in the order of `fields`.
    numbers: Vec<u32>,
    fields: Vec<FieldSchema>,
    admit: Option<Admit<E>>,
}

struct FieldSchema {
    /// The place of a message field's type in [`Schemas::messages`].
    child: Option<usize>,
    memory: FieldMemory,
    most: Option<usize>,
}

/// What Prost may allocate for one occurrence of a field, beside what the messages in it take themselves.
#[derive(Clone, Copy, Default)]
struct FieldMemory {
    each: usize,
    /// For each byte of a body that is no message: the copy of a string, or the numbers of a packed list.
    per_byte: usize,
}

/// A list grows by doubling, and holds its former part while it moves. Its first entry makes room for up to four. So the list
/// takes at most four times its entries.
const GROWTH: usize = 4;
/// A map also keeps places free and a byte for each place, which this covers in every entry.
const MAP_ENTRY_BYTES: usize = 24;
/// What the allocation of a string or of bytes takes beside them.
pub const TEXT_BYTES: usize = 64;

impl FieldMemory {
    /// `size` is that of the message in the field, or zero.
    fn of(field: &FieldDescriptorProto, size: usize, map: bool) -> Self {
        let listed = |size: usize| if field.label() == Label::Repeated { GROWTH * size } else { 0 };
        let text = |size| Self { each: listed(size) + TEXT_BYTES, per_byte: 2 };
        let number = |size: usize, wire: usize| Self { each: listed(size.max(2)), per_byte: listed(size).div_ceil(wire) };
        match field.r#type() {
            Type::Message if map => Self { each: listed(size + MAP_ENTRY_BYTES), per_byte: 0 },
            // A message that leads back to its own type is boxed.
            Type::Message => Self { each: listed(size).max(size), per_byte: 0 },
            Type::String => text(size_of::<String>()),
            Type::Bytes => text(size_of::<bytes::Bytes>()),
            Type::Double | Type::Fixed64 | Type::Sfixed64 => number(8, 8),
            Type::Float | Type::Fixed32 | Type::Sfixed32 => number(4, 4),
            Type::Int64 | Type::Uint64 | Type::Sint64 => number(8, 1),
            Type::Int32 | Type::Uint32 | Type::Sint32 | Type::Enum => number(4, 1),
            Type::Bool => number(1, 1),
            Type::Group => Self::default(),
        }
    }
}

/// What the walk through a message found.
#[derive(Clone, Copy, Debug, Default)]
pub struct Walked {
    /// At least what Prost allocates for the message, beside its own size and its bytes.
    pub memory: usize,
    /// Whether a field in it has more entries than its rule permits.
    pub too_many: bool,
}

/// Why a message is not admitted.
#[derive(Clone, Debug, PartialEq)]
pub enum Fault<'a, E> {
    /// The table of `message` does not have the field, which would be lost.
    NoField { message: &'a str, number: u32 },
    /// The field carries evidence that this build cannot check.
    Extension,
    Malformed(DecodeError),
    TooDeep,
    TooLarge,
    Truncated,
    /// The rule of a message refused it.
    Refused(E),
    /// No descriptor has the message.
    NoSchema,
}

impl<E: fmt::Display> fmt::Display for Fault<'_, E> {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoField { message, number } => write!(out, "Field {number} of {message} is not one that this build reads"),
            Self::Extension => out.write_str("Protobuf message carries evidence that this build cannot check"),
            Self::Malformed(error) => error.fmt(out),
            Self::TooDeep => out.write_str("Protobuf message nesting is too deep"),
            Self::TooLarge => out.write_str("Protobuf message is too large"),
            Self::Truncated => out.write_str("Protobuf message is truncated"),
            Self::Refused(error) => error.fmt(out),
            Self::NoSchema => out.write_str("No descriptor has the protobuf message"),
        }
    }
}

// Bound this traversal before Prost's own recursion checks run.
const RECURSION_LIMIT: usize = 100;

impl<E> Schemas<E> {
    /// The schemas of `descriptors`, each beside the sizes that the build wrote for its messages.
    #[allow(clippy::expect_used, reason = "The build embeds the descriptor, so a bad one fails the first check of any build.")]
    pub fn of(descriptors: &[(&[u8], &[(&str, usize)])], rules: &Rules<'_, E>) -> Self {
        let mut messages = BTreeMap::new();
        for (descriptor, _) in descriptors {
            let files = FileDescriptorSet::decode(*descriptor).expect("Prost emits each descriptor and its messages from the same schema").file;
            for file in files {
                let package = file.package.unwrap_or_default();
                let package = if package.is_empty() { package } else { format!(".{package}") };
                for message in file.message_type {
                    collect(&mut messages, &package, message);
                }
            }
        }
        let sizes: BTreeMap<&str, usize> = descriptors.iter().flat_map(|(_, sizes)| sizes.iter()).copied().collect();
        let places: BTreeMap<String, usize> = messages.keys().cloned().zip(0..).collect();
        let maps: BTreeSet<String> = messages.iter()
            .filter(|(_, message)| message.options.as_ref().is_some_and(|options| options.map_entry()))
            .map(|(name, _)| name.clone()).collect();
        let children = Children { places: &places, sizes: &sizes, maps: &maps };
        let messages = messages.into_iter().map(|(name, message)| MessageSchema::of(&name, message, &children, rules)).collect();
        Self { messages, places }
    }

    pub fn schema<M: Name>(&self) -> Option<&MessageSchema<E>> {
        self.places.get(&format!(".{}", M::full_name())).and_then(|place| self.messages.get(*place))
    }

    /// Walks through a message of `schema`. The rule of each message in it is asked only if `admits`.
    pub fn walk<'a>(&'a self, schema: &'a MessageSchema<E>, bytes: &[u8], admits: bool) -> Result<Walked, Fault<'a, E>> {
        self.check(bytes, schema, admits, RECURSION_LIMIT)
    }

    #[allow(clippy::indexing_slicing, reason = "field_at answers a place in the table, and a child is a place in the messages.")]
    fn check<'a>(&'a self, bytes: &[u8], schema: &'a MessageSchema<E>, admits: bool, depth: usize) -> Result<Walked, Fault<'a, E>> {
        let mut fields = bytes;
        let mut walked = Walked::default();
        let mut entries = BTreeMap::<u32, usize>::new();
        while !fields.is_empty() {
            let (tag, wire) = decode_key(&mut fields).map_err(Fault::Malformed)?;
            let field = match field_at(&schema.numbers, schema.extensions, tag) {
                Ok(place) => &schema.fields[place],
                Err(Outside::Extension) => return Err(Fault::Extension),
                Err(Outside::NoField) => return Err(Fault::NoField { message: &schema.name, number: tag }),
            };
            let memory = field.memory;
            walked.memory = walked.memory.saturating_add(memory.each);
            if let Some(most) = field.most {
                let count = entries.entry(tag).or_default();
                *count += 1;
                walked.too_many |= *count > most;
            }
            if wire == WireType::LengthDelimited
                && let Some(nested) = field.child
            {
                let remaining = depth.checked_sub(1).ok_or(Fault::TooDeep)?;
                let length = usize::try_from(decode_varint(&mut fields).map_err(Fault::Malformed)?).map_err(|_| Fault::TooLarge)?;
                let (body, rest) = fields.split_at_checked(length).ok_or(Fault::Truncated)?;
                let inner = self.check(body, &self.messages[nested], admits, remaining)?;
                walked.memory = walked.memory.saturating_add(inner.memory);
                walked.too_many |= inner.too_many;
                fields = rest;
            } else {
                let before = fields.len();
                skip_field(wire, tag, &mut fields, DecodeContext::default()).map_err(Fault::Malformed)?;
                if wire == WireType::LengthDelimited {
                    walked.memory = walked.memory.saturating_add(memory.per_byte.saturating_mul(before - fields.len()));
                }
            }
        }
        if let (true, Some(admit)) = (admits, schema.admit) {
            admit(bytes).map_err(Fault::Refused)?;
        }
        Ok(walked)
    }
}

/// Takes `message` and the messages declared in it, each under its full name.
fn collect(messages: &mut BTreeMap<String, DescriptorProto>, parent: &str, mut message: DescriptorProto) {
    let name = format!("{parent}.{}", message.name());
    for nested in std::mem::take(&mut message.nested_type) {
        collect(messages, &name, nested);
    }
    messages.insert(name, message);
}

/// What the schema of a message says of the messages in its fields, by their type names.
struct Children<'a> {
    places: &'a BTreeMap<String, usize>,
    sizes: &'a BTreeMap<&'a str, usize>,
    maps: &'a BTreeSet<String>,
}

impl<E> MessageSchema<E> {
    #[allow(clippy::expect_used, reason = "protoc declares the type of every message field in the embedded descriptors, and the build writes the size of each.")]
    fn of(name: &str, message: DescriptorProto, children: &Children<'_>, rules: &Rules<'_, E>) -> Self {
        let (numbers, fields) = message.field.into_iter().map(|field| {
            let child = (field.r#type() == Type::Message)
                .then(|| *children.places.get(field.type_name()).expect("a message field has a declared type"));
            let size = child.map_or(0, |_| *children.sizes.get(field.type_name()).expect("a declared message has a size"));
            let memory = FieldMemory::of(&field, size, children.maps.contains(field.type_name()));
            (field.number() as u32, FieldSchema { child, memory, most: (rules.most)(name, field.name()) })
        }).unzip();
        Self {
            name: name.trim_start_matches('.').to_owned(), extensions: (rules.extensions)(name), numbers, fields, admit: (rules.admit)(name),
        }
    }
}

static OWN: LazyLock<Schemas<Infallible>> = LazyLock::new(|| {
    Schemas::of(&[(crate::DESCRIPTOR, crate::MESSAGE_SIZES)], &Rules { extensions: &|_| &[], most: &|_, _| None, admit: &|_| None })
});

/// Refuses a message of this crate with a field that its table, or that of a message in it, does not have.
pub fn check<M: Name>(bytes: &[u8]) -> Result<(), Fault<'static, Infallible>> {
    OWN.walk(OWN.schema::<M>().ok_or(Fault::NoSchema)?, bytes, false).map(drop)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{error::v1::Error, idle_owner::v1::{MarkReply, MarkRequest}};

    #[test]
    fn a_mark_with_a_field_that_the_build_does_not_have_is_refused_wherever_it_stands() {
        let request = MarkRequest { through: 7 }.encode_to_vec();
        assert_eq!(check::<MarkRequest>(&request), Ok(()));
        let with = |mut bytes: Vec<u8>, number| { prost::encoding::bytes::encode(number, &vec![1], &mut bytes); bytes };
        let refused = |message, number| Err(Fault::NoField { message, number });
        assert_eq!(check::<MarkRequest>(&with(request, 2)), refused("rtdb.peer.v1.MarkRequest", 2));
        let error = with(Error::default().encode_to_vec(), 4000);
        let mut reply = MarkReply { w: 7, time_micros: Some(3), error: None }.encode_to_vec();
        assert_eq!(check::<MarkReply>(&reply), Ok(()));
        prost::encoding::bytes::encode(15, &error, &mut reply);
        assert_eq!(check::<MarkReply>(&reply), refused("rtdb.error.v1.Error", 4000));
    }
}
