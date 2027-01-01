//! Derives the codec of a stored record, with the proof that its bytes determine it.
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

use proc_macro::TokenStream;
use proc_macro2::{Punct, Spacing, TokenStream as Tokens, TokenTree};
use quote::{format_ident, quote};
use syn::{Attribute, Data, DataEnum, DataStruct, DeriveInput, Fields, Ident, LitInt, Member, Type, Visibility, parse_macro_input};

mod codec_step;
mod lib_w42_step;
use codec_step::{EnumForm, RecordForm};
mod derive_step;
use derive_step::{TagRefusal, take_tag, variant_tag};

/// Implements `rtdb_value::codec::CanonicalCodec`: the writer and the reader of one record, in declaration order.
///
/// An enum writes one tag byte first: the declaration index of its variant, or the tag that each variant declares.
/// A struct with a tag starts with that byte, which is then the version of its stored form.
///
/// ```text
/// #[codec(tag = 3)]
/// ```
///
/// Verus checks for each type that
///
/// - what the writer wrote reads back as the same fields,
/// - an answer has exactly the bytes that were read, so no value has two forms,
/// - an error means that no value has these bytes, so no variant is left out, and
/// - no two values share their bytes.
///
/// The fields go through a balanced tree of opaque pairs and each variant through a function of its own, so the solver
/// sees two fields and one variant at a time.
///
/// Generic types are refused. The compiler applies `cfg` before a derive sees the item, so a record must not gate a field
/// or a variant: two builds would then give it two forms.
#[proc_macro_derive(CanonicalCodec, attributes(codec))]
pub fn derive_canonical_codec(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    canonical_codec(&input).unwrap_or_else(syn::Error::into_compile_error).into()
}

/// One struct or variant: its constructor, its fields and their types.
struct Shape<'a> {
    path: Tokens,
    fields: Vec<Member>,
    types: Vec<&'a Type>,
}

impl<'a> Shape<'a> {
    fn read(path: Tokens, fields: &'a Fields) -> syn::Result<Self> {
        for field in fields {
            if declared_tag(&field.attrs)?.is_some() {
                return Err(syn::Error::new_spanned(field, "A field has no tag"));
            }
        }
        Ok(Self { path, fields: fields.members().collect(), types: fields.iter().map(|field| &field.ty).collect() })
    }

    /// The pattern that binds each field to a name, and these names. As an expression it builds the value again.
    fn bind(&self) -> (Tokens, Vec<Ident>) {
        let names: Vec<_> = (0..self.fields.len()).map(|at| format_ident!("__field_{at}")).collect();
        let (path, fields) = (&self.path, &self.fields);
        (quote! { #path { #(#fields: #names),* } }, names)
    }
}

/// A balanced tree of `rtdb_value::codec::Pair` over `leaves`.
fn packed(leaves: &[Tokens]) -> Tokens {
    match leaves {
        [] => quote! { () },
        [only] => only.clone(),
        many => {
            let (left, right) = many.split_at(codec_step::parting(many.len()));
            let (left, right) = (packed(left), packed(right));
            quote! { ::rtdb_value::codec::Pair(#left, #right) }
        },
    }
}

/// The type of `packed`.
fn packed_type(leaves: &[Tokens]) -> Tokens {
    match leaves {
        [] => quote! { () },
        [only] => only.clone(),
        many => {
            let (left, right) = many.split_at(codec_step::parting(many.len()));
            let (left, right) = (packed_type(left), packed_type(right));
            quote! { ::rtdb_value::codec::Pair<#left, #right> }
        },
    }
}

fn declared_tag(attrs: &[Attribute]) -> syn::Result<Option<u8>> {
    let mut tag = None;
    for attr in attrs.iter().filter(|attr| attr.path().is_ident("codec")) {
        attr.parse_nested_meta(|meta| {
            if !codec_step::is_first_tag(meta.path.is_ident("tag"), tag.is_some()) {
                return Err(meta.error("Expected one `tag = N`"));
            }
            tag = Some(meta.value()?.parse::<LitInt>()?.base10_parse::<u8>()?);
            Ok(())
        })?;
    }
    Ok(tag)
}

/// The tag of each variant, in declaration order: the ones that the variants declare, or their positions if none does.
fn variant_tags(data: &DataEnum) -> syn::Result<Vec<u8>> {
    let mut tags = Vec::with_capacity(data.variants.len());
    let mut declares = None;
    for (at, variant) in data.variants.iter().enumerate() {
        let declared = declared_tag(&variant.attrs)?;
        let choice = variant_tag(&tags, declares, declared, at);
        take_tag(choice, declared.is_some(), &mut tags, &mut declares).map_err(|error| {
            let message = match error {
                TagRefusal::Mixed => "Either every variant declares its tag or none does",
                TagRefusal::Full => "An enum has at most 256 variants",
                TagRefusal::Shared => "Two variants cannot have one tag",
            };
            syn::Error::new_spanned(variant, message)
        })?;
    }
    Ok(tags)
}

/// How far the generated spec functions are visible. A reader outside the module may unfold only a record that is public with
/// every field, because an open function cannot name anything less visible.
struct Openness {
    /// Of the implementation of `Image`, a public trait.
    image: Tokens,
    /// Of the functions of the type itself.
    inherent: Tokens,
}

impl Openness {
    fn of(input: &DeriveInput) -> Self {
        let public = |vis: &Visibility| matches!(vis, Visibility::Public(_));
        let fields: Vec<bool> = match &input.data {
            Data::Struct(data) => data.fields.iter().map(|field| public(&field.vis)).collect(),
            _ => Vec::new(),
        };
        if codec_step::unfolds(public(&input.vis), &fields) {
            Self { image: quote! { open }, inherent: quote! { pub open } }
        } else {
            Self { image: quote! { closed }, inherent: quote! {} }
        }
    }
}

fn canonical_codec(input: &DeriveInput) -> syn::Result<Tokens> {
    let name = &input.ident;
    if !codec_step::is_concrete(input.generics.params.len()) {
        return Err(syn::Error::new_spanned(name, "A stored record is a concrete type"));
    }
    let tag = declared_tag(&input.attrs)?;
    match &input.data {
        Data::Struct(data) => record_codec(input, data, tag),
        Data::Enum(data) => enum_codec(input, data, tag),
        Data::Union(_) => Err(syn::Error::new_spanned(name, "A union does not say which field it holds")),
    }
}

fn record_codec(input: &DeriveInput, data: &DataStruct, tag: Option<u8>) -> syn::Result<Tokens> {
    let name = &input.ident;
    let shape = Shape::read(quote! { #name }, &data.fields)?;
    match codec_step::record_form(tag, shape.fields.len()) {
        RecordForm::Tagged(tag) => Ok(tagged(name, &Openness::of(input), &[(tag, shape)])),
        RecordForm::Plain => Ok(untagged(name, &Openness::of(input), &shape)),
        RecordForm::Empty => Err(syn::Error::new_spanned(name, "A record of no bytes needs a tag")),
    }
}

fn enum_codec(input: &DeriveInput, data: &DataEnum, tag: Option<u8>) -> syn::Result<Tokens> {
    let name = &input.ident;
    match codec_step::enum_form(tag.is_some(), data.variants.len()) {
        EnumForm::Misplaced => Err(syn::Error::new_spanned(name, "The variants of an enum have the tags")),
        EnumForm::Empty => Err(syn::Error::new_spanned(name, "An enum without variants has no value to store")),
        EnumForm::Arms => Ok(tagged(name, &Openness::of(input), &variant_arms(name, data)?)),
    }
}

/// The shape of each variant, behind its tag.
fn variant_arms<'a>(name: &Ident, data: &'a DataEnum) -> syn::Result<Vec<(u8, Shape<'a>)>> {
    variant_tags(data)?.into_iter().zip(&data.variants).map(|(tag, variant)| {
        let label = &variant.ident;
        Ok((tag, Shape::read(quote! { #name::#label }, &variant.fields)?))
    }).collect()
}

/// The two packs of one shape. The writer packs borrowed fields and the reader owned ones.
struct Packs {
    /// The pattern of the shape, over the names that `value` packs.
    fields: Tokens,
    value: Tokens,
    borrowed: Tokens,
    owned: Tokens,
    /// The lifetime of the borrowed fields, and the receiver that has it.
    lifetime: Tokens,
    receiver: Tokens,
}

impl Packs {
    fn of(shape: &Shape<'_>) -> Self {
        let (fields, names) = shape.bind();
        let value = packed(&names.iter().map(|name| quote! { #name }).collect::<Vec<_>>());
        let borrowed = packed_type(&shape.types.iter().map(|ty| quote! { &'a #ty }).collect::<Vec<_>>());
        let owned = packed_type(&shape.types.iter().map(|ty| quote! { #ty }).collect::<Vec<_>>());
        let (lifetime, receiver) = if codec_step::borrows(names.len()) {
            (quote! { <'a> }, quote! { &'a self })
        } else {
            (quote! {}, quote! { &self })
        };
        Self { fields, value, borrowed, owned, lifetime, receiver }
    }
}

/// Both forms of a record have the same Image interface.
/// Only its specifications and proof belong here, never a writer or reader.
macro_rules! image_proof {
    ($name:ident, $image:ident,
        inherent { $($methods:tt)* }
        same $same:tt
        fits $fits:tt
        ahead $ahead:tt
        exact $exact:tt
    ) => {
        quote! {
            #[cfg(not(verus_keep_ghost))]
            impl ::rtdb_value::codec::Image for #$name {}

            #[cfg(verus_keep_ghost)]
            ::vstd::prelude::verus! {
                impl #$name { $($methods)* }

                impl ::rtdb_value::codec::Image for #$name {
                    #$image spec fn same(&self, other: &Self) -> bool $same

                    #$image spec fn fits(&self) -> bool $fits

                    #$image spec fn ahead(&self, rest: ::vstd::prelude::Seq<u8>) -> ::vstd::prelude::Seq<u8> $ahead

                    proof fn exact(
                        &self, other: &Self, rest: ::vstd::prelude::Seq<u8>, tail: ::vstd::prelude::Seq<u8>,
                    ) $exact
                }
            }
        }
    };
}

/// A struct without a tag has the bytes of its pack.
fn untagged(name: &Ident, openness: &Openness, shape: &Shape<'_>) -> Tokens {
    let Openness { image, inherent } = openness;
    let Packs { fields, value, borrowed, owned, lifetime, receiver } = Packs::of(shape);
    let proof = image_proof! {
        name, image,
        inherent {
            #[verifier::opaque]
            #inherent spec fn __codec_pack #lifetime (#receiver) -> #borrowed {
                match self { #fields => #value }
            }

            spec fn __codec_owned(self) -> #owned {
                match self { #fields => #value }
            }

            proof fn __codec_alike(self, rest: ::vstd::prelude::Seq<u8>)
                ensures
                    ::rtdb_value::codec::Image::fits(&self)
                        == ::rtdb_value::codec::Image::fits(&self.__codec_owned()),
                    ::rtdb_value::codec::Image::ahead(&self, rest)
                        == ::rtdb_value::codec::Image::ahead(&self.__codec_owned(), rest),
            {
                reveal(#name::__codec_pack);
                reveal(::rtdb_value::codec::Pair::__fits);
                reveal(::rtdb_value::codec::Pair::__ahead);
            }
        }
        same { ::rtdb_value::codec::Image::same(&self.__codec_pack(), &other.__codec_pack()) }
        fits { ::rtdb_value::codec::Image::fits(&self.__codec_pack()) }
        ahead { ::rtdb_value::codec::Image::ahead(&self.__codec_pack(), rest) }
        exact {
            ::rtdb_value::codec::Image::exact(&self.__codec_pack(), &other.__codec_pack(), rest, tail);
        }
    };
    quote! {
        #proof

        #[cfg_attr(verus_keep_ghost, ::vstd::prelude::verus_verify)]
        impl ::rtdb_value::codec::Committed for #name {
            #[cfg_attr(verus_keep_ghost, ::vstd::prelude::verus_spec)]
            fn commit(&self, out: &mut ::rtdb_value::framing::Framing) {
                match self {
                    #fields => {
                        #[cfg(verus_keep_ghost)]
                        ::vstd::prelude::proof! { reveal(#name::__codec_pack); }
                        ::rtdb_value::codec::Committed::commit(&#value, out);
                    }
                }
            }
        }

        #[cfg_attr(verus_keep_ghost, ::vstd::prelude::verus_verify)]
        impl ::rtdb_value::codec::CanonicalCodec for #name {
            #[cfg_attr(verus_keep_ghost, ::vstd::prelude::verus_spec)]
            fn restore(bytes: &[u8]) -> ::core::result::Result<(Self, &[u8]), ::rtdb_value::codec::ImageError> {
                let (__pack, __rest) = match <#owned as ::rtdb_value::codec::CanonicalCodec>::restore(bytes) {
                    ::core::result::Result::Ok(__read) => __read,
                    ::core::result::Result::Err(__error) => {
                        #[cfg(verus_keep_ghost)]
                        ::vstd::prelude::proof! {
                            assert forall|value: #name, rest: ::vstd::prelude::Seq<u8>|
                                ::rtdb_value::codec::Image::fits(&value) implies
                                #[trigger] ::rtdb_value::codec::Image::ahead(&value, rest) != ::vstd::prelude::View::view(bytes) by {
                                value.__codec_alike(rest);
                            }
                        }
                        return ::core::result::Result::Err(__error);
                    }
                };
                let #value = __pack;
                let __value = #fields;
                #[cfg(verus_keep_ghost)]
                ::vstd::prelude::proof! { __value.__codec_alike(::vstd::prelude::View::view(__rest)); }
                ::core::result::Result::Ok((__value, __rest))
            }
        }
    }
}

/// `==>` as Verus reads it. `quote!` would part it into `==` and `>`.
fn implies() -> Tokens {
    [('=', Spacing::Joint), ('=', Spacing::Joint), ('>', Spacing::Alone)].into_iter()
        .map(|(sign, spacing)| TokenTree::Punct(Punct::new(sign, spacing))).collect()
}

/// Parallel match arms in the same declaration order for every generated method.
#[derive(Default)]
struct TaggedArms {
    tags: Vec<Tokens>,
    firsts: Vec<Tokens>,
    sames: Vec<Tokens>,
    fits: Vec<Tokens>,
    aheads: Vec<Tokens>,
    exacts: Vec<Tokens>,
    writes: Vec<Tokens>,
    reads: Vec<Tokens>,
    ghosts: Vec<Tokens>,
    execs: Vec<Tokens>,
}

struct VariantMethods {
    pack: Ident,
    own: Ident,
    alike: Ident,
    write: Ident,
    read: Ident,
}

impl VariantMethods {
    fn at(at: usize) -> Self {
        Self {
            pack: format_ident!("__codec_pack_{at}"),
            own: format_ident!("__codec_owned_{at}"),
            alike: format_ident!("__codec_alike_{at}"),
            write: format_ident!("__codec_write_{at}"),
            read: format_ident!("__codec_read_{at}"),
        }
    }

    fn proofs(&self, name: &Ident, tag: u8, packs: &Packs, inherent: &Tokens, arbitrary: &Tokens) -> Tokens {
        let Self { pack, own, alike, .. } = self;
        let Packs { fields, value, borrowed, owned, lifetime, receiver } = packs;
        quote! {
            #[verifier::opaque]
            #inherent spec fn #pack #lifetime (#receiver) -> #borrowed {
                match self { #fields => #value, #arbitrary }
            }

            spec fn #own(self) -> #owned {
                match self { #fields => #value, #arbitrary }
            }

            proof fn #alike(self, rest: ::vstd::prelude::Seq<u8>)
                requires self.__codec_tag() == #tag,
                ensures
                    ::rtdb_value::codec::Image::fits(&self) == ::rtdb_value::codec::Image::fits(&self.#own()),
                    ::rtdb_value::codec::Image::ahead(&self, rest)
                        == ::rtdb_value::codec::tagged(#tag, ::rtdb_value::codec::Image::ahead(&self.#own(), rest)),
            {
                reveal(#name::#pack);
                reveal(#name::__codec_fits);
                reveal(#name::__codec_ahead);
                reveal(::rtdb_value::codec::Pair::__fits);
                reveal(::rtdb_value::codec::Pair::__ahead);
            }
        }
    }

    fn writer(&self, name: &Ident, tag: u8, packs: &Packs, nothing: &Tokens) -> Tokens {
        let Self { pack, write, .. } = self;
        let Packs { fields, value, .. } = packs;
        quote! {
            #[cfg_attr(verus_keep_ghost, ::vstd::prelude::verus_spec(
                requires self.__codec_tag() == #tag,
                ensures
                    ::rtdb_value::codec::Image::fits(self),
                    forall|rest: ::vstd::prelude::Seq<u8>|
                        #[trigger] (final(out)@ + rest) == ::vstd::prelude::old(out)@ + ::rtdb_value::codec::Image::ahead(self, rest),
            ))]
            fn #write(&self, out: &mut ::rtdb_value::framing::Framing) {
                match self {
                    #fields => {
                        #[cfg(verus_keep_ghost)]
                        ::vstd::prelude::proof! {
                            reveal(#name::#pack);
                            reveal(#name::__codec_fits);
                            reveal(#name::__codec_ahead);
                        }
                        ::rtdb_value::codec::tag_commit(out, #tag, &#value);
                    }
                    #nothing
                }
            }
        }
    }

    fn rejected_pack(&self, name: &Ident, tag: u8) -> Tokens {
        let Self { own, alike, .. } = self;
        quote! {
            #[cfg(verus_keep_ghost)]
            ::vstd::prelude::proof! {
                assert forall|value: #name, rest: ::vstd::prelude::Seq<u8>|
                    ::rtdb_value::codec::Image::fits(&value) && value.__codec_tag() == #tag implies
                    #[trigger] ::rtdb_value::codec::Image::ahead(&value, rest)
                        != ::rtdb_value::codec::tagged(#tag, ::vstd::prelude::View::view(bytes)) by {
                    value.#alike(rest);
                    let held = ::rtdb_value::codec::Image::ahead(&value.#own(), rest);
                    if ::rtdb_value::codec::tagged(#tag, held)
                        == ::rtdb_value::codec::tagged(#tag, ::vstd::prelude::View::view(bytes)) {
                        ::rtdb_value::codec::tagged_same(#tag, #tag, held, ::vstd::prelude::View::view(bytes));
                    }
                }
            }
        }
    }

    fn reader_contract(name: &Ident, tag: u8) -> Tokens {
        let then = implies();
        quote! {
            #[cfg_attr(verus_keep_ghost, ::vstd::prelude::verus_spec(out => ensures
                out matches ::core::result::Result::Ok(read) #then ::rtdb_value::codec::Image::fits(&read.0)
                    && ::rtdb_value::codec::tagged(#tag, ::vstd::prelude::View::view(bytes)) == ::rtdb_value::codec::Image::ahead(&read.0, ::vstd::prelude::View::view(read.1)),
                out is Err #then forall|value: #name, rest: ::vstd::prelude::Seq<u8>|
                    ::rtdb_value::codec::Image::fits(&value) && value.__codec_tag() == #tag #then
                    #[trigger] ::rtdb_value::codec::Image::ahead(&value, rest)
                        != ::rtdb_value::codec::tagged(#tag, ::vstd::prelude::View::view(bytes)),
            ))]
        }
    }

    fn reader(&self, name: &Ident, tag: u8, packs: &Packs) -> Tokens {
        let Self { alike, read, .. } = self;
        let rejected = self.rejected_pack(name, tag);
        let Packs { fields, value, owned, .. } = packs;
        let contract = Self::reader_contract(name, tag);
        quote! {
            #contract
            fn #read(bytes: &[u8]) -> ::core::result::Result<(Self, &[u8]), ::rtdb_value::codec::ImageError> {
                let (__pack, __rest) = match <#owned as ::rtdb_value::codec::CanonicalCodec>::restore(bytes) {
                    ::core::result::Result::Ok(__read) => __read,
                    ::core::result::Result::Err(__error) => {
                        #rejected
                        return ::core::result::Result::Err(__error);
                    }
                };
                let #value = __pack;
                let __value = #fields;
                #[cfg(verus_keep_ghost)]
                ::vstd::prelude::proof! { __value.#alike(::vstd::prelude::View::view(__rest)); }
                ::core::result::Result::Ok((__value, __rest))
            }
        }
    }
}

fn variant_fallbacks(several: bool) -> (Tokens, Tokens, Tokens) {
    let otherwise = |body: Tokens| if several { quote! { _ => #body, } } else { quote! {} };
    let arbitrary = otherwise(quote! { ::vstd::prelude::arbitrary() });
    let differs = otherwise(quote! { false });
    let nothing = otherwise(quote! { {} });
    (arbitrary, differs, nothing)
}

impl TaggedArms {
    fn push_variant(&mut self, name: &Ident, inherent: &Tokens, tag: u8, shape: &Shape<'_>, several: bool) {
        let methods = VariantMethods::at(self.tags.len());
        let VariantMethods { pack, write, read, .. } = &methods;
        let packs = Packs::of(shape);
        let (arbitrary, differs, nothing) = variant_fallbacks(several);
        let path = &shape.path;
        let any = quote! { #path { .. } };
        let ahead = quote! { ::rtdb_value::codec::Image::ahead(&self.#pack(), rest) };

        self.tags.push(quote! { #any => #tag });
        self.firsts.push(quote! { #any => { ::rtdb_value::codec::tagged_first(#tag, #ahead); } });
        self.sames.push(quote! {
            #any => match other {
                #any => ::rtdb_value::codec::Image::same(&self.#pack(), &other.#pack()),
                #differs
            }
        });
        self.fits.push(quote! { #any => ::rtdb_value::codec::Image::fits(&self.#pack()) });
        self.aheads.push(quote! { #any => ::rtdb_value::codec::tagged(#tag, #ahead) });
        self.exacts.push(quote! {
            #any => match other {
                #any => { ::rtdb_value::codec::tagged_exact(#tag, &self.#pack(), &other.#pack(), rest, tail); }
                #nothing
            }
        });
        self.writes.push(quote! { #any => self.#write(out) });
        self.reads.push(quote! { #tag => Self::#read(__body) });
        self.ghosts.push(methods.proofs(name, tag, &packs, inherent, &arbitrary));
        self.execs.push(methods.writer(name, tag, &packs, &nothing));
        self.execs.push(methods.reader(name, tag, &packs));
    }
}

/// An enum, or a struct with a tag, has its tag in front of the bytes of its pack.
fn tagged(name: &Ident, openness: &Openness, arms: &[(u8, Shape<'_>)]) -> Tokens {
    let Openness { image, inherent } = openness;
    let (several, unknown_tag) = lib_w42_step::fallback_arms(arms.len());
    let mut generated = TaggedArms::default();
    for (tag, shape) in arms {
        generated.push_variant(name, inherent, *tag, shape, several);
    }
    let proof = tagged_image(name, image, inherent, &generated);
    let TaggedArms { writes, reads, execs, .. } = generated;
    let decoder = tagged_decoder(name, &reads, unknown_tag);
    quote! {
        #proof

        #[cfg_attr(verus_keep_ghost, ::vstd::prelude::verus_verify)]
        impl #name { #(#execs)* }

        #[cfg_attr(verus_keep_ghost, ::vstd::prelude::verus_verify)]
        impl ::rtdb_value::codec::Committed for #name {
            #[cfg_attr(verus_keep_ghost, ::vstd::prelude::verus_spec)]
            fn commit(&self, out: &mut ::rtdb_value::framing::Framing) {
                match self { #(#writes,)* }
            }
        }

        #decoder
    }
}

fn tagged_image(name: &Ident, image: &Tokens, inherent: &Tokens, arms: &TaggedArms) -> Tokens {
    let TaggedArms { tags, firsts, sames, fits, aheads, exacts, ghosts, .. } = arms;
    image_proof! {
        name, image,
        inherent {
            #inherent spec fn __codec_tag(&self) -> u8 {
                match self { #(#tags,)* }
            }

            #[verifier::opaque]
            #inherent spec fn __codec_same(&self, other: &Self) -> bool {
                match self { #(#sames,)* }
            }

            #[verifier::opaque]
            #inherent spec fn __codec_fits(&self) -> bool {
                match self { #(#fits,)* }
            }

            #[verifier::opaque]
            #inherent spec fn __codec_ahead(&self, rest: ::vstd::prelude::Seq<u8>) -> ::vstd::prelude::Seq<u8> {
                match self { #(#aheads,)* }
            }

            proof fn __codec_first(&self, rest: ::vstd::prelude::Seq<u8>)
                ensures
                    ::rtdb_value::codec::Image::ahead(self, rest).len() != 0,
                    ::rtdb_value::codec::Image::ahead(self, rest)[0] == self.__codec_tag(),
            {
                reveal(#name::__codec_ahead);
                match self { #(#firsts,)* }
            }

            #(#ghosts)*
        }
        same { self.__codec_same(other) }
        fits { self.__codec_fits() }
        ahead { self.__codec_ahead(rest) }
        exact {
            self.__codec_first(rest);
            other.__codec_first(tail);
            assert(self.__codec_tag() == other.__codec_tag());
            reveal(#name::__codec_same);
            reveal(#name::__codec_fits);
            reveal(#name::__codec_ahead);
            match self { #(#exacts,)* }
        }
    }
}

fn rejected_tag(name: &Ident) -> Tokens {
    quote! {
        #[cfg(verus_keep_ghost)]
        ::vstd::prelude::proof! {
            if __out is Err {
                assert forall|value: #name, rest: ::vstd::prelude::Seq<u8>|
                    ::rtdb_value::codec::Image::fits(&value) implies
                    #[trigger] ::rtdb_value::codec::Image::ahead(&value, rest) != ::vstd::prelude::View::view(bytes) by {
                    value.__codec_first(rest);
                    ::rtdb_value::codec::tagged_first(__tag, ::vstd::prelude::View::view(__body));
                    if ::rtdb_value::codec::Image::ahead(&value, rest) == ::vstd::prelude::View::view(bytes) {
                        assert(value.__codec_tag() == __tag);
                    }
                }
            }
        }
    }
}

fn tagged_decoder(name: &Ident, reads: &[Tokens], unknown_tag: bool) -> Tokens {
    let rejected = rejected_tag(name);
    // An enum with a variant for each byte needs no last arm.
    let unknown = unknown_tag.then(|| quote! {
        __other => ::core::result::Result::Err(::rtdb_value::codec::ImageError::Tag(__other)),
    });
    quote! {
        #[cfg_attr(verus_keep_ghost, ::vstd::prelude::verus_verify)]
        impl ::rtdb_value::codec::CanonicalCodec for #name {
            #[cfg_attr(verus_keep_ghost, ::vstd::prelude::verus_spec)]
            fn restore(bytes: &[u8]) -> ::core::result::Result<(Self, &[u8]), ::rtdb_value::codec::ImageError> {
                let (__tag, __body) = match ::rtdb_value::codec::split_tag(bytes) {
                    ::core::option::Option::Some(__read) => __read,
                    ::core::option::Option::None => {
                        #[cfg(verus_keep_ghost)]
                        ::vstd::prelude::proof! {
                            assert forall|value: #name, rest: ::vstd::prelude::Seq<u8>|
                                ::rtdb_value::codec::Image::fits(&value) implies
                                #[trigger] ::rtdb_value::codec::Image::ahead(&value, rest) != ::vstd::prelude::View::view(bytes) by {
                                value.__codec_first(rest);
                            }
                        }
                        return ::core::result::Result::Err(::rtdb_value::codec::ImageError::Truncated);
                    }
                };
                let __out = match __tag { #(#reads,)* #unknown };
                #rejected
                __out
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use syn::visit::Visit;

    fn prelude(path: &syn::Path, name: &str) -> bool {
        path.leading_colon.is_some()
            && path.segments.iter().all(|part| matches!(part.arguments, syn::PathArguments::None))
            && path.segments.iter().map(|part| &part.ident).eq(["vstd", "prelude", name])
    }

    fn ghost_attribute(attrs: &[Attribute]) -> Option<syn::Meta> {
        let [attr] = attrs else { return None };
        if !attr.path().is_ident("cfg_attr") || !matches!(attr.style, syn::AttrStyle::Outer) {
            return None;
        }
        let mut args = attr.parse_args_with(
            syn::punctuated::Punctuated::<syn::Meta, syn::Token![,]>::parse_terminated,
        ).ok()?.into_iter();
        let syn::Meta::Path(condition) = args.next()? else { return None };
        let attribute = args.next()?;
        (condition.is_ident("verus_keep_ghost") && args.next().is_none()).then_some(attribute)
    }

    // syn leaves Verus expressions as tokens. The templates use only #[trigger] and
    // inequality here, so no other attribute or macro needs to pass through.
    fn ghost_expression(tokens: Tokens) -> bool {
        let mut parts = tokens.into_iter().peekable();
        while let Some(part) = parts.next() {
            match part {
                TokenTree::Group(group) => {
                    if !ghost_expression(group.stream()) { return false; }
                }
                TokenTree::Ident(name) => {
                    match name.to_string().as_str() {
                        "fn" | "const" | "static" | "impl" | "mod" | "use" | "extern" | "trait"
                        | "struct" | "enum" | "type" | "macro" => return false,
                        // `union` is also a legal field name.
                        "union" if matches!(parts.peek(), Some(TokenTree::Ident(_))) => return false,
                        _ => {}
                    }
                }
                TokenTree::Punct(mark) if mark.as_char() == '#' => {
                    let Some(TokenTree::Group(attr)) = parts.next() else { return false };
                    if attr.delimiter() != proc_macro2::Delimiter::Bracket
                        || !syn::parse2::<Ident>(attr.stream()).is_ok_and(|name| name == "trigger")
                    {
                        return false;
                    }
                }
                TokenTree::Punct(mark) if mark.as_char() == '!' => {
                    if mark.spacing() != Spacing::Joint
                        || !matches!(parts.next(), Some(TokenTree::Punct(eq)) if eq.as_char() == '=')
                    {
                        return false;
                    }
                }
                TokenTree::Punct(_) | TokenTree::Literal(_) => {}
            }
        }
        true
    }

    fn checked_codec_impl(mut block: syn::ItemImpl) -> bool {
        if !matches!(ghost_attribute(&block.attrs), Some(syn::Meta::Path(path)) if prelude(&path, "verus_verify")) {
            return false;
        }
        block.attrs.clear();
        for item in &mut block.items {
            let syn::ImplItem::Fn(method) = item else { return false };
            // Trait methods inherit their contracts. Each variant helper supplies its own.
            match (&block.trait_, ghost_attribute(&method.attrs)) {
                (Some(_), Some(syn::Meta::Path(path))) if prelude(&path, "verus_spec") => {}
                (None, Some(syn::Meta::List(spec))) if prelude(&spec.path, "verus_spec")
                    && !spec.tokens.is_empty() && ghost_expression(spec.tokens.clone()) => {}
                _ => return false,
            }
            method.attrs.clear();
        }
        let mut check = BuildChoices::default();
        check.visit_item_impl(&block);
        !check.conditional
    }

    #[derive(Default)]
    struct BuildChoices {
        conditional: bool,
    }

    impl<'ast> Visit<'ast> for BuildChoices {
        fn visit_generics(&mut self, generics: &'ast syn::Generics) {
            // A type or const parameter can shadow a record, field type or tag.
            // Borrowed packs introduce a lifetime, which still needs the attribute walk.
            if generics.where_clause.is_some()
                || generics.params.iter().any(|param| !matches!(param, syn::GenericParam::Lifetime(_)))
            {
                self.conditional = true;
            }
            syn::visit::visit_generics(self, generics);
        }

        fn visit_item(&mut self, _: &'ast syn::Item) {
            // The visitor starts at an impl or signature. A nested item can
            // introduce another module whose contents this walk never sees.
            self.conditional = true;
        }

        fn visit_attribute(&mut self, _: &'ast Attribute) {
            // An attribute macro can rewrite the executable item before compilation.
            self.conditional = true;
        }

        fn visit_stmt_macro(&mut self, stmt: &'ast syn::StmtMacro) {
            if let [attr] = stmt.attrs.as_slice()
                && attr.path().is_ident("cfg")
                && attr.parse_args::<Ident>().is_ok_and(|name| name == "verus_keep_ghost")
                && prelude(&stmt.mac.path, "proof")
                && ghost_expression(stmt.mac.tokens.clone())
            {
                return;
            }
            syn::visit::visit_stmt_macro(self, stmt);
        }

        fn visit_macro(&mut self, _: &'ast syn::Macro) {
            // A macro can hide a build choice in tokens that syn does not visit.
            self.conditional = true;
        }

        fn visit_token_stream(&mut self, _: &'ast Tokens) {
            // syn preserves some Rust syntax verbatim, without visiting its children.
            self.conditional = true;
        }
    }

    #[test]
    fn conditional_codec_operations_are_rejected_even_inside_a_method() {
        for body in [
            "mod alternate;",
            "if empty { use other::write; write(out); }",
            "match self { _ => { fn write() {} } }",
            "match self { _ => { #[cfg(verus_keep_ghost)] write(out); } }",
            "if empty { #[cfg(not(verus_keep_ghost))] return; }",
            "#[cfg_attr(verus_keep_ghost, cfg(test))] read(bytes);",
            "#[cfg_attr(verus_keep_ghost, ::vstd::prelude::verus_verify(external))] fn read() {}",
            "#[cfg_attr(verus_keep_ghost, ::vstd::prelude::verus_verify)] impl Row {}",
            "#[cfg_attr(verus_keep_ghost, ::vstd::prelude::verus_spec)] fn write() {}",
            "#[rewrite] fn write() {}",
            "if cfg!(verus_keep_ghost) { return; }",
            "become write(cfg!(verus_keep_ghost));",
            "let box select_pattern!() = value;",
            "let _: builtin #select_type(cfg!(verus_keep_ghost)) = value;",
            "#[cfg(verus_keep_ghost)] other::proof! { write(out); }",
            "#[cfg(verus_keep_ghost)] ::vstd::prelude::proof! { if ok { fn read() {} } }",
            "#[cfg(verus_keep_ghost)] ::vstd::prelude::proof! { mod alternate; }",
            "#[cfg(verus_keep_ghost)] ::vstd::prelude::proof! { assert(cfg!(test)); }",
        ] {
            let block = syn::parse_str(&format!("{{ {body} }}")).unwrap();
            let mut check = BuildChoices::default();
            check.visit_block(&block);
            assert!(check.conditional, "{body}");
        }
    }

    #[test]
    fn verification_attributes_must_cover_the_impl_and_each_method() {
        let verify = "#[cfg_attr(verus_keep_ghost, ::vstd::prelude::verus_verify)]";
        let inherit = "#[cfg_attr(verus_keep_ghost, ::vstd::prelude::verus_spec)]";
        let explicit = "#[cfg_attr(verus_keep_ghost, ::vstd::prelude::verus_spec(ensures true))]";
        for source in [
            format!("impl Committed for Row {{ {inherit} fn commit() {{}} }}"),
            format!("{verify} impl Committed for Row {{ fn commit() {{}} }}"),
            format!("{verify} impl Committed for Row {{ {explicit} fn commit() {{}} }}"),
            format!("{verify} impl Row {{ {inherit} fn write() {{}} }}"),
            format!("{verify} impl Row {{ {explicit} fn write() {{}} fn read() {{}} }}"),
            format!("{verify} impl Row {{ {explicit} {explicit} fn read() {{}} }}"),
            format!("{verify} impl<Row> ::rtdb_value::codec::Committed for Row {{ {inherit} fn commit() {{}} }}"),
            format!("{verify} impl Row where Row: Alternate {{ {explicit} fn read() {{}} }}"),
            format!("{verify} impl Row {{ {explicit} fn read<Row>() {{}} }}"),
            format!("{verify} impl Row {{ {explicit} fn write<const TAG: u8>() {{}} }}"),
            format!("{verify} impl Row {{ {explicit} fn read(#[cfg(test)] bytes: &[u8]) {{}} }}"),
            format!("{verify} impl Row {{ {explicit} fn read(bytes: builtin #select_type(cfg!(test))) {{}} }}"),
            format!("{verify} impl Row {{ #[cfg_attr(verus_keep_ghost, ::vstd::prelude::verus_spec(ensures cfg!(test)))] fn read() {{}} }}"),
            format!("{verify} impl Row {{ #[cfg_attr(verus_keep_ghost, ::vstd::prelude::verus_spec(ensures {{ mod alternate; true }}))] fn read() {{}} }}"),
        ] {
            assert!(!checked_codec_impl(syn::parse_str(&source).unwrap()), "{source}");
        }
    }

    fn codec_trait(path: &syn::Path, name: &str) -> bool {
        path.leading_colon.is_some()
            && path.segments.iter().all(|part| matches!(part.arguments, syn::PathArguments::None))
            && path.segments.iter().map(|part| &part.ident).eq(["rtdb_value", "codec", name])
    }

    #[derive(Debug, PartialEq, Eq)]
    enum GhostMethod {
        Spec(String),
        Proof(String),
    }

    fn inherent_methods(variants: usize) -> Vec<GhostMethod> {
        use GhostMethod::{Proof, Spec};

        if variants == 0 {
            return vec![Spec("__codec_pack".into()), Spec("__codec_owned".into()), Proof("__codec_alike".into())];
        }
        let mut methods = vec![
            Spec("__codec_tag".into()), Spec("__codec_same".into()), Spec("__codec_fits".into()),
            Spec("__codec_ahead".into()), Proof("__codec_first".into()),
        ];
        for index in 0..variants {
            methods.extend([
                Spec(format!("__codec_pack_{index}")),
                Spec(format!("__codec_owned_{index}")),
                Proof(format!("__codec_alike_{index}")),
            ]);
        }
        methods
    }

    fn image_methods(input: syn::parse::ParseStream<'_>) -> syn::Result<(Ident, Vec<GhostMethod>, Vec<GhostMethod>)> {
        use syn::ext::IdentExt;
        use syn::{Token, braced};

        fn ghost_methods(input: syn::parse::ParseStream<'_>) -> syn::Result<Vec<GhostMethod>> {
            let mut found = Vec::new();
            let methods;
            braced!(methods in input);
            while !methods.is_empty() {
                for attr in methods.call(Attribute::parse_outer)? {
                    if !matches!(&attr.meta, syn::Meta::Path(path)
                        if path.leading_colon.is_none()
                            && path.segments.iter().map(|part| &part.ident).eq(["verifier", "opaque"]))
                    {
                        return Err(syn::Error::new_spanned(attr, "unexpected Image method attribute"));
                    }
                }
                methods.parse::<Visibility>()?;
                let mut mode = methods.call(Ident::parse_any)?;
                if mode == "open" || mode == "closed" {
                    mode = methods.call(Ident::parse_any)?;
                }
                if mode != "spec" && mode != "proof" {
                    return Err(syn::Error::new(mode.span(), "expected a spec or proof method"));
                }
                if !methods.peek(Token![fn]) {
                    return Err(methods.error("expected fn after the ghost mode"));
                }
                let signature = methods.parse::<syn::Signature>()?;
                let mut check = BuildChoices::default();
                check.visit_signature(&signature);
                if check.conditional {
                    return Err(syn::Error::new_spanned(signature, "unexpected build choice in Image signature"));
                }
                let name = signature.ident.to_string();
                found.push(if mode == "proof" { GhostMethod::Proof(name) } else { GhostMethod::Spec(name) });
                // Only proof methods have Verus contract clauses after their Rust signature.
                let mut clauses = Tokens::new();
                while !methods.peek(syn::token::Brace) {
                    if mode != "proof" || methods.peek(Token![;]) || methods.peek(Token![fn]) {
                        return Err(methods.error("expected a ghost method body"));
                    }
                    clauses.extend([methods.parse::<TokenTree>()?]);
                }
                let body;
                braced!(body in methods);
                if !ghost_expression(clauses) || !ghost_expression(body.parse::<Tokens>()?) {
                    return Err(methods.error("unexpected item or build choice in Image expression"));
                }
            }
            Ok(found)
        }

        input.parse::<Token![impl]>()?;
        let record = input.parse::<Ident>()?;
        let inherent = ghost_methods(input)?;
        input.parse::<Token![impl]>()?;
        let path = input.parse::<syn::Path>()?;
        if !codec_trait(&path, "Image") {
            return Err(syn::Error::new_spanned(path, "expected the codec Image trait"));
        }
        input.parse::<Token![for]>()?;
        let target = input.parse::<Ident>()?;
        if target != record {
            return Err(syn::Error::new(target.span(), "Image targets another record"));
        }
        let image = ghost_methods(input)?;
        Ok((record, inherent, image))
    }

    fn implements(block: &syn::ItemImpl, record: &Ident, expected: Option<&str>) -> bool {
        matches!(&*block.self_ty, Type::Path(target) if target.qself.is_none() && target.path.is_ident(record))
            && match (&block.trait_, expected) {
                (None, None) => true,
                (Some((None, path, _)), Some(name)) => codec_trait(path, name),
                _ => false,
            }
    }

    const EXPLICIT_TAGS: &str = "pub enum Act { #[codec(tag = 255)] Start, #[codec(tag = 4)] Stop(u64) }";

    #[test]
    fn only_image_specs_and_proofs_depend_on_the_ghost_build() {
        use GhostMethod::{Proof, Spec};

        let full = (0..256).map(|at| format!("V{at},")).collect::<String>();
        let all_tags = format!("enum Act {{ {full} }}");
        for (source, variants) in [
            ("struct Row { at: u64, by: [u8; 16], more: Vec<u64> }", 0),
            ("pub struct Row(pub u64);", 0),
            ("#[codec(tag = 3)] struct Row { at: u64 }", 1),
            ("#[codec(tag = 3)] struct Row;", 1),
            ("enum Act { Start, Stop(u64) }", 2),
            ("enum Act { A, B { at: u64 }, C(u64, bool) }", 3),
            ("enum Act { #[codec(tag = 7)] A }", 1),
            (EXPLICIT_TAGS, 2),
            (all_tags.as_str(), 256),
        ] {
            let declaration = syn::parse_str::<DeriveInput>(source).unwrap();
            let tokens = canonical_codec(&declaration).unwrap();
            let file = syn::parse2::<syn::File>(tokens).unwrap_or_else(|error| panic!("{source}: {error}"));
            assert!(file.attrs.is_empty(), "{source}");
            let mut items = file.items.into_iter();
            let Some(syn::Item::Impl(marker)) = items.next() else { panic!("{source}") };
            let name = &declaration.ident;
            assert_eq!(quote!(#marker).to_string(), quote! {
                #[cfg(not(verus_keep_ghost))]
                impl ::rtdb_value::codec::Image for #name {}
            }.to_string(), "{source}");
            let Some(syn::Item::Macro(proof)) = items.next() else { panic!("{source}") };
            assert!(prelude(&proof.mac.path, "verus"), "{source}");
            assert_eq!(proof.attrs.len(), 1);
            assert!(proof.attrs[0].path().is_ident("cfg"));
            assert_eq!(proof.attrs[0].parse_args::<Ident>().unwrap(), "verus_keep_ghost");
            let (record, inherent, image) = proof.mac.parse_body_with(image_methods).unwrap();
            assert_eq!(record, declaration.ident);
            assert_eq!(inherent, inherent_methods(variants), "{source}");
            assert_eq!(image, [Spec("same".into()), Spec("fits".into()), Spec("ahead".into()), Proof("exact".into())], "{source}");
            let mut expected = Vec::new();
            if variants > 0 {
                let mut helpers = Vec::new();
                for index in 0..variants {
                    helpers.push(format!("__codec_write_{index}"));
                    helpers.push(format!("__codec_read_{index}"));
                }
                expected.push((None, helpers));
            }
            expected.push((Some("Committed"), vec!["commit".to_owned()]));
            expected.push((Some("CanonicalCodec"), vec!["restore".to_owned()]));
            assert_eq!(items.len(), expected.len(), "{source}");
            for (item, (owner, methods)) in items.zip(expected) {
                let syn::Item::Impl(block) = item else { panic!("{source}") };
                assert!(implements(&block, &record, owner), "{source}");
                let mut executable = Vec::new();
                for method in &block.items {
                    let syn::ImplItem::Fn(method) = method else { panic!("{source}") };
                    executable.push(method.sig.ident.to_string());
                }
                assert_eq!(executable, methods, "{source}");
                assert!(checked_codec_impl(block), "{source}");
            }
        }
    }

    #[test]
    fn image_writer_and_reader_use_the_declared_tag_of_each_variant() {
        let input: DeriveInput = syn::parse_str(EXPLICIT_TAGS).unwrap();
        let Data::Enum(data) = &input.data else { panic!() };
        let mut arms = TaggedArms::default();
        let openness = Openness::of(&input);
        for (tag, shape) in variant_arms(&input.ident, data).unwrap() {
            arms.push_variant(&input.ident, &openness.inherent, tag, &shape, true);
        }
        for (index, (variant, tag)) in [(quote!(Act::Start), 255u8), (quote!(Act::Stop), 4u8)].into_iter().enumerate() {
            let pack = format_ident!("__codec_pack_{index}");
            let write = format_ident!("__codec_write_{index}");
            let read = format_ident!("__codec_read_{index}");
            let pattern = quote! { #variant { .. } };
            let ahead = quote! { ::rtdb_value::codec::Image::ahead(&self.#pack(), rest) };
            assert_eq!(arms.tags[index].to_string(), quote!(#pattern => #tag).to_string());
            assert_eq!(arms.aheads[index].to_string(),
                quote!(#pattern => ::rtdb_value::codec::tagged(#tag, #ahead)).to_string());
            assert_eq!(arms.writes[index].to_string(), quote!(#pattern => self.#write(out)).to_string());
            assert_eq!(arms.reads[index].to_string(), quote!(#tag => Self::#read(__body)).to_string());

            let writer: syn::ImplItemFn = syn::parse2(arms.execs[2 * index].clone()).unwrap();
            assert_eq!(writer.sig.ident, write);
            let [syn::Stmt::Expr(syn::Expr::Match(dispatch), _)] = writer.block.stmts.as_slice() else { panic!() };
            let syn::Pat::Struct(from) = &dispatch.arms[0].pat else { panic!() };
            let source = &from.path;
            assert_eq!(quote!(#source).to_string(), variant.to_string());
            let syn::Expr::Block(body) = &*dispatch.arms[0].body else { panic!() };
            let Some(syn::Stmt::Expr(syn::Expr::Call(commit), _)) = body.block.stmts.last() else { panic!() };
            let target = &commit.func;
            let byte = &commit.args[1];
            assert_eq!(quote!(#target).to_string(), quote!(::rtdb_value::codec::tag_commit).to_string());
            assert_eq!(quote!(#byte).to_string(), quote!(#tag).to_string());

            let reader: syn::ImplItemFn = syn::parse2(arms.execs[2 * index + 1].clone()).unwrap();
            assert_eq!(reader.sig.ident, read);
            let value = reader.block.stmts.iter().find_map(|stmt| {
                let syn::Stmt::Local(local) = stmt else { return None };
                let syn::Pat::Ident(binding) = &local.pat else { return None };
                (binding.ident == "__value").then_some(&*local.init.as_ref()?.expr)
            });
            let Some(syn::Expr::Struct(to)) = value else { panic!() };
            let destination = &to.path;
            assert_eq!(quote!(#destination).to_string(), variant.to_string());
        }
    }

    fn refusal(source: &str) -> String {
        canonical_codec(&syn::parse_str(source).unwrap()).expect_err("the declaration is refused").to_string()
    }

    #[test]
    fn a_declaration_that_has_no_one_form_is_refused() {
        for (source, said) in [
            ("enum Act { #[codec(tag = 1)] A, #[codec(tag = 1)] B }", "Two variants"),
            ("enum Act { #[codec(tag = 1)] A, B }", "Either every variant"),
            ("enum Act { A, #[codec(tag = 1)] B }", "Either every variant"),
            ("enum Act { #[codec(tag = 1, tag = 2)] A }", "Expected one"),
            ("enum Act { #[codec(name = 1)] A }", "Expected one"),
            ("#[codec(tag = 1)] enum Act { A }", "The variants"),
            ("enum Act {}", "without variants"),
            ("struct Row<T> { at: T }", "concrete"),
            ("struct Row { #[codec(tag = 1)] at: u64 }", "A field has no tag"),
            ("struct Row {}", "needs a tag"),
            ("union Row { at: u64 }", "union"),
        ] {
            let found = refusal(source);
            assert!(found.contains(said), "{source}: {found}");
        }
        assert!(syn::parse_str::<DeriveInput>("enum Act { #[codec(tag = 256)] A }")
            .is_ok_and(|input| canonical_codec(&input).is_err()), "a tag is one byte");
        let wide = (0..257).map(|at| format!("V{at},")).collect::<String>();
        assert!(refusal(&format!("enum Act {{ {wide} }}")).contains("256"));
    }

    #[test]
    fn proofs_and_executable_methods_must_belong_to_the_same_record() {
        use syn::parse::Parser;

        for body in [
            "impl Row {} impl ::rtdb_value::codec::Image for Other {}",
            "impl Row {} impl ::other::codec::Image for Row {}",
            "impl Row {} impl Row {}",
        ] {
            assert!(image_methods.parse_str(body).is_err(), "{body}");
        }
        let record = format_ident!("Row");
        for body in [
            "impl ::rtdb_value::codec::Committed for Other { fn commit() {} }",
            "impl ::other::codec::Committed for Row { fn commit() {} }",
            "impl Row { fn commit() {} }",
        ] {
            let block = syn::parse_str(body).unwrap();
            assert!(!implements(&block, &record, Some("Committed")), "{body}");
        }
    }

    #[test]
    fn neither_ghost_impl_may_contain_an_executable_method() {
        use syn::parse::Parser;

        for body in [
            "impl Row { fn write() {} } impl ::rtdb_value::codec::Image for Row {}",
            "impl Row {} impl ::rtdb_value::codec::Image for Row { pub fn read() {} }",
        ] {
            let error = image_methods.parse_str(body).unwrap_err();
            assert!(error.to_string().contains("expected a spec or proof method"), "{body}");
        }
    }

    #[test]
    fn a_ghost_declaration_cannot_hide_the_next_method() {
        use syn::parse::Parser;

        for body in [
            "impl Row { spec fn pack(); fn write() {} } impl ::rtdb_value::codec::Image for Row {}",
            "impl Row {} impl ::rtdb_value::codec::Image for Row { proof fn exact() ensures true; fn read() {} }",
        ] {
            let error = image_methods.parse_str(body).unwrap_err();
            assert!(error.to_string().contains("expected a ghost method body"), "{body}");
        }
    }

    #[test]
    fn replacing_one_helper_or_changing_its_mode_does_not_preserve_the_codec_proofs() {
        use syn::parse::Parser;

        for replacement in ["proof fn unrelated() {}", "spec fn __codec_alike() {}"] {
            let body = format!(
                "impl Row {{ spec fn __codec_pack() {{}} spec fn __codec_owned() {{}} {replacement} }}
                 impl ::rtdb_value::codec::Image for Row {{}}"
            );
            let (_, inherent, _) = image_methods.parse_str(&body).unwrap();
            assert_ne!(inherent, inherent_methods(0), "{body}");
        }
    }

    #[test]
    fn ghost_expressions_cannot_hide_items_or_build_choices() {
        use syn::parse::Parser;

        assert!(ghost_expression(quote! { forall|i: int| #[trigger] f(i) != 0 }));
        assert!(ghost_expression(quote! { Self { union: value, r#type: tag } }));
        for method in [
            "spec fn pack() { mod alternate; }",
            "proof fn exact() { if ok { use other::pack; } }",
            "proof fn exact() { union Bits { raw: u64 } }",
            "proof fn exact() ensures ({ type Tag = u8; true }), {}",
            "spec fn pack() { match self { _ => { fn write() {} } } }",
            "proof fn exact() { if ok { const CUT: u64 = 0; } }",
            "proof fn exact() ensures check(cfg!(test)), {}",
            "proof fn exact() { #[cfg(test)] reveal(pack); }",
        ] {
            let body = format!("impl Row {{ {method} }} impl ::rtdb_value::codec::Image for Row {{}}");
            let error = image_methods.parse_str(&body).unwrap_err();
            assert!(error.to_string().contains("unexpected item or build choice in Image expression"), "{method}");
        }
    }

    #[test]
    fn ghost_signatures_reject_nested_build_choices() {
        use syn::parse::Parser;

        for body in [
            "impl Row { spec fn pack<Row>() {} } impl ::rtdb_value::codec::Image for Row {}",
            "impl Row { spec fn pack<#[cfg(test)] 'a>(&'a self) {} } impl ::rtdb_value::codec::Image for Row {}",
            "impl Row {} impl ::rtdb_value::codec::Image for Row { proof fn exact<const TAG: u8>() {} }",
            "impl Row {} impl ::rtdb_value::codec::Image for Row { proof fn exact() where Row: Alternate {} }",
            "impl Row { spec fn pack(#[cfg(test)] v: u64) {} } impl ::rtdb_value::codec::Image for Row {}",
            "impl Row {} impl ::rtdb_value::codec::Image for Row { proof fn exact(v: select_type!()) {} }",
            "impl Row { spec fn pack() -> builtin #select_type(cfg!(test)) {} } impl ::rtdb_value::codec::Image for Row {}",
        ] {
            let error = image_methods.parse_str(body).unwrap_err();
            assert!(error.to_string().contains("unexpected build choice in Image signature"), "{body}");
        }
    }

    #[test]
    fn ghost_methods_reject_conditional_and_rewriting_attributes() {
        use syn::parse::Parser;

        for body in [
            "impl Row { #[cfg(test)] spec fn pack() {} } impl ::rtdb_value::codec::Image for Row {}",
            "impl Row {} impl ::rtdb_value::codec::Image for Row { #[rewrite] proof fn exact() {} }",
            "impl Row { #[verifier::opaque(extra)] spec fn pack() {} } impl ::rtdb_value::codec::Image for Row {}",
        ] {
            let error = image_methods.parse_str(body).unwrap_err();
            assert!(error.to_string().contains("unexpected Image method attribute"), "{body}");
        }
    }
}
