//! rustc workspace wrapper for the authorization call-graph gate.
//!
//! The exporter uses resolved MIR definitions and owned argument types.
//! Calls whose targets cannot be fixed by the compiler remain explicit OPEN candidates.
//! A drop becomes edges to the destructors its type's drop glue can run, and stays open only where that set is not
//! fixed by the compiled types.
//! Every ADT named in a call's generic arguments flows into the callee, and each foreign callee names its crate, so
//! the checker can follow the trait methods external code calls on workspace types.
//! Every definition is keyed by its canonical crate-qualified path, so a caller in one crate and the callee's own
//! export name the same definition.

#![feature(rustc_private)]

extern crate rustc_abi;
extern crate rustc_driver;
extern crate rustc_hir;
extern crate rustc_interface;
extern crate rustc_middle;

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, hash_map::Entry},
    env,
    fmt::Write as _,
    fs,
    path::PathBuf,
    process::ExitCode,
};

use rustc_abi::ExternAbi;
use rustc_driver::{Callbacks, Compilation};
use rustc_hir::{CoroutineDesugaring, CoroutineKind, CoroutineSource, def::DefKind, def_id::{DefId, LOCAL_CRATE}};
use rustc_interface::interface::Compiler;
use rustc_middle::{
    mir::{AggregateKind, Body, Operand, Rvalue, StatementKind, TerminatorKind},
    ty::{
        self, Instance, InstanceKind, Ty, TyCtxt, TypeVisitableExt, TypingEnv,
        print::{with_no_trimmed_paths, with_no_visible_paths, with_resolve_crate_name},
    },
};

struct Export {
    output: PathBuf,
    features: BTreeSet<String>,
}

impl Callbacks for Export {
    fn after_analysis<'tcx>(&mut self, _: &Compiler, tcx: TyCtxt<'tcx>) -> Compilation {
        let name = tcx.crate_name(LOCAL_CRATE).to_string();
        // Cargo names every build-script target `build_script_*`. A build script runs on the build host and is not
        // linked into the audited artifact.
        if name.starts_with("build_script_") {
            return Compilation::Continue;
        }
        let keys = Keys::new(tcx);
        let mut functions = BTreeMap::new();
        for &definition in tcx.mir_keys(()) {
            let definition = definition.to_def_id();
            if matches!(tcx.def_kind(definition), DefKind::Fn | DefKind::AssocFn | DefKind::Closure)
                && tcx.is_mir_available(definition)
            {
                let symbol = keys.of(definition);
                let previous = functions.insert(symbol, inspect(&keys, definition));
                assert!(previous.is_none(), "authorization graph has ambiguous MIR definition keys");
            }
        }

        let mut out = String::new();
        writeln!(out, "{{\"crate\":{},\"features\":{},\"functions\":{{", quoted(&name), array(&self.features)).unwrap();
        for (index, (symbol, node)) in functions.into_iter().enumerate() {
            if index != 0 { out.push_str(",\n"); }
            let implements = node.implements.as_ref().map_or_else(|| "null".to_owned(), |value| quoted(value));
            let async_body = node.async_body.as_ref().map_or_else(|| "null".to_owned(), |(body, captures)| {
                format!("{{\"symbol\":{},\"owned\":{}}}", quoted(body), array(captures))
            });
            write!(out, "{}:{{\"exported\":{},\"c_abi\":{},\"implements\":{implements},\"self_types\":{},\"owned_args\":{},\"async_body\":{async_body},\"constructs\":{},\"calls\":{},\"crates\":{},\"flows\":{},\"unresolved\":{}}}",
                quoted(&symbol), node.exported, node.c_abi, array(&node.self_types), array(&node.owned_args), array(&node.constructs),
                array(&node.edges.calls), object(&node.edges.crates), array(&node.flows), array(&node.unresolved)).unwrap();
        }
        out.push_str("}}\n");
        let stem = format!("{name}-{}", std::process::id());
        fs::write(self.output.join(format!("{stem}.json")), out).expect("write authorization MIR graph");
        Compilation::Continue
    }
}

/// Names definitions by the path `def_path_str` prints with the crate name and without re-export or trimmed paths.
/// That path is not unique inside anonymous scopes: serde derives expand in `const _` blocks, where two visitor
/// methods can print the same path. A local definition whose path another local definition shares is suffixed with
/// `@` and its full disambiguated definition path, which is unique in the crate and stable across compilations.
/// A reference from another crate to such a definition stays an unresolved external edge.
struct Keys<'tcx> {
    tcx: TyCtxt<'tcx>,
    shared: HashSet<DefId>,
}

impl<'tcx> Keys<'tcx> {
    fn new(tcx: TyCtxt<'tcx>) -> Self {
        let mut first = HashMap::new();
        let mut shared = HashSet::new();
        for definition in tcx.iter_local_def_id() {
            let definition = definition.to_def_id();
            if matches!(tcx.def_kind(definition),
                DefKind::Fn | DefKind::AssocFn | DefKind::Closure | DefKind::Struct | DefKind::Enum | DefKind::Union)
            {
                match first.entry(readable(tcx, definition)) {
                    Entry::Vacant(slot) => { slot.insert(definition); }
                    Entry::Occupied(slot) => {
                        shared.insert(*slot.get());
                        shared.insert(definition);
                    }
                }
            }
        }
        Self { tcx, shared }
    }

    fn of(&self, definition: DefId) -> String {
        let path = readable(self.tcx, definition);
        if self.shared.contains(&definition) {
            let exact = self.tcx.def_path(definition).to_string_no_crate_verbose();
            format!("{path}@{}{exact}", self.tcx.crate_name(definition.krate))
        } else {
            path
        }
    }

    fn of_type(&self, ty: Ty<'tcx>) -> String {
        let ty::Adt(definition, args) = *ty.kind() else { return printed(|| ty.to_string()) };
        let name = self.of(definition.did());
        let arguments: Vec<_> = args.iter().filter_map(|arg| match arg.kind() {
            ty::GenericArgKind::Type(ty) => Some(self.of_type(ty)),
            ty::GenericArgKind::Const(value) => Some(printed(|| value.to_string())),
            ty::GenericArgKind::Lifetime(_) => None,
        }).collect();
        if arguments.is_empty() { name } else { format!("{name}<{}>", arguments.join(",")) }
    }
}

fn printed(print: impl FnOnce() -> String) -> String {
    with_resolve_crate_name!(with_no_visible_paths!(with_no_trimmed_paths!(print())))
}

fn readable(tcx: TyCtxt<'_>, definition: DefId) -> String {
    printed(|| tcx.def_path_str(definition))
}

#[derive(Default)]
struct Node {
    exported: bool,
    c_abi: bool,
    implements: Option<String>,
    /// The ADTs named by the self type of the trait implementation this method belongs to.
    self_types: BTreeSet<String>,
    owned_args: BTreeSet<String>,
    /// Only the compiler-generated body of an async fn and the ADTs it captures by value.
    async_body: Option<(String, BTreeSet<String>)>,
    constructs: BTreeSet<String>,
    edges: Edges,
    /// The ADTs named by the generic arguments of this function's calls.
    flows: BTreeSet<String>,
    unresolved: BTreeSet<String>,
}

/// Callees, and the defining crate of each callee outside this crate.
#[derive(Default)]
struct Edges {
    calls: BTreeSet<String>,
    crates: BTreeMap<String, String>,
}

impl Edges {
    fn add(&mut self, keys: &Keys<'_>, definition: DefId) {
        let key = keys.of(definition);
        if !definition.is_local() {
            self.crates.insert(key.clone(), keys.tcx.crate_name(definition.krate).to_string());
        }
        self.calls.insert(key);
    }
}

fn inspect<'tcx>(keys: &Keys<'tcx>, definition: DefId) -> Node {
    let tcx = keys.tcx;
    let body = tcx.optimized_mir(definition);
    let env = TypingEnv::post_analysis(tcx, definition);
    let mut dropped = HashSet::new();
    let mut node = Node {
        exported: tcx.codegen_fn_attrs(definition).contains_extern_indicator(),
        c_abi: matches!(tcx.def_kind(definition), DefKind::Fn | DefKind::AssocFn)
            && matches!(tcx.fn_sig(definition).instantiate_identity().skip_binder().abi(), ExternAbi::C { .. }),
        implements: tcx.opt_associated_item(definition).and_then(|item| item.trait_item_def_id())
            .map(|item| keys.of(item)),
        ..Node::default()
    };
    if node.implements.is_some() && let Some(implementation) = tcx.impl_of_assoc(definition) {
        adts(keys, tcx.type_of(implementation).instantiate_identity().skip_normalization(), &mut node.self_types);
    }
    for arg in body.args_iter() {
        let ty = body.local_decls[arg].ty;
        if matches!(ty.kind(), ty::Adt(..)) {
            node.owned_args.insert(keys.of_type(ty));
        }
    }

    for (index, block) in body.basic_blocks.iter().enumerate() {
        if let Some(terminator) = &block.terminator {
            match &terminator.kind {
                TerminatorKind::Call { func, .. } | TerminatorKind::TailCall { func, .. } => {
                    let args = match *func.ty(&body.local_decls, tcx).kind() {
                        ty::FnDef(_, args) => Some(args),
                        _ => None,
                    };
                    if let Some(args) = args {
                        for ty in args.types() {
                            adts(keys, ty, &mut node.flows);
                            for method in dynamic_methods(keys, ty) {
                                node.unresolved.insert(format!("bb{index}:dispatch:{method}"));
                            }
                        }
                    }
                    match callee(keys, env, body, func) {
                        Ok(definition) => {
                            node.edges.add(keys, definition);
                            // External code can drop values of the types it is instantiated with.
                            if let Some(args) = args && !definition.is_local() {
                                for ty in args.types() {
                                    destructors(keys, env, ty, &mut dropped, &mut node.edges, &mut |open| {
                                        node.unresolved.insert(format!("bb{index}:drop:{open}"));
                                    });
                                }
                            }
                        }
                        Err(kind) => { node.unresolved.insert(format!("bb{index}:{kind}")); }
                    }
                }
                TerminatorKind::Drop { place, .. } => {
                    let ty = place.ty(&body.local_decls, tcx).ty;
                    destructors(keys, env, ty, &mut dropped, &mut node.edges, &mut |open| {
                        node.unresolved.insert(format!("bb{index}:drop:{open}"));
                    });
                }
                TerminatorKind::InlineAsm { .. } => { node.unresolved.insert(format!("bb{index}:asm")); }
                _ => {}
            }
        }
        for statement in &block.statements {
            let StatementKind::Assign(assignment) = &statement.kind else { continue };
            match &assignment.1 {
                Rvalue::Aggregate(kind, _) => match kind.as_ref() {
                    AggregateKind::Adt(definition, ..) => {
                        node.constructs.insert(keys.of(*definition));
                    }
                    AggregateKind::Coroutine(body, args) => {
                        node.edges.add(keys, *body);
                        if matches!(tcx.coroutine_kind(*body),
                            Some(CoroutineKind::Desugared(CoroutineDesugaring::Async, CoroutineSource::Fn)))
                            && tcx.parent(*body) == definition
                        {
                            let owned = args.as_coroutine().upvar_tys().iter()
                                .filter(|ty| matches!(ty.kind(), ty::Adt(..)))
                                .map(|ty| keys.of_type(ty)).collect();
                            node.async_body = Some((keys.of(*body), owned));
                        }
                    }
                    AggregateKind::Closure(definition, _)
                    | AggregateKind::CoroutineClosure(definition, _) => {
                        node.edges.add(keys, *definition);
                    }
                    _ => {}
                },
                Rvalue::Cast(_, value, target) => {
                    let source = value.ty(&body.local_decls, tcx);
                    if let ty::FnDef(definition, _) = *source.kind() {
                        node.edges.add(keys, definition);
                    }
                    // An unsizing coercion builds a vtable that code outside this function can call later.
                    if !is_dynamic(source) {
                        for principal in principals(*target) {
                            node.unresolved.insert(format!("bb{index}:unsize:{}:{}", tcx.crate_name(principal.krate), keys.of(principal)));
                        }
                    }
                }
                _ => {}
            }
        }
    }
    node
}

/// Adds the destructors that dropping `ty` can run: an ADT's own `Drop::drop` and those of its fields, the elements
/// of tuples, arrays and slices, and the captures of closures and coroutines.
/// A destructor defined outside this crate can drop values of its type arguments through pointers its fields do not
/// name, so those arguments are dropped too.
/// Dropping a suspended local coroutine runs the drops of its own body, so the coroutine itself is a callee.
/// A trait object, type parameter or other type whose drop glue the compiled types do not fix is reported as open.
/// `seen` spans one function body, whose drops all land in the same node.
fn destructors<'tcx>(
    keys: &Keys<'tcx>, env: TypingEnv<'tcx>, ty: Ty<'tcx>, seen: &mut HashSet<Ty<'tcx>>, edges: &mut Edges,
    open: &mut dyn FnMut(String),
) {
    let tcx = keys.tcx;
    let ty = tcx.try_normalize_erasing_regions(env, ty::Unnormalized::new(ty)).unwrap_or(ty);
    if !ty.needs_drop(tcx, env) || !seen.insert(ty) {
        return;
    }
    let mut next = Vec::new();
    match *ty.kind() {
        ty::Adt(adt, args) => {
            if let Some(destructor) = tcx.adt_destructor(adt.did()) {
                edges.add(keys, destructor.did);
                if !adt.did().is_local() {
                    next.extend(args.types());
                }
            }
            next.extend(adt.all_fields().map(|field| field.ty(tcx, args).skip_normalization()));
        }
        ty::Tuple(elements) => next.extend(elements.iter()),
        ty::Array(element, _) | ty::Slice(element) => next.push(element),
        ty::Closure(_, args) => next.extend(args.as_closure().upvar_tys().iter()),
        ty::CoroutineClosure(_, args) => next.push(args.as_coroutine_closure().tupled_upvars_ty()),
        ty::Coroutine(definition, args) if definition.is_local() => {
            edges.add(keys, definition);
            next.extend(args.as_coroutine().upvar_tys().iter());
        }
        _ => open(printed(|| ty.to_string())),
    }
    for ty in next {
        destructors(keys, env, ty, seen, edges, open);
    }
}

/// Adds every ADT that `ty` names, at any depth.
fn adts<'tcx>(keys: &Keys<'tcx>, ty: Ty<'tcx>, into: &mut BTreeSet<String>) {
    for arg in ty.walk() {
        if let ty::GenericArgKind::Type(ty) = arg.kind() && let ty::Adt(adt, _) = *ty.kind() {
            into.insert(keys.of(adt.did()));
        }
    }
}

/// The principal traits of the trait objects `ty` names, at any depth.
fn principals<'tcx>(ty: Ty<'tcx>) -> Vec<DefId> {
    ty.walk().filter_map(|arg| match arg.kind() {
        ty::GenericArgKind::Type(ty) => match *ty.kind() {
            ty::Dynamic(predicates, ..) => predicates.principal_def_id(),
            _ => None,
        },
        _ => None,
    }).collect()
}

fn is_dynamic(ty: Ty<'_>) -> bool {
    ty.walk().any(|arg| matches!(arg.kind(), ty::GenericArgKind::Type(ty) if matches!(ty.kind(), ty::Dynamic(..))))
}

/// The methods a generic callee can call through the trait objects in one of its type arguments.
fn dynamic_methods<'tcx>(keys: &Keys<'tcx>, ty: Ty<'tcx>) -> Vec<String> {
    let tcx = keys.tcx;
    principals(ty).into_iter().flat_map(|principal| tcx.associated_item_def_ids(principal).iter().copied())
        .filter(|item| matches!(tcx.def_kind(*item), DefKind::AssocFn))
        .map(|item| keys.of(item))
        .collect()
}

fn callee<'tcx>(
    keys: &Keys<'tcx>, env: TypingEnv<'tcx>, body: &Body<'tcx>, func: &Operand<'tcx>,
) -> Result<DefId, String> {
    let tcx = keys.tcx;
    let ty = func.ty(&body.local_decls, tcx);
    let ty::FnDef(definition, args) = *ty.kind() else {
        return Err(format!("indirect:{}", printed(|| ty.to_string())));
    };
    if tcx.trait_of_assoc(definition).is_none() {
        return Ok(definition);
    }
    match Instance::try_resolve(tcx, env, definition, args) {
        Ok(Some(instance)) if matches!(instance.def, InstanceKind::Item(_)) => Ok(instance.def_id()),
        _ => {
            // A trait method's first generic argument is its `Self` type.
            let receiver = args.type_at(0);
            match *receiver.kind() {
                ty::Closure(closure, _) | ty::Coroutine(closure, _) | ty::CoroutineClosure(closure, _) => Ok(closure),
                // A type parameter is instantiated at a call that names the concrete type, whose generic arguments
                // flow into that callee.
                _ if receiver.has_param() && !receiver.has_aliases() && !is_dynamic(receiver) =>
                    Err(format!("generic:{}", keys.of(definition))),
                _ => Err(format!("dispatch:{}", keys.of(definition))),
            }
        }
    }
}

fn quoted(value: &str) -> String {
    let mut out = String::from("\"");
    for character in value.chars() {
        match character {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            c if c <= '\u{001f}' => write!(out, "\\u{:04x}", u32::from(c)).unwrap(),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn object(values: &BTreeMap<String, String>) -> String {
    format!("{{{}}}", values.iter().map(|(key, value)| format!("{}:{}", quoted(key), quoted(value))).collect::<Vec<_>>().join(","))
}

fn array(values: &BTreeSet<String>) -> String {
    format!("[{}]", values.iter().map(|value| quoted(value)).collect::<Vec<_>>().join(","))
}

fn main() -> ExitCode {
    let mut args: Vec<_> = env::args().skip(1).collect();
    let output = PathBuf::from(env::var_os("RTDB_AUTHZ_MIR_OUTPUT").expect("authorization graph output directory"));
    let features = args.windows(2).filter(|pair| pair[0] == "--cfg").filter_map(|pair| {
        pair[1].strip_prefix("feature=\"")?.strip_suffix('"').map(str::to_owned)
    }).collect();
    if !args.iter().any(|arg| arg == "--sysroot" || arg.starts_with("--sysroot=")) {
        args.extend(["--sysroot".to_owned(), env::var("RTDB_AUTHZ_RUST_SYSROOT").expect("authorization graph rustc sysroot")]);
    }
    args.push("-Zmir-opt-level=0".to_owned());
    let mut export = Export { output, features };
    rustc_driver::catch_with_exit_code(|| rustc_driver::run_compiler(&args, &mut export))
}
