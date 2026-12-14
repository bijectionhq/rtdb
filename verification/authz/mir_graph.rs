//! rustc workspace wrapper for the authorization call-graph gate.
//!
//! The exporter uses resolved MIR definitions and owned argument types.
//! Calls whose targets cannot be fixed by the compiler remain explicit OPEN candidates.

#![feature(rustc_private)]

extern crate rustc_abi;
extern crate rustc_driver;
extern crate rustc_hir;
extern crate rustc_interface;
extern crate rustc_middle;

use std::{
    collections::{BTreeMap, BTreeSet},
    env,
    fmt::Write as _,
    fs,
    path::PathBuf,
    process::ExitCode,
};

use rustc_abi::ExternAbi;
use rustc_driver::{Callbacks, Compilation};
use rustc_hir::{def::DefKind, def_id::{DefId, LOCAL_CRATE}};
use rustc_interface::interface::Compiler;
use rustc_middle::{
    mir::{AggregateKind, Body, Operand, Rvalue, StatementKind, TerminatorKind},
    ty::{self, Instance, InstanceKind, Ty, TyCtxt, TypingEnv},
};

struct Export {
    output: PathBuf,
    features: BTreeSet<String>,
}

impl Callbacks for Export {
    fn after_analysis<'tcx>(&mut self, _: &Compiler, tcx: TyCtxt<'tcx>) -> Compilation {
        let name = tcx.crate_name(LOCAL_CRATE).to_string();
        let mut functions = BTreeMap::new();
        for &definition in tcx.mir_keys(()) {
            let definition = definition.to_def_id();
            if matches!(tcx.def_kind(definition), DefKind::Fn | DefKind::AssocFn | DefKind::Closure)
                && tcx.is_mir_available(definition)
            {
                let symbol = tcx.def_path_str(definition);
                let previous = functions.insert(symbol, inspect(tcx, definition));
                assert!(previous.is_none(), "authorization graph has ambiguous MIR definition paths");
            }
        }

        let mut out = String::new();
        writeln!(out, "{{\"crate\":{},\"features\":{},\"functions\":{{", quoted(&name), array(&self.features)).unwrap();
        for (index, (symbol, node)) in functions.into_iter().enumerate() {
            if index != 0 { out.push_str(",\n"); }
            let implements = node.implements.as_ref().map_or_else(|| "null".to_owned(), |value| quoted(value));
            write!(out, "{}:{{\"exported\":{},\"c_abi\":{},\"implements\":{implements},\"owned_args\":{},\"constructs\":{},\"calls\":{},\"unresolved\":{}}}",
                quoted(&symbol), node.exported, node.c_abi, array(&node.owned_args), array(&node.constructs), array(&node.calls), array(&node.unresolved)).unwrap();
        }
        out.push_str("}}\n");
        let stem = format!("{name}-{}", std::process::id());
        fs::write(self.output.join(format!("{stem}.json")), out).expect("write authorization MIR graph");
        Compilation::Continue
    }
}

#[derive(Default)]
struct Node {
    exported: bool,
    c_abi: bool,
    implements: Option<String>,
    owned_args: BTreeSet<String>,
    constructs: BTreeSet<String>,
    calls: BTreeSet<String>,
    unresolved: BTreeSet<String>,
}

fn inspect<'tcx>(tcx: TyCtxt<'tcx>, definition: DefId) -> Node {
    let body = tcx.optimized_mir(definition);
    let env = TypingEnv::post_analysis(tcx, definition);
    let mut node = Node {
        exported: tcx.codegen_fn_attrs(definition).contains_extern_indicator(),
        c_abi: matches!(tcx.def_kind(definition), DefKind::Fn | DefKind::AssocFn)
            && matches!(tcx.fn_sig(definition).instantiate_identity().skip_binder().abi(), ExternAbi::C { .. }),
        implements: tcx.opt_associated_item(definition).and_then(|item| item.trait_item_def_id())
            .map(|item| tcx.def_path_str(item)),
        ..Node::default()
    };
    for arg in body.args_iter() {
        let ty = body.local_decls[arg].ty;
        if matches!(ty.kind(), ty::Adt(..)) {
            node.owned_args.insert(type_key(tcx, ty));
        }
    }

    for (index, block) in body.basic_blocks.iter().enumerate() {
        if let Some(terminator) = &block.terminator {
            match &terminator.kind {
                TerminatorKind::Call { func, .. } | TerminatorKind::TailCall { func, .. } => {
                    match callee(tcx, env, body, func) {
                        Ok(definition) => { node.calls.insert(tcx.def_path_str(definition)); }
                        Err(kind) => { node.unresolved.insert(format!("bb{index}:{kind}")); }
                    }
                }
                TerminatorKind::Drop { place, .. } if place.ty(&body.local_decls, tcx).ty.needs_drop(tcx, env) => {
                    node.unresolved.insert(format!("bb{index}:drop"));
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
                        node.constructs.insert(tcx.def_path_str(*definition));
                    }
                    AggregateKind::Closure(definition, _)
                    | AggregateKind::Coroutine(definition, _)
                    | AggregateKind::CoroutineClosure(definition, _) => {
                        node.calls.insert(tcx.def_path_str(*definition));
                    }
                    _ => {}
                },
                Rvalue::Cast(_, value, _) => {
                    if let ty::FnDef(definition, _) = *value.ty(&body.local_decls, tcx).kind() {
                        node.calls.insert(tcx.def_path_str(definition));
                    }
                }
                _ => {}
            }
        }
    }
    node
}

fn type_key<'tcx>(tcx: TyCtxt<'tcx>, ty: Ty<'tcx>) -> String {
    let ty::Adt(definition, args) = *ty.kind() else { return ty.to_string() };
    let name = tcx.def_path_str(definition.did());
    let arguments: Vec<_> = args.iter().filter_map(|arg| match arg.kind() {
        ty::GenericArgKind::Type(ty) => Some(type_key(tcx, ty)),
        ty::GenericArgKind::Const(value) => Some(value.to_string()),
        ty::GenericArgKind::Lifetime(_) => None,
    }).collect();
    if arguments.is_empty() { name } else { format!("{name}<{}>", arguments.join(",")) }
}

fn callee<'tcx>(
    tcx: TyCtxt<'tcx>, env: TypingEnv<'tcx>, body: &Body<'tcx>, func: &Operand<'tcx>,
) -> Result<DefId, String> {
    let ty = func.ty(&body.local_decls, tcx);
    let ty::FnDef(definition, args) = *ty.kind() else {
        return Err(format!("indirect:{ty}"));
    };
    if tcx.trait_of_assoc(definition).is_none() {
        return Ok(definition);
    }
    match Instance::try_resolve(tcx, env, definition, args) {
        Ok(Some(instance)) if matches!(instance.def, InstanceKind::Item(_)) => Ok(instance.def_id()),
        _ => Err(format!("dispatch:{}", tcx.def_path_str(definition))),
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
