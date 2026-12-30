//  auragram - Telegram MTProto API Client Library for Rust
//  Copyright (C) 2026-present irisXDR <https://github.com/irisXDR>
//
//  This file is part of auragram.
//
//  auragram is free software: you can redistribute it and/or modify
//  it under the terms of the GNU Affero General Public License v3.0 as published
//  by the Free Software Foundation, either version 3 of the License, or
//  (at your option) any later version.
//
//  auragram is distributed in the hope that it will be useful,
//  but WITHOUT ANY WARRANTY; without even the implied warranty of
//  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
//  GNU Affero General Public License v3.0 for more details.
//
//  auragram is inspired from Pyroblack <https://github.com/eymarv/pyroblack>
//
//  You should have received a copy of the GNU Affero General Public License v3.0
//  along with auragram.  If not, see <http://www.gnu.org/licenses/>.

use anyhow::{Context, Result, anyhow, bail};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::fs;
use std::path::Path;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TypeExpr {
    Int,
    Long,
    Double,
    String,
    Bytes,
    Bool,
    True,
    Int128,
    Int256,
    Object,
    Named(String),
    Vector(Box<TypeExpr>),
    Generic(String),
    Conditional {
        group: String,
        bit: u8,
        inner: Box<TypeExpr>,
    },
    FlagsMarker(String),
}

#[derive(Clone, Debug)]
pub struct Param {
    pub name: String,
    pub ty: TypeExpr,
}

#[derive(Clone, Debug)]
pub struct Combinator {
    pub name: String,
    pub id: u32,
    pub generics: Vec<String>,
    pub params: Vec<Param>,
    pub result: TypeExpr,
}

#[derive(Clone, Debug, Default)]
pub struct Schema {
    pub constructors: Vec<Combinator>,
    pub functions: Vec<Combinator>,
}

pub fn parse_files(paths: &[impl AsRef<Path>]) -> Result<Schema> {
    let mut schema = Schema::default();
    for path in paths {
        let text = fs::read_to_string(path.as_ref())
            .with_context(|| format!("failed reading {}", path.as_ref().display()))?;
        parse_into(&text, &mut schema)
            .with_context(|| format!("failed parsing {}", path.as_ref().display()))?;
    }
    dedupe_schema(&mut schema)?;
    Ok(schema)
}

fn dedupe_schema(schema: &mut Schema) -> Result<()> {
    dedupe_combinators(&mut schema.constructors)?;
    dedupe_combinators(&mut schema.functions)?;
    Ok(())
}

fn dedupe_combinators(items: &mut Vec<Combinator>) -> Result<()> {
    let mut seen = std::collections::HashMap::new();
    let mut deduped = Vec::with_capacity(items.len());
    for item in items.drain(..) {
        if let Some(previous_id) = seen.insert(item.name.clone(), item.id) {
            if previous_id == item.id {
                continue;
            }
            bail!(
                "duplicate combinator {name} with different ids {previous_id:08x}/{id:08x}",
                name = item.name,
                previous_id = previous_id,
                id = item.id,
            );
        }
        deduped.push(item);
    }
    *items = deduped;
    Ok(())
}

pub fn parse_into(text: &str, schema: &mut Schema) -> Result<()> {
    let mut in_functions = false;
    for (line_index, original_line) in text.lines().enumerate() {
        let line_number = line_index + 1;
        let line = original_line.trim();
        if line.is_empty() || line.starts_with("//") {
            continue;
        }
        if line == "---types---" {
            in_functions = false;
            continue;
        }
        if line == "---functions---" {
            in_functions = true;
            continue;
        }
        let combinator = parse_combinator(line)
            .with_context(|| format!("line {line_number}: {line}"))?;
        if in_functions {
            schema.functions.push(combinator);
        } else {
            schema.constructors.push(combinator);
        }
    }
    Ok(())
}

fn parse_combinator(line: &str) -> Result<Combinator> {
    let (left, result_raw) = line
        .split_once('=')
        .ok_or_else(|| anyhow!("missing result separator '='"))?;
    let result_raw = result_raw.trim().trim_end_matches(';').trim();
    let mut tokens: Vec<&str> = left.split_whitespace().collect();
    if tokens.is_empty() {
        bail!("empty combinator");
    }

    let head = tokens.remove(0);
    let (name, id_hex) = head
        .split_once('#')
        .ok_or_else(|| anyhow!("missing constructor id in '{head}'"))?;
    let id = u32::from_str_radix(id_hex, 16)
        .with_context(|| format!("invalid constructor id '{id_hex}'"))?;

    let mut generics = Vec::new();
    let mut params = Vec::new();
    for token in tokens {
        if token.starts_with('{') && token.ends_with('}') {
            let inner = token.trim_start_matches('{').trim_end_matches('}');
            let generic = inner
                .split_once(':')
                .map(|(name, _)| name.trim())
                .ok_or_else(|| anyhow!("invalid generic parameter '{token}'"))?;
            generics.push(generic.to_string());
            continue;
        }
        let (name, raw_ty) = token
            .split_once(':')
            .ok_or_else(|| anyhow!("parameter missing ':' in '{token}'"))?;
        let ty = if raw_ty == "#" {
            TypeExpr::FlagsMarker(name.to_string())
        } else {
            parse_type(raw_ty)?
        };
        params.push(Param {
            name: name.to_string(),
            ty,
        });
    }

    Ok(Combinator {
        name: name.to_string(),
        id,
        generics,
        params,
        result: parse_type(result_raw)?,
    })
}

fn parse_type(raw: &str) -> Result<TypeExpr> {
    if raw == "#" {
        return Ok(TypeExpr::FlagsMarker("flags".into()));
    }
    if let Some((condition, inner_raw)) = raw.split_once('?') {
        let (group, bit_raw) = condition
            .split_once('.')
            .ok_or_else(|| anyhow!("invalid conditional type '{raw}'"))?;
        let bit = bit_raw.parse::<u8>().context("invalid conditional bit")?;
        return Ok(TypeExpr::Conditional {
            group: group.to_string(),
            bit,
            inner: Box::new(parse_type(inner_raw)?),
        });
    }
    if let Some(inner) = raw.strip_prefix('!') {
        return Ok(TypeExpr::Generic(inner.to_string()));
    }
    if let Some(inner) = generic_inner(raw, "Vector").or_else(|| generic_inner(raw, "vector")) {
        return Ok(TypeExpr::Vector(Box::new(parse_type(inner)?)));
    }
    Ok(match raw {
        "int" => TypeExpr::Int,
        "long" => TypeExpr::Long,
        "double" => TypeExpr::Double,
        "string" => TypeExpr::String,
        "bytes" => TypeExpr::Bytes,
        "Bool" => TypeExpr::Bool,
        "true" => TypeExpr::True,
        "int128" => TypeExpr::Int128,
        "int256" => TypeExpr::Int256,
        "Object" => TypeExpr::Object,
        other => TypeExpr::Named(other.to_string()),
    })
}

fn generic_inner<'a>(raw: &'a str, name: &str) -> Option<&'a str> {
    let rest = raw.strip_prefix(name)?;
    rest.strip_prefix('<')?.strip_suffix('>')
}

pub fn generate_rust(schema: &Schema) -> Result<String> {
    let mut out = String::new();
    write_notice(&mut out)?;
    writeln!(out)?;
    writeln!(out, "//! Generated by auragram-tl-codegen. Do not edit.")?;
    writeln!(out, "#![allow(clippy::all)]")?;
    writeln!(out, "#![allow(non_camel_case_types)]")?;
    writeln!(out, "#![allow(non_snake_case)]")?;
    writeln!(out, "#![allow(unused_variables)]")?;
    writeln!(out, "#![allow(dead_code)]")?;
    writeln!(out)?;

    let mut by_type: BTreeMap<String, Vec<&Combinator>> = BTreeMap::new();
    for ctor in &schema.constructors {
        if let TypeExpr::Named(result) = &ctor.result {
            by_type.entry(result.clone()).or_default().push(ctor);
        }
    }

    writeln!(out, "pub mod types {{")?;
    writeln!(out, "    pub mod ctor {{")?;
    for ctor in &schema.constructors {
        generate_combinator(&mut out, ctor, true, "        ")?;
    }
    writeln!(out, "    }}")?;
    writeln!(out)?;

    for (type_name, ctors) in &by_type {
        generate_enum(&mut out, type_name, ctors)?;
    }
    writeln!(out, "}}")?;
    writeln!(out)?;

    writeln!(out, "pub mod functions {{")?;
    for function in &schema.functions {
        generate_combinator(&mut out, function, false, "    ")?;
    }
    writeln!(out, "}}")?;
    writeln!(out)?;

    generate_constructor_index(&mut out, schema)?;
    Ok(out)
}

/// One file of the split output, with its path relative to the output directory.
pub struct GeneratedFile {
    pub path: String,
    pub source: String,
}

/// Directory, next to `generated.rs`, that holds the parts it includes.
pub const PARTS_DIR: &str = "generated";

/// The same items as [`generate_rust`], spread over many files so that no
/// single file is too large to open, review or diff. `generated.rs` keeps the
/// module layout and pulls every part in with `include!`, so each item sits in
/// the module it always did and every path stays valid.
///
/// Parts follow the schema: one per TL namespace, and one per first letter for
/// names without a namespace, which are by far the largest group.
pub fn generate_rust_files(schema: &Schema) -> Result<Vec<GeneratedFile>> {
    let mut by_type: BTreeMap<String, Vec<&Combinator>> = BTreeMap::new();
    for ctor in &schema.constructors {
        if let TypeExpr::Named(result) = &ctor.result {
            by_type.entry(result.clone()).or_default().push(ctor);
        }
    }

    let mut ctor_parts: BTreeMap<String, String> = BTreeMap::new();
    for ctor in &schema.constructors {
        let part = ctor_parts.entry(part_name(&ctor.name)).or_default();
        generate_combinator(part, ctor, true, "")?;
    }
    let mut type_parts: BTreeMap<String, String> = BTreeMap::new();
    for (type_name, ctors) in &by_type {
        let part = type_parts.entry(part_name(type_name)).or_default();
        generate_enum(part, type_name, ctors)?;
    }
    let mut function_parts: BTreeMap<String, String> = BTreeMap::new();
    for function in &schema.functions {
        let part = function_parts.entry(part_name(&function.name)).or_default();
        generate_combinator(part, function, false, "")?;
    }
    let mut index = String::new();
    generate_constructor_index(&mut index, schema)?;

    let mut root = String::new();
    write_notice(&mut root)?;
    writeln!(root)?;
    writeln!(root, "//! Generated by auragram-tl-codegen. Do not edit.")?;
    writeln!(root, "//!")?;
    writeln!(root, "//! The items live in the files under `{PARTS_DIR}/`, which are included below.")?;
    writeln!(root, "#![allow(clippy::all)]")?;
    writeln!(root, "#![allow(non_camel_case_types)]")?;
    writeln!(root, "#![allow(non_snake_case)]")?;
    writeln!(root, "#![allow(unused_variables)]")?;
    writeln!(root, "#![allow(dead_code)]")?;
    writeln!(root)?;
    writeln!(root, "pub mod types {{")?;
    writeln!(root, "    pub mod ctor {{")?;
    for part in ctor_parts.keys() {
        writeln!(root, "        include!(\"{PARTS_DIR}/ctor/{part}.rs\");")?;
    }
    writeln!(root, "    }}")?;
    writeln!(root)?;
    for part in type_parts.keys() {
        writeln!(root, "    include!(\"{PARTS_DIR}/types/{part}.rs\");")?;
    }
    writeln!(root, "}}")?;
    writeln!(root)?;
    writeln!(root, "pub mod functions {{")?;
    for part in function_parts.keys() {
        writeln!(root, "    include!(\"{PARTS_DIR}/functions/{part}.rs\");")?;
    }
    writeln!(root, "}}")?;
    writeln!(root)?;
    writeln!(root, "include!(\"{PARTS_DIR}/constructor_ids.rs\");")?;

    let mut files = vec![GeneratedFile {
        path: format!("{PARTS_DIR}.rs"),
        source: root,
    }];
    for (dir, parts) in [("ctor", ctor_parts), ("types", type_parts), ("functions", function_parts)] {
        for (part, items) in parts {
            files.push(GeneratedFile {
                path: format!("{PARTS_DIR}/{dir}/{part}.rs"),
                source: part_source(&items)?,
            });
        }
    }
    files.push(GeneratedFile {
        path: format!("{PARTS_DIR}/constructor_ids.rs"),
        source: part_source(&index)?,
    });
    Ok(files)
}

fn write_notice(out: &mut String) -> Result<()> {
    for line in include_str!("generated_notice.txt").lines() {
        writeln!(out, "{line}")?;
    }
    Ok(())
}

/// A part is included into the middle of a module, so it can carry the notice
/// and plain comments but no inner attributes or `//!` documentation.
fn part_source(items: &str) -> Result<String> {
    let mut out = String::new();
    write_notice(&mut out)?;
    writeln!(out)?;
    writeln!(out, "// Generated by auragram-tl-codegen. Do not edit.")?;
    writeln!(out, "// Included by ../../{PARTS_DIR}.rs; not a module of its own.")?;
    writeln!(out)?;
    out.push_str(items);
    Ok(out)
}

/// File a TL name belongs to: its namespace (`messages.sendMessage` goes to
/// `messages`), or `base_<first letter>` when it has none.
fn part_name(tl_name: &str) -> String {
    match tl_name.split_once('.') {
        Some((namespace, _)) => namespace.to_ascii_lowercase(),
        None => {
            let first = tl_name.chars().next().unwrap_or('x').to_ascii_lowercase();
            format!("base_{first}")
        }
    }
}

fn generate_enum(out: &mut String, type_name: &str, ctors: &[&Combinator]) -> Result<()> {
    let enum_name = rust_type_name(type_name);
    writeln!(out, "    #[derive(Clone, Debug, PartialEq)]")?;
    writeln!(out, "    pub enum {enum_name} {{")?;
    for ctor in ctors {
        writeln!(
            out,
            "        {}(ctor::{}),",
            rust_variant_name(&ctor.name),
            rust_type_name(&ctor.name)
        )?;
    }
    writeln!(out, "    }}")?;
    writeln!(out)?;

    for ctor in ctors {
        let struct_name = rust_type_name(&ctor.name);
        let variant = rust_variant_name(&ctor.name);
        writeln!(out, "    impl From<ctor::{struct_name}> for {enum_name} {{")?;
        writeln!(
            out,
            "        fn from(value: ctor::{struct_name}) -> Self {{ Self::{variant}(value) }}"
        )?;
        writeln!(out, "    }}")?;
    }
    writeln!(out)?;

    writeln!(out, "    impl crate::TlWrite for {enum_name} {{")?;
    writeln!(out, "        fn write_body(&self, out: &mut Vec<u8>) {{")?;
    writeln!(out, "            match self {{")?;
    for ctor in ctors {
        writeln!(
            out,
            "                Self::{}(value) => crate::TlObject::write_object(value, out),",
            rust_variant_name(&ctor.name)
        )?;
    }
    writeln!(out, "            }}")?;
    writeln!(out, "        }}")?;
    writeln!(out, "    }}")?;
    writeln!(out)?;

    writeln!(out, "    impl crate::TlRead for {enum_name} {{")?;
    writeln!(
        out,
        "        fn read_body(cur: &mut &[u8]) -> crate::TlResult<Self> {{"
    )?;
    writeln!(
        out,
        "            let constructor_id = <u32 as crate::TlRead>::read_body(cur)?;"
    )?;
    writeln!(out, "            match constructor_id {{")?;
    for ctor in ctors {
        let struct_name = rust_type_name(&ctor.name);
        writeln!(
            out,
            "                x if x == <ctor::{struct_name} as crate::TlObject>::CONSTRUCTOR_ID => Ok(Self::{}(<ctor::{struct_name} as crate::TlRead>::read_body(cur)?)),",
            rust_variant_name(&ctor.name)
        )?;
    }
    writeln!(
        out,
        "                actual => Err(crate::TlError::UnknownConstructor(actual, \"{enum_name}\")),"
    )?;
    writeln!(out, "            }}")?;
    writeln!(out, "        }}")?;
    writeln!(out, "    }}")?;
    writeln!(out)?;
    Ok(())
}

fn generate_combinator(
    out: &mut String,
    ctor: &Combinator,
    in_ctor_module: bool,
    indent: &str,
) -> Result<()> {
    let struct_name = rust_type_name(&ctor.name);
    let generics = if ctor.generics.is_empty() {
        String::new()
    } else {
        format!("<{}>", ctor.generics.join(", "))
    };

    writeln!(out, "{indent}#[derive(Clone, Debug, PartialEq)]")?;
    writeln!(out, "{indent}pub struct {struct_name}{generics} {{")?;
    for param in &ctor.params {
        if matches!(param.ty, TypeExpr::FlagsMarker(_)) {
            continue;
        }
        writeln!(
            out,
            "{indent}    pub {}: {},",
            rust_field_name(&param.name),
            rust_param_type(&param.ty, in_ctor_module)
        )?;
    }
    writeln!(out, "{indent}}}")?;
    writeln!(out)?;

    let write_bounds = bounds_for_generics(&ctor.generics, "crate::TlObject");
    writeln!(
        out,
        "{indent}impl{generics} crate::TlWrite for {struct_name}{generics} {write_bounds}{{"
    )?;
    writeln!(
        out,
        "{indent}    fn write_body(&self, out: &mut Vec<u8>) {{"
    )?;
    generate_write_body(out, ctor, in_ctor_module, indent)?;
    writeln!(out, "{indent}    }}")?;
    writeln!(out, "{indent}}}")?;
    writeln!(out)?;

    let read_bounds = bounds_for_generics(&ctor.generics, "crate::TlRead");
    writeln!(
        out,
        "{indent}impl{generics} crate::TlRead for {struct_name}{generics} {read_bounds}{{"
    )?;
    writeln!(
        out,
        "{indent}    fn read_body(cur: &mut &[u8]) -> crate::TlResult<Self> {{"
    )?;
    generate_read_body(out, ctor, in_ctor_module, indent)?;
    writeln!(out, "{indent}    }}")?;
    writeln!(out, "{indent}}}")?;
    writeln!(out)?;

    writeln!(
        out,
        "{indent}impl{generics} crate::TlObject for {struct_name}{generics} {write_bounds}{{"
    )?;
    writeln!(
        out,
        "{indent}    const CONSTRUCTOR_ID: u32 = 0x{:08x};",
        ctor.id
    )?;
    writeln!(out, "{indent}}}")?;
    writeln!(out)?;
    Ok(())
}

fn generate_write_body(
    out: &mut String,
    ctor: &Combinator,
    in_ctor_module: bool,
    indent: &str,
) -> Result<()> {
    let groups = flag_groups(ctor);
    for group in &groups {
        let mutable = if ctor.params.iter().any(|param| {
            matches!(&param.ty, TypeExpr::Conditional { group: cond_group, .. } if cond_group == group)
        }) {
            "mut "
        } else {
            ""
        };
        writeln!(out, "{indent}        let {mutable}{group}: u32 = 0;")?;
        for param in &ctor.params {
            if let TypeExpr::Conditional {
                group: cond_group,
                bit,
                inner,
            } = &param.ty
            {
                if cond_group != group {
                    continue;
                }
                let field = rust_field_name(&param.name);
                if matches!(**inner, TypeExpr::True) {
                    writeln!(
                        out,
                        "{indent}        if self.{field} {{ {group} |= 1u32 << {bit}; }}"
                    )?;
                } else {
                    writeln!(
                        out,
                        "{indent}        if self.{field}.is_some() {{ {group} |= 1u32 << {bit}; }}"
                    )?;
                }
            }
        }
    }

    for param in &ctor.params {
        let field = rust_field_name(&param.name);
        match &param.ty {
            TypeExpr::FlagsMarker(group) => {
                writeln!(
                    out,
                    "{indent}        <u32 as crate::TlWrite>::write_body(&{group}, out);"
                )?;
            }
            TypeExpr::Conditional { inner, .. } if matches!(**inner, TypeExpr::True) => {}
            TypeExpr::Conditional { inner, .. } => {
                writeln!(out, "{indent}        if let Some(value) = &self.{field} {{")?;
                generate_write_value(out, inner, "value", in_ctor_module, indent, "            ")?;
                writeln!(out, "{indent}        }}")?;
            }
            ty => generate_write_value(
                out,
                ty,
                &format!("&self.{field}"),
                in_ctor_module,
                indent,
                "        ",
            )?,
        }
    }
    Ok(())
}

fn generate_write_value(
    out: &mut String,
    ty: &TypeExpr,
    value: &str,
    in_types: bool,
    indent: &str,
    extra: &str,
) -> Result<()> {
    if matches!(ty, TypeExpr::Object) {
        writeln!(out, "{indent}{extra}out.extend_from_slice({value});")?;
        return Ok(());
    }
    if matches!(ty, TypeExpr::Generic(_)) {
        writeln!(
            out,
            "{indent}{extra}crate::TlObject::write_object({value}, out);"
        )?;
        return Ok(());
    }
    let rust_ty = rust_param_type(ty, in_types);
    writeln!(
        out,
        "{indent}{extra}<{rust_ty} as crate::TlWrite>::write_body({value}, out);"
    )?;
    Ok(())
}

fn generate_read_body(
    out: &mut String,
    ctor: &Combinator,
    in_types: bool,
    indent: &str,
) -> Result<()> {
    let mut field_names = Vec::new();
    for param in &ctor.params {
        let field = rust_field_name(&param.name);
        match &param.ty {
            TypeExpr::FlagsMarker(group) => {
                writeln!(
                    out,
                    "{indent}        let {group} = <u32 as crate::TlRead>::read_body(cur)?;"
                )?;
            }
            TypeExpr::Conditional { group, bit, inner } => {
                field_names.push(field.clone());
                if matches!(**inner, TypeExpr::True) {
                    writeln!(
                        out,
                        "{indent}        let {field} = ({group} & (1u32 << {bit})) != 0;"
                    )?;
                } else {
                    let inner_ty = rust_inner_type(inner, in_types);
                    let rust_ty = if matches!(**inner, TypeExpr::Named(_)) {
                        format!("Box<{inner_ty}>")
                    } else {
                        inner_ty
                    };
                    writeln!(
                        out,
                        "{indent}        let {field} = if ({group} & (1u32 << {bit})) != 0 {{ Some(<{rust_ty} as crate::TlRead>::read_body(cur)?) }} else {{ None }};"
                    )?;
                }
            }
            ty => {
                field_names.push(field.clone());
                if matches!(ty, TypeExpr::Object) {
                    writeln!(out, "{indent}        let {field} = cur.to_vec();")?;
                    writeln!(out, "{indent}        *cur = &[];")?;
                } else {
                    let rust_ty = rust_param_type(ty, in_types);
                    writeln!(
                        out,
                        "{indent}        let {field} = <{rust_ty} as crate::TlRead>::read_body(cur)?;"
                    )?;
                }
            }
        }
    }
    writeln!(
        out,
        "{indent}        Ok(Self {{ {} }})",
        field_names.join(", ")
    )?;
    Ok(())
}

fn generate_constructor_index(out: &mut String, schema: &Schema) -> Result<()> {
    writeln!(out, "/// Constructor ids contained in this schema.")?;
    writeln!(out, "pub static CONSTRUCTOR_IDS: &[(&str, u32)] = &[")?;
    for ctor in schema.constructors.iter().chain(schema.functions.iter()) {
        writeln!(out, "    (\"{}\", 0x{:08x}),", ctor.name, ctor.id)?;
    }
    writeln!(out, "];")?;
    Ok(())
}

fn flag_groups(ctor: &Combinator) -> BTreeSet<String> {
    ctor.params
        .iter()
        .filter_map(|p| match &p.ty {
            TypeExpr::FlagsMarker(group) => Some(group.clone()),
            _ => None,
        })
        .collect()
}

fn bounds_for_generics(generics: &[String], bound: &str) -> String {
    if generics.is_empty() {
        String::new()
    } else {
        format!(
            "where {} ",
            generics
                .iter()
                .map(|g| format!("{g}: {bound}"))
                .collect::<Vec<_>>()
                .join(", ")
        )
    }
}

fn rust_param_type(ty: &TypeExpr, in_types: bool) -> String {
    match ty {
        TypeExpr::Conditional { inner, .. } => {
            if matches!(**inner, TypeExpr::True) {
                "bool".into()
            } else if matches!(**inner, TypeExpr::Named(_)) {
                format!("Option<Box<{}>>", rust_inner_type(inner, in_types))
            } else {
                format!("Option<{}>", rust_inner_type(inner, in_types))
            }
        }
        TypeExpr::Named(_) => format!("Box<{}>", rust_inner_type(ty, in_types)),
        _ => rust_inner_type(ty, in_types),
    }
}

fn rust_inner_type(ty: &TypeExpr, in_types: bool) -> String {
    match ty {
        TypeExpr::Int => "i32".into(),
        TypeExpr::Long => "i64".into(),
        TypeExpr::Double => "f64".into(),
        TypeExpr::String => "String".into(),
        TypeExpr::Bytes => "crate::primitives::TlBytes".into(),
        TypeExpr::Bool => "bool".into(),
        TypeExpr::True => "bool".into(),
        TypeExpr::Int128 => "crate::primitives::Int128".into(),
        TypeExpr::Int256 => "crate::primitives::Int256".into(),
        TypeExpr::Object => "Vec<u8>".into(),
        TypeExpr::Named(name) => {
            if name == "Vector" {
                "Vec<()>".into()
            } else {
                if in_types {
                    format!("super::{}", rust_type_name(name))
                } else {
                    format!("crate::generated::types::{}", rust_type_name(name))
                }
            }
        }
        TypeExpr::Vector(inner) => format!("Vec<{}>", rust_inner_type(inner, in_types)),
        TypeExpr::Generic(name) => name.clone(),
        TypeExpr::Conditional { inner, .. } => rust_inner_type(inner, in_types),
        TypeExpr::FlagsMarker(_) => "u32".into(),
    }
}

fn rust_type_name(name: &str) -> String {
    name.split('.')
        .map(pascal_case)
        .collect::<Vec<_>>()
        .join("")
}

fn rust_variant_name(name: &str) -> String {
    rust_type_name(name)
}

fn pascal_case(input: &str) -> String {
    let mut out = String::new();
    let mut upper = true;
    for ch in input.chars() {
        if ch == '_' {
            upper = true;
        } else if upper {
            out.extend(ch.to_uppercase());
            upper = false;
        } else {
            out.push(ch);
        }
    }
    if out.is_empty() { "X".into() } else { out }
}

fn rust_field_name(input: &str) -> String {
    let mut out = String::new();
    for (index, ch) in input.chars().enumerate() {
        if ch.is_uppercase() {
            if index != 0 {
                out.push('_');
            }
            out.extend(ch.to_lowercase());
        } else if ch == '-' {
            out.push('_');
        } else {
            out.push(ch);
        }
    }
    if out == "self" {
        return "self_".into();
    }
    match out.as_str() {
        "type" | "match" | "loop" | "move" | "ref" | "static" | "final" | "struct" | "enum"
        | "crate" | "mod" | "fn" | "use" | "where" | "in" | "box" => format!("r#{out}"),
        _ => out,
    }
}
