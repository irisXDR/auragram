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

use anyhow::{Context, Result, bail};
use std::path::PathBuf;

mod generator;

fn main() -> Result<()> {
    let mut inputs = Vec::new();
    let mut output: Option<PathBuf> = None;
    let mut output_dir: Option<PathBuf> = None;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        if arg == "--out" || arg == "-o" {
            output = Some(PathBuf::from(args.next().context("missing output path")?));
        } else if arg == "--out-dir" {
            output_dir = Some(PathBuf::from(args.next().context("missing output directory")?));
        } else {
            inputs.push(PathBuf::from(arg));
        }
    }
    if inputs.is_empty() || (output.is_some() && output_dir.is_some()) {
        bail!(
            "usage: auragram-tl-codegen <schema.tl>... --out-dir src/tl\n       \
             auragram-tl-codegen <schema.tl>... --out generated.rs   (everything in one file)"
        );
    }
    let schema = generator::parse_files(&inputs)?;
    eprintln!(
        "parsed {} constructors and {} functions",
        schema.constructors.len(),
        schema.functions.len()
    );
    if let Some(dir) = output_dir {
        return write_split(&schema, &dir);
    }
    let generated = generator::generate_rust(&schema)?;
    if let Some(output) = output {
        std::fs::write(&output, generated)
            .with_context(|| format!("failed writing {}", output.display()))?;
    } else {
        print!("{generated}");
    }
    Ok(())
}

/// Write `generated.rs` and the parts it includes under `dir`. The parts
/// directory is rebuilt from scratch so a namespace that left the schema does
/// not leave its old file behind.
fn write_split(schema: &generator::Schema, dir: &std::path::Path) -> Result<()> {
    let files = generator::generate_rust_files(schema)?;
    let parts = dir.join(generator::PARTS_DIR);
    if parts.exists() {
        std::fs::remove_dir_all(&parts)
            .with_context(|| format!("failed clearing {}", parts.display()))?;
    }
    for file in &files {
        let path = dir.join(&file.path);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("failed creating {}", parent.display()))?;
        }
        std::fs::write(&path, &file.source)
            .with_context(|| format!("failed writing {}", path.display()))?;
        // One path per line, so the list can be piped straight to rustfmt.
        println!("{}", path.display());
    }
    eprintln!("wrote {} files under {}", files.len(), dir.display());
    Ok(())
}
