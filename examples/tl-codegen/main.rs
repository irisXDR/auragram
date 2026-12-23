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
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        if arg == "--out" || arg == "-o" {
            output = Some(PathBuf::from(args.next().context("missing output path")?));
        } else {
            inputs.push(PathBuf::from(arg));
        }
    }
    if inputs.is_empty() {
        bail!("usage: auragram-tl-codegen <schema.tl>... --out generated.rs");
    }
    let schema = generator::parse_files(&inputs)?;
    eprintln!(
        "parsed {} constructors and {} functions",
        schema.constructors.len(),
        schema.functions.len()
    );
    let generated = generator::generate_rust(&schema)?;
    if let Some(output) = output {
        std::fs::write(&output, generated)
            .with_context(|| format!("failed writing {}", output.display()))?;
    } else {
        print!("{generated}");
    }
    Ok(())
}
