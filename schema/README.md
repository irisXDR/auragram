<!--
auragram - Telegram MTProto API Client Library for Rust
Copyright (C) 2026-present irisXDR <https://github.com/irisXDR>

This file is part of auragram.

auragram is free software: you can redistribute it and/or modify
it under the terms of the GNU Affero General Public License v3.0 as published
by the Free Software Foundation, either version 3 of the License, or
(at your option) any later version.

auragram is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
GNU Affero General Public License v3.0 for more details.

auragram is inspired from Pyroblack <https://github.com/eymarv/pyroblack>

You should have received a copy of the GNU Affero General Public License v3.0
along with auragram.  If not, see <http://www.gnu.org/licenses/>.
-->

# Telegram TL schema provenance

The input schema retains the Telegram Desktop and TDLib source URLs in `main_api.tl`. The same file marks the layer 228 compatibility constructors retained from PyroBlack. These references are preserved in the published `auragram` source archive.

auragram's AGPLv3 licensing does not change the license of upstream material. See each upstream repository for the terms that apply to its contributions. The GPLv3 and LGPLv3 texts in `LICENSES/` are retained for material previously distributed under those terms, not as an alternative license for new auragram code.

## Regenerating the Rust types

`src/tl/generated.rs` and the files under `src/tl/generated/` are written by the generator in `examples/tl-codegen`. The schema files are read in this order, and the output is formatted with rustfmt:

```sh
cargo run --example tl-codegen -- schema/auth_key.tl schema/sys_msgs.tl schema/main_api.tl --out-dir src/tl | xargs rustfmt --edition 2024
```

`generated.rs` only declares the modules and includes the parts. There is one part per TL namespace, and one per first letter for names without a namespace. The `generated` directory is rebuilt on every run, so do not keep hand-written files in it.

