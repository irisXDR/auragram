#  auragram - Telegram MTProto API Client Library for Rust
#  Copyright (C) 2026-present irisXDR <https://github.com/irisXDR>
#
#  This file is part of auragram.
#
#  auragram is free software: you can redistribute it and/or modify
#  it under the terms of the GNU Affero General Public License v3.0 as published
#  by the Free Software Foundation, either version 3 of the License, or
#  (at your option) any later version.
#
#  auragram is distributed in the hope that it will be useful,
#  but WITHOUT ANY WARRANTY; without even the implied warranty of
#  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
#  GNU Affero General Public License v3.0 for more details.
#
#  auragram is inspired from Pyroblack <https://github.com/eymarv/pyroblack>
#
#  You should have received a copy of the GNU Affero General Public License v3.0
#  along with auragram.  If not, see <http://www.gnu.org/licenses/>.

project = "auragram"
root_doc = "index"
language = "en"
highlight_language = "rust"
extensions = ["sphinx_immaterial", "sphinx_copybutton"]
html_title = "auragram Documentation"
html_theme = "sphinx_immaterial"
html_baseurl = "https://irisxdr.github.io/Auragram/"
html_static_path = ["_static"]
html_logo = "_static/auragram.svg"
html_favicon = "_static/favicon.svg"
html_css_files = ["auragram.css"]
html_show_sourcelink = False
html_theme_options = {
    "site_url": html_baseurl,
    "repo_url": "https://github.com/irisXDR/Auragram/",
    "repo_name": "irisXDR/auragram",
    "features": ["navigation.sections", "navigation.top", "toc.follow", "search.share"],
    "palette": [
        {"media": "(prefers-color-scheme: light)", "scheme": "default",
         "toggle": {"icon": "material/brightness-7", "name": "Switch to dark mode"}},
        {"media": "(prefers-color-scheme: dark)", "scheme": "slate",
         "toggle": {"icon": "material/brightness-4", "name": "Switch to light mode"}},
    ],
}
