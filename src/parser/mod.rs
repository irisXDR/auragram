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

use crate::tl::generated::types;

#[derive(Clone, Debug, PartialEq, Eq)]
enum EntityKind {
    Bold,
    Italic,
    Underline,
    Strike,
    Spoiler,
    Code,
    Pre(String),
    TextUrl(String),
}

#[derive(Clone, Debug)]
struct ParsedEntity {
    offset: i32,
    length: i32,
    kind: EntityKind,
}

#[derive(Clone, Debug, Default)]
pub struct ParsedText {
    pub text: String,
    pub entities: Vec<types::MessageEntity>,
}

fn utf16_len(value: &str) -> i32 {
    value.encode_utf16().count().min(i32::MAX as usize) as i32
}

fn entity(offset: i32, length: i32, kind: EntityKind) -> types::MessageEntity {
    match kind {
        EntityKind::Bold => {
            types::MessageEntity::MessageEntityBold(types::ctor::MessageEntityBold {
                offset,
                length,
            })
        }
        EntityKind::Italic => {
            types::MessageEntity::MessageEntityItalic(types::ctor::MessageEntityItalic {
                offset,
                length,
            })
        }
        EntityKind::Underline => {
            types::MessageEntity::MessageEntityUnderline(types::ctor::MessageEntityUnderline {
                offset,
                length,
            })
        }
        EntityKind::Strike => {
            types::MessageEntity::MessageEntityStrike(types::ctor::MessageEntityStrike {
                offset,
                length,
            })
        }
        EntityKind::Spoiler => {
            types::MessageEntity::MessageEntitySpoiler(types::ctor::MessageEntitySpoiler {
                offset,
                length,
            })
        }
        EntityKind::Code => {
            types::MessageEntity::MessageEntityCode(types::ctor::MessageEntityCode {
                offset,
                length,
            })
        }
        EntityKind::Pre(language) => {
            types::MessageEntity::MessageEntityPre(types::ctor::MessageEntityPre {
                offset,
                length,
                language,
            })
        }
        EntityKind::TextUrl(url) => {
            types::MessageEntity::MessageEntityTextUrl(types::ctor::MessageEntityTextUrl {
                offset,
                length,
                url,
            })
        }
    }
}

struct Segment {
    text: String,
    entities: Vec<ParsedEntity>,
    end: usize,
    closed: bool,
}

fn shift_entities(entities: &mut [ParsedEntity], shift: i32) {
    for entity in entities {
        entity.offset += shift;
    }
}

const DELIMITERS: [(&str, EntityKind); 5] = [
    ("**", EntityKind::Bold),
    ("__", EntityKind::Underline),
    ("~~", EntityKind::Strike),
    ("||", EntityKind::Spoiler),
    ("_", EntityKind::Italic),
];

fn parse_link(input: &str, start: usize) -> Option<(String, String, usize)> {
    if !input[start..].starts_with('[') {
        return None;
    }
    let label_end = input[start + 1..].find("](")? + start + 1;
    let url_end = input[label_end + 2..].find(')')? + label_end + 2;
    let label = &input[start + 1..label_end];
    let url = &input[label_end + 2..url_end];
    if label.is_empty() || url.is_empty() {
        return None;
    }
    Some((label.to_string(), url.to_string(), url_end + 1))
}

fn parse_code(input: &str, start: usize) -> Option<(String, EntityKind, usize)> {
    if input[start..].starts_with("```") {
        let after_open = start + 3;
        let close = input[after_open..].find("```")? + after_open;
        let raw = &input[after_open..close];
        let (language, body) = if let Some(newline) = raw.find('\n') {
            let first = raw[..newline].trim();
            if !first.is_empty()
                && first
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '+' || c == '#')
            {
                (first.to_string(), &raw[newline + 1..])
            } else {
                (String::new(), raw)
            }
        } else {
            (String::new(), raw)
        };
        return Some((body.to_string(), EntityKind::Pre(language), close + 3));
    }
    if input[start..].starts_with('`') {
        let after_open = start + 1;
        let close = input[after_open..].find('`')? + after_open;
        return Some((
            input[after_open..close].to_string(),
            EntityKind::Code,
            close + 1,
        ));
    }
    None
}

fn parse_segment(input: &str, start: usize, closing: Option<&str>) -> Segment {
    let mut output = String::new();
    let mut entities = Vec::new();
    let mut pos = start;
    while pos < input.len() {
        if let Some(closing) = closing {
            if input[pos..].starts_with(closing) {
                return Segment {
                    text: output,
                    entities,
                    end: pos + closing.len(),
                    closed: true,
                };
            }
        }

        let rest = &input[pos..];
        if rest.starts_with('\\') && rest.len() > 1 {
            let ch = rest[1..].chars().next().unwrap_or('\\');
            if "**__~~||`[]()\\".contains(ch) {
                output.push(ch);
                pos += 1 + ch.len_utf8();
                continue;
            }
        }

        if let Some((body, kind, end)) = parse_code(input, pos) {
            let offset = utf16_len(&output);
            let length = utf16_len(&body);
            output.push_str(&body);
            entities.push(ParsedEntity {
                offset,
                length,
                kind,
            });
            pos = end;
            continue;
        }

        if let Some((label, url, end)) = parse_link(input, pos) {
            let offset = utf16_len(&output);
            let length = utf16_len(&label);
            output.push_str(&label);
            entities.push(ParsedEntity {
                offset,
                length,
                kind: EntityKind::TextUrl(url),
            });
            pos = end;
            continue;
        }

        let mut matched = false;
        for (delimiter, kind) in DELIMITERS {
            if !rest.starts_with(delimiter) || closing == Some(delimiter) {
                continue;
            }
            let inner = parse_segment(input, pos + delimiter.len(), Some(delimiter));
            if inner.closed {
                let offset = utf16_len(&output);
                let length = utf16_len(&inner.text);
                let mut nested = inner.entities;
                shift_entities(&mut nested, offset);
                entities.extend(nested);
                entities.push(ParsedEntity {
                    offset,
                    length,
                    kind: kind.clone(),
                });
                output.push_str(&inner.text);
                pos = inner.end;
                matched = true;
                break;
            }
        }
        if matched {
            continue;
        }

        let ch = rest.chars().next().unwrap_or_default();
        output.push(ch);
        pos += ch.len_utf8();
    }
    Segment {
        text: output,
        entities,
        end: pos,
        closed: false,
    }
}

/// Parse the Markdown subset commonly used by Pyrogram users: **bold**,
/// _italic_, __underline__, ~~strike~~, ||spoiler||, `code`, ```pre``` and
/// `[text](url)`. Offsets are UTF-16 code units, matching Telegram entities.
pub fn parse_markdown(input: &str) -> ParsedText {
    let parsed = parse_segment(input, 0, None);
    let mut entities = parsed
        .entities
        .into_iter()
        .map(|value| entity(value.offset, value.length, value.kind))
        .collect::<Vec<_>>();
    entities.sort_by_key(|value| match value {
        types::MessageEntity::MessageEntityBold(value) => value.offset,
        types::MessageEntity::MessageEntityItalic(value) => value.offset,
        types::MessageEntity::MessageEntityUnderline(value) => value.offset,
        types::MessageEntity::MessageEntityStrike(value) => value.offset,
        types::MessageEntity::MessageEntitySpoiler(value) => value.offset,
        types::MessageEntity::MessageEntityCode(value) => value.offset,
        types::MessageEntity::MessageEntityPre(value) => value.offset,
        types::MessageEntity::MessageEntityTextUrl(value) => value.offset,
        _ => 0,
    });
    ParsedText {
        text: parsed.text,
        entities,
    }
}

pub fn entity_offset(value: &types::MessageEntity) -> i32 {
    match value {
        types::MessageEntity::MessageEntityBold(value) => value.offset,
        types::MessageEntity::MessageEntityItalic(value) => value.offset,
        types::MessageEntity::MessageEntityUnderline(value) => value.offset,
        types::MessageEntity::MessageEntityStrike(value) => value.offset,
        types::MessageEntity::MessageEntitySpoiler(value) => value.offset,
        types::MessageEntity::MessageEntityCode(value) => value.offset,
        types::MessageEntity::MessageEntityPre(value) => value.offset,
        types::MessageEntity::MessageEntityTextUrl(value) => value.offset,
        _ => 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_basic_markdown() {
        let parsed = parse_markdown("hello **bold** and `code` [link](https://example.com)");
        assert_eq!(parsed.text, "hello bold and code link");
        assert_eq!(parsed.entities.len(), 3);
        assert_eq!(entity_offset(&parsed.entities[0]), 6);
    }

    #[test]
    fn parses_basic_html() {
        let parsed = parse_html("hello <b>bold</b> <a href=\"https://example.com\">link</a>");
        assert_eq!(parsed.text, "hello bold link");
        assert_eq!(parsed.entities.len(), 2);
    }

    #[test]
    fn parses_nested_entities() {
        let parsed = parse_markdown("**bold _inner_**");
        assert_eq!(parsed.text, "bold inner");
        assert_eq!(parsed.entities.len(), 2);
    }
}

fn decode_html_entities(input: &str) -> String {
    let mut output = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(pos) = rest.find('&') {
        output.push_str(&rest[..pos]);
        let tail = &rest[pos..];
        let Some(semi) = tail.find(';') else {
            output.push_str(tail);
            return output;
        };
        let entity = &tail[1..semi];
        let decoded = match entity {
            "lt" => Some('<'),
            "gt" => Some('>'),
            "amp" => Some('&'),
            "quot" => Some('"'),
            "apos" => Some('\''),
            _ if entity.starts_with("#x") => u32::from_str_radix(&entity[2..], 16)
                .ok()
                .and_then(char::from_u32),
            _ if entity.starts_with('#') => {
                entity[1..].parse::<u32>().ok().and_then(char::from_u32)
            }
            _ => None,
        };
        if let Some(decoded) = decoded {
            output.push(decoded);
            rest = &tail[semi + 1..];
        } else {
            output.push('&');
            rest = &tail[1..];
        }
    }
    output.push_str(rest);
    output
}

fn html_tag_kind(name: &str, attrs: &str) -> Option<EntityKind> {
    match name {
        "b" | "strong" => Some(EntityKind::Bold),
        "i" | "em" => Some(EntityKind::Italic),
        "u" | "ins" => Some(EntityKind::Underline),
        "s" | "strike" | "del" => Some(EntityKind::Strike),
        "spoiler" | "tg-spoiler" => Some(EntityKind::Spoiler),
        "code" => Some(EntityKind::Code),
        "pre" => {
            let language = attrs
                .split_whitespace()
                .find_map(|attr| attr.strip_prefix("language=").map(str::to_string))
                .unwrap_or_default()
                .trim_matches('"')
                .to_string();
            Some(EntityKind::Pre(language))
        }
        "a" => attrs.split_whitespace().find_map(|attr| {
            attr.strip_prefix("href=")
                .map(|url| EntityKind::TextUrl(url.trim_matches('"').to_string()))
        }),
        _ => None,
    }
}

/// Parse the HTML subset supported by Telegram/Pyrogram: b/strong, i/em,
/// u/ins, s/strike/del, code, pre, a href, spoiler/tg-spoiler. Malformed tags
/// are preserved as literal text rather than causing the send path to fail.
pub fn parse_html(input: &str) -> ParsedText {
    #[derive(Clone)]
    struct OpenTag {
        name: String,
        offset: i32,
        kind: EntityKind,
    }

    let mut output = String::new();
    let mut entities = Vec::new();
    let mut stack: Vec<OpenTag> = Vec::new();
    let mut pos = 0usize;
    while pos < input.len() {
        let rest = &input[pos..];
        if !rest.starts_with('<') {
            let next = rest.find('<').unwrap_or(rest.len());
            output.push_str(&decode_html_entities(&rest[..next]));
            pos += next;
            continue;
        }
        let Some(close_angle) = rest.find('>') else {
            output.push_str(&decode_html_entities(rest));
            break;
        };
        let raw_tag = &rest[1..close_angle];
        let closing = raw_tag.starts_with('/');
        let trimmed = raw_tag.trim_start_matches('/').trim();
        let mut parts = trimmed.splitn(2, char::is_whitespace);
        let name = parts
            .next()
            .unwrap_or_default()
            .trim_end_matches('/')
            .to_ascii_lowercase();
        let attrs = parts.next().unwrap_or_default();
        if name.is_empty() {
            output.push_str(&decode_html_entities(&rest[..close_angle + 1]));
            pos += close_angle + 1;
            continue;
        }
        if closing {
            if let Some(index) = stack.iter().rposition(|tag| tag.name == name) {
                let tag = stack.remove(index);
                let length = utf16_len(&output) - tag.offset;
                if length > 0 {
                    entities.push(entity(tag.offset, length, tag.kind));
                }
            } else {
                output.push_str(&decode_html_entities(&rest[..close_angle + 1]));
            }
        } else if let Some(kind) = html_tag_kind(&name, attrs) {
            stack.push(OpenTag {
                name,
                offset: utf16_len(&output),
                kind,
            });
        }
        pos += close_angle + 1;
    }

    ParsedText {
        text: output,
        entities,
    }
}
