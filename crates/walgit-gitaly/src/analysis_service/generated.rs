//! Generated-file detection: a port of go-enry v2.9.6 `IsGenerated` (`utils.go` and
//! `data/generated.go`), which Gitaly's `CheckBlobsGenerated` calls with the blob's path and its
//! first 2048 bytes. go-enry uses Go's RE2 `regexp`; the `regex` crate accepts the same syntax.

use std::sync::LazyLock;

use regex::Regex;
use regex::bytes::Regex as BytesRegex;

/// `IsGenerated(path, content)`.
pub fn is_generated(path: &str, content: &[u8]) -> bool {
    let ext = extension(path).to_lowercase();
    if matches!(ext.as_str(), ".nib" | ".xcworkspacedata" | ".xcuserstate") {
        return true;
    }
    if name_matches(path) {
        return true;
    }
    let path = path.to_lowercase();
    CONTENT_MATCHERS.iter().any(|m| m(&path, &ext, content))
}

/// Go's `filepath.Ext`: the suffix from the last `.` of the final element, or "".
fn extension(path: &str) -> &str {
    let base_start = path.rfind('/').map_or(0, |i| i + 1);
    match path[base_start..].rfind('.') {
        Some(i) => &path[base_start + i..],
        None => "",
    }
}

/// A compiled pattern. The patterns are constants (checked by the unit tests); should one fail
/// to compile it never matches instead of taking the server down.
struct Re(Option<Regex>);
struct Bre(Option<BytesRegex>);

impl Re {
    fn is_match(&self, s: &str) -> bool {
        self.0.as_ref().is_some_and(|r| r.is_match(s))
    }
}

impl Bre {
    fn is_match(&self, s: &[u8]) -> bool {
        self.0.as_ref().is_some_and(|r| r.is_match(s))
    }
}

fn re(pattern: &str) -> Re {
    Re(Regex::new(pattern).ok())
}

fn bre(pattern: &str) -> Bre {
    Bre(BytesRegex::new(pattern).ok())
}

static NAME_REGEXES: LazyLock<Vec<Re>> = LazyLock::new(|| {
    [
        r"(?:^|\/)\.idea\/",
        r"(^Pods|\/Pods)\/",
        r"(^|\/)Carthage\/Build\/",
        r"(?i)\.designer\.(cs|vb)$",
        r"(?i)\.feature\.cs$",
        r"vendor\/([-0-9A-Za-z]+\.)+(com|edu|gov|in|me|net|org|fm|io)",
        r"(^|\/)(\w+\.)?esy.lock$",
        r"(^|\/)\.pnp\..*$",
        r".\.zep\.(?:c|h|php)$",
        r"(^|\/)flake\.lock$",
        r"(^|\/)MODULE\.bazel\.lock$",
        r"(?:^|\/)\.terraform\.lock\.hcl$",
        r"(?i)_tlb\.pas$",
        r"(?:^|\/)htmlcov\/",
        r"(?:^|.*\/)\.sqlx\/query-.+\.json$",
    ]
    .iter()
    .map(|p| re(p))
    .collect()
});

const NAME_CONTAINS: &[&str] = &["node_modules/", "Godeps/", "__generated__/"];

const NAME_ENDS_WITH: &[&str] = &[
    "Gopkg.lock",
    "glide.lock",
    "poetry.lock",
    "pdm.lock",
    "uv.lock",
    "deno.lock",
    "npm-shrinkwrap.json",
    "package-lock.json",
    "pnpm-lock.yaml",
    "composer.lock",
    "Cargo.lock",
    "Cargo.toml.orig",
    "Pipfile.lock",
];

fn name_matches(path: &str) -> bool {
    NAME_REGEXES.iter().any(|r| r.is_match(path))
        || NAME_CONTAINS.iter().any(|s| path.contains(s))
        || NAME_ENDS_WITH.iter().any(|s| path.ends_with(s))
}

type ContentMatcher = fn(&str, &str, &[u8]) -> bool;

const CONTENT_MATCHERS: &[ContentMatcher] = &[
    is_minified_file,
    has_source_map_reference,
    is_source_map,
    is_compiled_coffee_script,
    is_generated_net_docfile,
    is_generated_javascript_peg_parser,
    is_generated_postscript,
    is_generated_go,
    is_generated_protobuf_from_go,
    is_generated_protobuf,
    is_generated_javascript_protocol_buffer,
    is_generated_apache_thrift,
    is_generated_jni_header,
    is_vcr_cassette,
    is_compiled_cython_file,
    is_generated_module,
    is_generated_unity3d_meta,
    is_generated_racc,
    is_generated_jflex,
    is_generated_grammar_kit,
    is_generated_roxygen2,
    is_generated_jison,
    is_generated_grpc_cpp,
    is_generated_dart,
    is_generated_perl_ppport_header,
    is_generated_game_maker_studio,
    is_generated_gimp,
    is_generated_visual_studio6,
    is_generated_haxe,
    is_generated_html,
    is_generated_jooq,
];

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    needle.is_empty() || haystack.windows(needle.len()).any(|w| w == needle)
}

fn count(haystack: &[u8], needle: &[u8]) -> usize {
    // bytes.Count: non-overlapping occurrences.
    let mut n = 0;
    let mut i = 0;
    while i + needle.len() <= haystack.len() {
        if &haystack[i..i + needle.len()] == needle {
            n += 1;
            i += needle.len();
        } else {
            i += 1;
        }
    }
    n
}

fn can_be_minified(ext: &str) -> bool {
    ext == ".js" || ext == ".css"
}

fn is_minified_file(_: &str, ext: &str, content: &[u8]) -> bool {
    if !can_be_minified(ext) {
        return false;
    }
    let (mut chars, mut lines) = (0u64, 0u64);
    for_each_line(content, |line| {
        chars += line.len() as u64;
        lines += 1;
    });
    lines != 0 && chars / lines > 110
}

static SOURCE_MAP_REGEX: LazyLock<Bre> =
    LazyLock::new(|| bre(r"^\/[*\/][\#@] source(?:Mapping)?URL|sourceURL="));

fn has_source_map_reference(_: &str, ext: &str, content: &[u8]) -> bool {
    can_be_minified(ext)
        && get_lines(content, -2)
            .iter()
            .any(|l| SOURCE_MAP_REGEX.is_match(l))
}

static SOURCE_MAP_REGEXES: LazyLock<Vec<Bre>> = LazyLock::new(|| {
    vec![
        bre(r#"^\{"version":\d+,"#),
        bre(r"^\/\*\* Begin line maps\. \*\*\/\{"),
    ]
});

fn is_source_map(path: &str, _: &str, content: &[u8]) -> bool {
    if path.ends_with(".js.map") || path.ends_with(".css.map") {
        return true;
    }
    let first = first_line(content);
    !first.is_empty() && SOURCE_MAP_REGEXES.iter().any(|r| r.is_match(first))
}

fn is_compiled_coffee_script(_: &str, ext: &str, content: &[u8]) -> bool {
    if ext != ".js" {
        return false;
    }
    let first = first_line(content);
    let last = get_lines(content, -2);
    if last.len() < 2 {
        return false;
    }
    if first == b"(function() {" && last[1] == b"}).call(this);" && last[0].is_empty() {
        let mut score = 0;
        for_each_line(content, |line| {
            if contains(line, b"var ") {
                score += ["_fn", "_i", "_len", "_ref", "_results"]
                    .iter()
                    .map(|t| count(line, t.as_bytes()))
                    .sum::<usize>();
                score += 3 * ["__bind", "__extends", "__hasProp", "__indexOf", "__slice"]
                    .iter()
                    .map(|t| count(line, t.as_bytes()))
                    .sum::<usize>();
            }
        });
        return score >= 3;
    }
    false
}

fn is_generated_net_docfile(_: &str, ext: &str, content: &[u8]) -> bool {
    if ext != ".xml" {
        return false;
    }
    let lines: Vec<&[u8]> = content.split(|b| *b == b'\n').collect();
    if lines.len() <= 3 {
        return false;
    }
    contains(lines[1], b"<doc>")
        && contains(lines[2], b"<assembly>")
        && contains(lines[lines.len() - 2], b"</doc>")
}

static PEG_JS_REGEX: LazyLock<Bre> =
    LazyLock::new(|| bre(r"^(?:[^\/]|\/[^\*])*\/\*(?:[^\*]|\*[^\/])*Generated by PEG.js"));

fn is_generated_javascript_peg_parser(_: &str, ext: &str, content: &[u8]) -> bool {
    ext == ".js" && PEG_JS_REGEX.is_match(&get_lines(content, 5).concat())
}

static POSTSCRIPT_TYPE1_AND_42: LazyLock<Bre> =
    LazyLock::new(|| bre(r"(\n|\r\n|\r)\s*(?:currentfile eexec\s+|\/sfnts\s+\[)"));

static POSTSCRIPT_REGEXES: LazyLock<Vec<Bre>> = LazyLock::new(|| {
    vec![
        bre(r"[0-9]|draw|mpage|ImageMagick|inkscape|MATLAB"),
        bre(r"PCBNEW|pnmtops|\(Unknown\)|Serif Affinity|Filterimage -tops"),
    ]
});

fn is_generated_postscript(_: &str, ext: &str, content: &[u8]) -> bool {
    if ext != ".ps" && ext != ".eps" && ext != ".pfa" {
        return false;
    }
    if POSTSCRIPT_TYPE1_AND_42.is_match(content) {
        return true;
    }
    let Some(creator) = get_lines(content, 10)
        .into_iter()
        .find(|l| l.starts_with(b"%%Creator: "))
    else {
        return false;
    };
    if contains(creator, b"EAGLE")
        && get_lines(content, 5)
            .iter()
            .any(|l| l.starts_with(b"%%Title: EAGLE Drawing "))
    {
        return true;
    }
    POSTSCRIPT_REGEXES.iter().any(|r| r.is_match(creator))
}

fn any_line_contains(content: &[u8], n: isize, needle: &[u8]) -> bool {
    get_lines(content, n).iter().any(|l| contains(l, needle))
}

fn is_generated_go(_: &str, ext: &str, content: &[u8]) -> bool {
    ext == ".go"
        && get_lines(content, 40).len() > 1
        && any_line_contains(content, 40, b"Code generated by")
}

fn is_generated_protobuf_from_go(_: &str, ext: &str, content: &[u8]) -> bool {
    ext == ".proto"
        && get_lines(content, 20).len() > 1
        && any_line_contains(
            content,
            20,
            b"This file was autogenerated by go-to-protobuf",
        )
}

fn is_generated_protobuf(_: &str, ext: &str, content: &[u8]) -> bool {
    matches!(
        ext,
        ".py" | ".java" | ".h" | ".cc" | ".cpp" | ".m" | ".rb" | ".php"
    ) && get_lines(content, 3).len() > 1
        && any_line_contains(
            content,
            3,
            b"Generated by the protocol buffer compiler.  DO NOT EDIT!",
        )
}

fn is_generated_javascript_protocol_buffer(_: &str, ext: &str, content: &[u8]) -> bool {
    if ext != ".js" {
        return false;
    }
    let lines = get_lines(content, 6);
    lines.len() >= 6 && contains(lines[5], b"GENERATED CODE -- DO NOT EDIT!")
}

fn is_generated_apache_thrift(_: &str, ext: &str, content: &[u8]) -> bool {
    matches!(
        ext,
        ".rb" | ".py" | ".go" | ".js" | ".m" | ".java" | ".h" | ".cc" | ".cpp" | ".php"
    ) && any_line_contains(content, 6, b"Autogenerated by Thrift Compiler")
}

fn is_generated_jni_header(_: &str, ext: &str, content: &[u8]) -> bool {
    if ext != ".h" {
        return false;
    }
    let lines = get_lines(content, 2);
    lines.len() >= 2
        && contains(
            lines[0],
            b"/* DO NOT EDIT THIS FILE - it is machine generated */",
        )
        && contains(lines[1], b"#include <jni.h>")
}

fn is_vcr_cassette(_: &str, ext: &str, content: &[u8]) -> bool {
    if ext != ".yml" {
        return false;
    }
    let lines = get_lines(content, -2);
    lines.len() >= 2 && contains(lines[1], b"recorded_with: VCR")
}

/// The first line contains `needle` (for matchers that look at line 1 only).
fn first_line_contains(content: &[u8], needle: &[u8]) -> bool {
    get_lines(content, 1)
        .first()
        .is_some_and(|l| contains(l, needle))
}

fn first_line_starts_with(content: &[u8], prefix: &[u8]) -> bool {
    get_lines(content, 1)
        .first()
        .is_some_and(|l| l.starts_with(prefix))
}

fn is_compiled_cython_file(_: &str, ext: &str, content: &[u8]) -> bool {
    (ext == ".c" || ext == ".cpp") && first_line_contains(content, b"Generated by Cython")
}

fn is_generated_module(_: &str, ext: &str, content: &[u8]) -> bool {
    ext == ".mod"
        && (first_line_contains(content, b"PCBNEW-LibModule-V")
            || first_line_contains(content, b"GFORTRAN module version '"))
}

fn is_generated_unity3d_meta(_: &str, ext: &str, content: &[u8]) -> bool {
    ext == ".meta" && first_line_contains(content, b"fileFormatVersion: ")
}

fn is_generated_racc(_: &str, ext: &str, content: &[u8]) -> bool {
    if ext != ".rb" {
        return false;
    }
    let lines = get_lines(content, 3);
    lines.len() >= 3 && lines[2].starts_with(b"# This file is automatically generated by Racc")
}

fn is_generated_jflex(_: &str, ext: &str, content: &[u8]) -> bool {
    ext == ".java"
        && first_line_starts_with(content, b"/* The following code was generated by JFlex ")
}

fn is_generated_grammar_kit(_: &str, ext: &str, content: &[u8]) -> bool {
    ext == ".java"
        && first_line_contains(
            content,
            b"// This is a generated file. Not intended for manual editing.",
        )
}

fn is_generated_roxygen2(_: &str, ext: &str, content: &[u8]) -> bool {
    ext == ".rd" && first_line_contains(content, b"% Generated by roxygen2: do not edit by hand")
}

fn is_generated_jison(_: &str, ext: &str, content: &[u8]) -> bool {
    ext == ".js"
        && (first_line_contains(content, b"/* parser generated by jison ")
            || first_line_contains(content, b"/* generated by jison-lex "))
}

fn is_generated_grpc_cpp(_: &str, ext: &str, content: &[u8]) -> bool {
    matches!(ext, ".cpp" | ".hpp" | ".h" | ".cc")
        && first_line_contains(content, b"// Generated by the gRPC")
}

static DART_REGEX: LazyLock<Bre> = LazyLock::new(|| bre(r"generated code\W{2,3}do not modify"));

fn is_generated_dart(_: &str, ext: &str, content: &[u8]) -> bool {
    ext == ".dart"
        && get_lines(content, 1)
            .first()
            .is_some_and(|l| DART_REGEX.is_match(&l.to_ascii_lowercase()))
}

fn is_generated_perl_ppport_header(name: &str, _: &str, content: &[u8]) -> bool {
    if !name.ends_with("ppport.h") {
        return false;
    }
    let lines = get_lines(content, 10);
    lines.len() >= 10 && contains(lines[8], b"Automatically created by Devel::PPPort")
}

static GMS_FIRST_LINE: LazyLock<Bre> = LazyLock::new(|| bre(r"^\d\.\d\.\d.+\|\{"));
static GMS_THIRD_LINE: LazyLock<Bre> = LazyLock::new(|| bre(r#""modelName":\s*"GM"#));

fn is_generated_game_maker_studio(_: &str, ext: &str, content: &[u8]) -> bool {
    if ext != ".yy" && ext != ".yyp" {
        return false;
    }
    let lines = get_lines(content, 3);
    lines.len() >= 3 && (GMS_THIRD_LINE.is_match(lines[2]) || GMS_FIRST_LINE.is_match(lines[0]))
}

static GIMP_REGEXES: LazyLock<Vec<Bre>> = LazyLock::new(|| {
    vec![
        bre(r"\/\* GIMP [a-zA-Z0-9\- ]+ C\-Source image dump \(.+?\.c\) \*\/"),
        bre(r"\/\*  GIMP header image file format \([a-zA-Z0-9\- ]+\): .+?\.h  \*\/"),
    ]
});

fn is_generated_gimp(_: &str, ext: &str, content: &[u8]) -> bool {
    (ext == ".c" || ext == ".h")
        && get_lines(content, 1)
            .first()
            .is_some_and(|l| GIMP_REGEXES.iter().any(|r| r.is_match(l)))
}

fn is_generated_visual_studio6(_: &str, ext: &str, content: &[u8]) -> bool {
    ext == ".dsp"
        && any_line_contains(
            content,
            3,
            b"# Microsoft Developer Studio Generated Build File",
        )
}

fn is_generated_haxe(_: &str, ext: &str, content: &[u8]) -> bool {
    matches!(
        ext,
        ".js" | ".py" | ".lua" | ".cpp" | ".h" | ".java" | ".cs" | ".php"
    ) && any_line_contains(content, 3, b"Generated by Haxe")
}

static DOXYGEN_REGEX: LazyLock<Bre> =
    LazyLock::new(|| bre(r"<!--\s+Generated by Doxygen\s+[.0-9]+\s*-->"));
static HTML_META_REGEX: LazyLock<Bre> = LazyLock::new(|| bre(r"<meta(\s+[^>]+)>"));
static HTML_META_CONTENT_REGEX: LazyLock<Re> =
    LazyLock::new(|| re(r#"\s+(name|content|value)\s*=\s*("[^"]+"|'[^']+'|[^\s"']+)"#));
static ORG_MODE_REGEX: LazyLock<Re> = LazyLock::new(|| re(r"org\s+mode"));

fn is_generated_html(_: &str, ext: &str, content: &[u8]) -> bool {
    if ext != ".html" && ext != ".htm" && ext != ".xhtml" {
        return false;
    }
    let lines = get_lines(content, 30);
    if lines.len() >= 2
        && lines[..2]
            .iter()
            .any(|l| contains(l, b"<!-- Generated by pkgdown: do not edit by hand -->"))
    {
        return true;
    }
    if lines.len() > 2 && lines[2].starts_with(b"<!-- This is an automatically generated file.") {
        return true;
    }
    if lines.iter().any(|l| DOXYGEN_REGEX.is_match(l)) {
        return true;
    }
    let part: Vec<u8> = lines
        .join(&b' ')
        .to_ascii_lowercase()
        .into_iter()
        .filter(|b| *b != b'\n' && *b != b'\r')
        .collect();
    let (Some(meta), Some(attrs)) = (&HTML_META_REGEX.0, &HTML_META_CONTENT_REGEX.0) else {
        return false;
    };
    for m in meta.find_iter(&part) {
        let m = String::from_utf8_lossy(m.as_bytes());
        let (mut name, mut value, mut content) = ("", "", "");
        for caps in attrs.captures_iter(&m) {
            let (Some(k), Some(v)) = (caps.get(1), caps.get(2)) else {
                continue;
            };
            match k.as_str() {
                "name" => name = v.as_str(),
                "value" => value = v.as_str(),
                "content" => content = v.as_str(),
                _ => {}
            }
        }
        let val = if value.is_empty() { content } else { value };
        let name = name.trim_matches(['"', '\'']);
        let val = val.trim_matches(['"', '\'']);
        if name != "generator" || val.is_empty() {
            continue;
        }
        if [
            "jlatex2html",
            "latex2html",
            "groff",
            "makeinfo",
            "texi2html",
            "ronn",
        ]
        .iter()
        .any(|g| val.contains(g))
            || ORG_MODE_REGEX.is_match(val)
        {
            return true;
        }
    }
    false
}

fn is_generated_jooq(_: &str, ext: &str, content: &[u8]) -> bool {
    ext == ".java" && any_line_contains(content, 2, b"This file is generated by jOOQ.")
}

fn first_line(content: &[u8]) -> &[u8] {
    get_lines(content, 1).first().copied().unwrap_or_default()
}

/// Up to the first `n` lines; a negative `n` returns up to the last `-n` lines in reverse order.
/// Mirrors go-enry's `getLines`, including its edge cases around trailing newlines.
fn get_lines(content: &[u8], n: isize) -> Vec<&[u8]> {
    let mut result = Vec::new();
    if n < 0 {
        let want = n.unsigned_abs();
        let mut pos = content.len();
        while pos > 0 && result.len() < want {
            let nl = content[..pos].iter().rposition(|b| *b == b'\n');
            let start = nl.map_or(0, |i| i + 1);
            // Go: `if nlpos+1 < len(content)-1` with nlpos = -1 when absent.
            if (start as isize) < content.len() as isize - 1 {
                result.push(&content[start..pos]);
            }
            match nl {
                Some(i) => pos = i,
                None => break,
            }
        }
    } else {
        let want = n.unsigned_abs();
        let mut pos = 0;
        while pos < content.len() && result.len() < want {
            let end = content[pos..]
                .iter()
                .position(|b| *b == b'\n')
                .map_or(content.len(), |i| pos + i);
            result.push(&content[pos..end]);
            pos = end + 1;
        }
    }
    result
}

fn for_each_line(content: &[u8], mut cb: impl FnMut(&[u8])) {
    let mut pos = 0;
    while pos < content.len() {
        let end = content[pos..]
            .iter()
            .position(|b| *b == b'\n')
            .map_or(content.len(), |i| pos + i);
        cb(&content[pos..end]);
        pos = end + 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_patterns_compile() {
        for p in [
            r"(?:^|\/)\.idea\/",
            r"(^|\/)(\w+\.)?esy.lock$",
            r"(?:^|.*\/)\.sqlx\/query-.+\.json$",
        ] {
            Regex::new(p).unwrap();
        }
        for p in [
            r"^\/[*\/][\#@] source(?:Mapping)?URL|sourceURL=",
            r#"^\{"version":\d+,"#,
            r"^\/\*\* Begin line maps\. \*\*\/\{",
            r"^(?:[^\/]|\/[^\*])*\/\*(?:[^\*]|\*[^\/])*Generated by PEG.js",
            r"(\n|\r\n|\r)\s*(?:currentfile eexec\s+|\/sfnts\s+\[)",
            r"PCBNEW|pnmtops|\(Unknown\)|Serif Affinity|Filterimage -tops",
            r"generated code\W{2,3}do not modify",
            r"^\d\.\d\.\d.+\|\{",
            r#""modelName":\s*"GM"#,
            r"\/\* GIMP [a-zA-Z0-9\- ]+ C\-Source image dump \(.+?\.c\) \*\/",
            r"\/\*  GIMP header image file format \([a-zA-Z0-9\- ]+\): .+?\.h  \*\/",
            r"<!--\s+Generated by Doxygen\s+[.0-9]+\s*-->",
            r"<meta(\s+[^>]+)>",
        ] {
            BytesRegex::new(p).unwrap();
        }
        assert!(NAME_REGEXES.iter().all(|r| r.0.is_some()));
        assert!(HTML_META_CONTENT_REGEX.0.is_some() && ORG_MODE_REGEX.0.is_some());
        assert!(GIMP_REGEXES.iter().all(|r| r.0.is_some()));
        assert!(SOURCE_MAP_REGEXES.iter().all(|r| r.0.is_some()));
    }

    #[test]
    fn get_lines_matches_go_enry() {
        let sample = b"foo\nbar\nboomboom\nbleepbloop\n";
        let s = |v: Vec<&[u8]>| {
            v.into_iter()
                .map(|l| String::from_utf8_lossy(l).into_owned())
                .collect::<Vec<_>>()
        };
        assert_eq!(s(get_lines(sample, 1)), ["foo"]);
        assert_eq!(s(get_lines(sample, 2)), ["foo", "bar"]);
        assert_eq!(
            s(get_lines(sample, 10)),
            ["foo", "bar", "boomboom", "bleepbloop"]
        );
        assert_eq!(s(get_lines(sample, -1)), ["bleepbloop"]);
        assert_eq!(s(get_lines(sample, -2)), ["bleepbloop", "boomboom"]);
        assert_eq!(
            s(get_lines(sample, -10)),
            ["bleepbloop", "boomboom", "bar", "foo"]
        );
        assert!(first_line(b"").is_empty());
    }

    #[test]
    fn detects_by_name() {
        for path in [
            "Binary/MainMenu.nib",
            "Dummy/foo.xcworkspacedata",
            "Pods/SwiftDependency/foo.swift",
            "Dummy/Pods/ObjCDependency/foo.m",
            "src/Carthage/Build/iOS/Dependency.framework",
            "go/vendor/github.com/foo.go",
            "Dummy/foo.Designer.cs",
            "composer.lock",
            "Gopkg.lock",
            "web/node_modules/x/index.js",
            "Cargo.lock",
            "foo/package-lock.json",
            ".idea/workspace.xml",
            "x/__generated__/a.graphql.js",
            "infra/.terraform.lock.hcl",
            "a/.sqlx/query-abc.json",
        ] {
            assert!(is_generated(path, b""), "{path}");
        }
        for path in ["README.md", "src/main.rs", "Cargo.toml", "vendor/foo.go"] {
            assert!(!is_generated(path, b"hello\n"), "{path}");
        }
    }

    #[test]
    fn detects_by_content() {
        assert!(is_generated("bar.go", b"Code generated by\nfoobar\n"));
        assert!(!is_generated("bar.go", b"Code generated by"));
        assert!(!is_generated(
            "foobar.go",
            b"package main\nfunc main() {}\n"
        ));
        let long = format!("{}\n", "x".repeat(200));
        assert!(is_generated("app.min.js", long.as_bytes()));
        assert!(is_generated("APP.JS", long.as_bytes()));
        assert!(is_generated(
            "a.js",
            b"var a = 1;\n//# sourceMappingURL=a.js.map\n"
        ));
        assert!(is_generated("a.js.map", b""));
        assert!(is_generated("x.json", b"{\"version\":3,\"sources\":[]}"));
        assert!(is_generated(
            "foo_pb2.py",
            b"# Generated by the protocol buffer compiler.  DO NOT EDIT!\n# source: foo.proto\n"
        ));
        assert!(is_generated(
            "a.dart",
            b"// GENERATED CODE - DO NOT MODIFY BY HAND\n"
        ));
        assert!(is_generated(
            "doc.html",
            b"<html>\n<head>\n<meta name=\"generator\" content=\"groff -Thtml\">\n</head>\n"
        ));
        assert!(!is_generated(
            "doc.html",
            b"<html>\n<head>\n<meta name=\"author\" content=\"groff\">\n</head>\n"
        ));
        assert!(is_generated(
            "x.ps",
            b"%!PS-Adobe-3.0\n%%Creator: dvips 5.9\n"
        ));
    }
}
