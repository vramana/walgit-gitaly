//! CommitLanguages: per-language byte shares of a commit's tree.
//!
//! Gitaly uses go-enry (GitHub linguist's data) plus `.gitattributes` overrides. This is a
//! smaller table of common programming and markup languages with linguist's names and colors,
//! the same vendored/documentation exclusions in spirit, and the `linguist-*` attributes.
//! Data and prose languages (JSON, YAML, Markdown, ...) are not counted, as in linguist.

use std::collections::HashMap;

use gitaly_proto::{CommitLanguagesRequest, CommitLanguagesResponse, commit_languages_response};
use tonic::Status;

use crate::commit_service_util::{RevOpts, check_revision, default_branch};
use crate::git::{self, GitDir};
use crate::state::AppState;

/// (name, color, extensions, exact file names)
const LANGUAGES: &[(&str, &str, &[&str], &[&str])] = &[
    ("Assembly", "#6E4C13", &["asm", "nasm"], &[]),
    ("Batchfile", "#C1F12E", &["bat", "cmd"], &[]),
    ("C", "#555555", &["c", "h"], &[]),
    ("C#", "#178600", &["cs", "csx"], &[]),
    (
        "C++",
        "#f34b7d",
        &["cpp", "cc", "cxx", "c++", "hpp", "hh", "hxx", "h++", "ino"],
        &[],
    ),
    ("CMake", "#DA3434", &["cmake"], &["CMakeLists.txt"]),
    ("CSS", "#663399", &["css"], &[]),
    ("Clojure", "#db5855", &["clj", "cljs", "cljc", "edn"], &[]),
    ("CoffeeScript", "#244776", &["coffee"], &[]),
    ("Crystal", "#000100", &["cr"], &[]),
    ("Cuda", "#3A4E3A", &["cu", "cuh"], &[]),
    ("D", "#ba595e", &["d"], &[]),
    ("Dart", "#00B4AB", &["dart"], &[]),
    (
        "Dockerfile",
        "#384d54",
        &["dockerfile"],
        &["Dockerfile", "Containerfile"],
    ),
    ("Elixir", "#6e4a7e", &["ex", "exs"], &[]),
    ("Elm", "#60B5CC", &["elm"], &[]),
    ("Emacs Lisp", "#c065db", &["el"], &[]),
    ("Erlang", "#B83998", &["erl", "hrl"], &[]),
    ("F#", "#b845fc", &["fs", "fsi", "fsx"], &[]),
    ("Fortran", "#4d41b1", &["f", "f90", "f95", "for"], &[]),
    ("GLSL", "#5686a5", &["glsl", "vert", "frag"], &[]),
    ("Gherkin", "#5B2063", &["feature"], &[]),
    ("Go", "#00ADD8", &["go"], &[]),
    ("Groovy", "#4298b8", &["groovy", "gradle"], &["Jenkinsfile"]),
    ("HCL", "#844FBA", &["hcl", "tf", "tfvars"], &[]),
    ("HTML", "#e34c26", &["html", "htm", "xhtml"], &[]),
    ("HTML+ERB", "#701516", &["erb"], &[]),
    ("Haml", "#ece2a9", &["haml"], &[]),
    ("Handlebars", "#f7931e", &["hbs", "handlebars"], &[]),
    ("Haskell", "#5e5086", &["hs", "lhs"], &[]),
    ("Java", "#b07219", &["java"], &[]),
    (
        "JavaScript",
        "#f1e05a",
        &["js", "jsx", "mjs", "cjs"],
        &["Jakefile"],
    ),
    ("Julia", "#a270ba", &["jl"], &[]),
    ("Jupyter Notebook", "#DA5B0B", &["ipynb"], &[]),
    ("Kotlin", "#A97BFF", &["kt", "kts"], &[]),
    ("Less", "#1d365d", &["less"], &[]),
    ("Liquid", "#67b8de", &["liquid"], &[]),
    ("Lua", "#000080", &["lua"], &[]),
    (
        "Makefile",
        "#427819",
        &["mk", "mak"],
        &["Makefile", "GNUmakefile", "makefile"],
    ),
    ("Nim", "#ffc200", &["nim"], &[]),
    ("Nix", "#7e7eff", &["nix"], &[]),
    ("Objective-C", "#438eff", &["m"], &[]),
    ("Objective-C++", "#6866fb", &["mm"], &[]),
    ("PHP", "#4F5D95", &["php", "phtml"], &[]),
    ("Perl", "#0298c3", &["pl", "pm"], &[]),
    ("PowerShell", "#012456", &["ps1", "psm1", "psd1"], &[]),
    ("Python", "#3572A5", &["py", "pyw", "pyi"], &[]),
    ("R", "#198CE7", &["r"], &[]),
    (
        "Ruby",
        "#701516",
        &["rb", "rake", "gemspec", "ru"],
        &["Gemfile", "Rakefile", "Guardfile", "Podfile"],
    ),
    ("Rust", "#dea584", &["rs"], &[]),
    ("SCSS", "#c6538c", &["scss"], &[]),
    ("Sass", "#a53b70", &["sass"], &[]),
    ("Scala", "#c22d40", &["scala", "sc"], &[]),
    ("Shell", "#89e051", &["sh", "bash", "zsh", "ksh"], &[]),
    ("Solidity", "#AA6746", &["sol"], &[]),
    ("Svelte", "#ff3e00", &["svelte"], &[]),
    ("Swift", "#F05138", &["swift"], &[]),
    ("TSX", "#3178c6", &["tsx"], &[]),
    ("TeX", "#3D6117", &["tex"], &[]),
    ("TypeScript", "#3178c6", &["ts", "mts", "cts"], &[]),
    ("Vim Script", "#199f4b", &["vim"], &[]),
    ("Vue", "#41b883", &["vue"], &[]),
    ("Zig", "#ec915c", &["zig"], &[]),
];

fn language_by_name(name: &str) -> Option<(&'static str, &'static str)> {
    LANGUAGES
        .iter()
        .find(|(n, ..)| n.eq_ignore_ascii_case(name))
        .map(|(n, c, ..)| (*n, *c))
}

fn detect(path: &str) -> Option<(&'static str, &'static str)> {
    let file = path.rsplit('/').next().unwrap_or(path);
    if let Some(found) = LANGUAGES
        .iter()
        .find(|(_, _, _, names)| names.contains(&file))
    {
        return Some((found.0, found.1));
    }
    let (stem, ext) = file.rsplit_once('.')?;
    if stem.is_empty() {
        return None;
    }
    let ext = ext.to_ascii_lowercase();
    LANGUAGES
        .iter()
        .find(|(_, _, exts, _)| exts.contains(&ext.as_str()))
        .map(|(n, c, ..)| (*n, *c))
}

fn has_dir(path: &str, dirs: &[&str]) -> bool {
    let mut parts: Vec<&str> = path.split('/').collect();
    parts.pop();
    parts.iter().any(|p| dirs.contains(p))
}

/// A subset of linguist's `vendor.yml`.
fn is_vendored(path: &str) -> bool {
    let file = path.rsplit('/').next().unwrap_or(path);
    has_dir(
        path,
        &[
            "node_modules",
            "vendor",
            "vendors",
            "bower_components",
            "third_party",
            "third-party",
            "thirdparty",
            "3rdparty",
            "Godeps",
            "dist",
            "extern",
            "external",
        ],
    ) || path.split('/').any(|p| p.starts_with('.') && p.len() > 1)
        || file.ends_with(".min.js")
        || file.ends_with(".min.css")
        || file.starts_with("jquery")
        || file == "gradlew"
        || file == "gradlew.bat"
}

/// A subset of linguist's `documentation.yml`.
fn is_documentation(path: &str) -> bool {
    let file = path.rsplit('/').next().unwrap_or(path);
    let upper = file.to_ascii_uppercase();
    has_dir(
        path,
        &[
            "doc",
            "docs",
            "Documentation",
            "documentation",
            "examples",
            "samples",
            "man",
        ],
    ) || [
        "README",
        "CHANGELOG",
        "CHANGES",
        "CONTRIBUTING",
        "COPYING",
        "INSTALL",
        "LICENSE",
        "LICENCE",
    ]
    .iter()
    .any(|p| upper == *p || upper.starts_with(&format!("{p}.")))
}

/// Generated-code markers linguist recognises by name.
fn is_generated(path: &str) -> bool {
    let file = path.rsplit('/').next().unwrap_or(path);
    file.ends_with(".pb.go")
        || file.ends_with("_pb2.py")
        || file.ends_with(".pb.cc")
        || file.ends_with(".pb.h")
        || file.ends_with(".designer.cs")
}

#[derive(Default)]
struct Attrs {
    language: Option<String>,
    vendored: Option<bool>,
    generated: Option<bool>,
    documentation: Option<bool>,
}

/// `linguist-*` attributes of `paths` at `commit` (empty when git cannot read them).
async fn attributes(dir: &GitDir, commit: &str, paths: &[String]) -> HashMap<String, Attrs> {
    let mut out: HashMap<String, Attrs> = HashMap::new();
    if paths.is_empty() {
        return out;
    }
    let mut input = Vec::new();
    for p in paths {
        input.extend_from_slice(p.as_bytes());
        input.push(0);
    }
    let source = format!("--source={commit}");
    let Ok(res) = git::run_raw(
        dir,
        [
            "check-attr",
            source.as_str(),
            "-z",
            "--stdin",
            "linguist-language",
            "linguist-vendored",
            "linguist-generated",
            "linguist-documentation",
        ],
        Some(&input),
    )
    .await
    else {
        return out;
    };
    if !res.success() {
        return out;
    }
    let fields: Vec<&[u8]> = res.stdout.split(|&b| b == 0).collect();
    for triple in fields.chunks(3) {
        let [path, attr, value] = triple else {
            continue;
        };
        let value = String::from_utf8_lossy(value);
        let flag = match value.as_ref() {
            "set" | "true" => Some(true),
            "unset" | "false" => Some(false),
            _ => None,
        };
        let entry = out
            .entry(String::from_utf8_lossy(path).into_owned())
            .or_default();
        match *attr {
            b"linguist-language" if value != "unspecified" && flag.is_none() => {
                entry.language = Some(value.into_owned());
            }
            b"linguist-vendored" => entry.vendored = flag,
            b"linguist-generated" => entry.generated = flag,
            b"linguist-documentation" => entry.documentation = flag,
            _ => {}
        }
    }
    out
}

pub async fn commit_languages(
    state: &AppState,
    req: CommitLanguagesRequest,
) -> Result<CommitLanguagesResponse, Status> {
    let r = state.resolve(req.repository.as_ref())?;
    check_revision(
        &req.revision,
        RevOpts {
            allow_empty: true,
            ..RevOpts::default()
        },
    )?;
    let open = r.open().await?;
    open.read(|dir| async move {
        let revision = if req.revision.is_empty() {
            default_branch(&dir).await?.unwrap_or_default().into_bytes()
        } else {
            req.revision.clone()
        };
        let mut spec = revision.clone();
        spec.extend_from_slice(b"^{commit}");
        let commit = git::rev_parse(&dir, &spec).await?.ok_or_else(|| {
            Status::internal(format!(
                "looking up revision: unknown revision {:?}",
                String::from_utf8_lossy(&revision)
            ))
        })?;
        let listing = git::run(&dir, ["ls-tree", "-r", "-l", "-z", commit.as_str()]).await?;
        let mut files = Vec::new();
        for rec in listing.split(|&b| b == 0).filter(|r| !r.is_empty()) {
            let Some(tab) = rec.iter().position(|&b| b == b'\t') else {
                continue;
            };
            let meta = String::from_utf8_lossy(&rec[..tab]);
            let fields: Vec<&str> = meta.split_whitespace().collect();
            let [mode, kind, _, size] = fields[..] else {
                continue;
            };
            if kind != "blob" || mode == "120000" {
                continue;
            }
            let Ok(size) = size.parse::<u64>() else {
                continue;
            };
            files.push((String::from_utf8_lossy(&rec[tab + 1..]).into_owned(), size));
        }
        let paths: Vec<String> = files.iter().map(|(p, _)| p.clone()).collect();
        let attrs = attributes(&dir, &commit, &paths).await;

        let mut stats: HashMap<&'static str, (&'static str, u64)> = HashMap::new();
        for (path, size) in &files {
            let a = attrs.get(path);
            let vendored = a
                .and_then(|a| a.vendored)
                .unwrap_or_else(|| is_vendored(path));
            let documentation = a
                .and_then(|a| a.documentation)
                .unwrap_or_else(|| is_documentation(path));
            let generated = a
                .and_then(|a| a.generated)
                .unwrap_or_else(|| is_generated(path));
            if vendored || documentation || generated {
                continue;
            }
            let lang = match a.and_then(|a| a.language.as_deref()) {
                Some(name) => language_by_name(&name.replace('-', " ")),
                None => detect(path),
            };
            if let Some((name, color)) = lang {
                stats.entry(name).or_insert((color, 0)).1 += size;
            }
        }

        let total: u64 = stats.values().map(|(_, b)| b).sum();
        let mut languages: Vec<commit_languages_response::Language> = stats
            .into_iter()
            .map(
                |(name, (color, bytes))| commit_languages_response::Language {
                    name: name.to_owned(),
                    share: if total == 0 {
                        0.0
                    } else {
                        (100.0 * bytes as f64 / total as f64) as f32
                    },
                    color: color.to_owned(),
                    bytes,
                    language_id: 0,
                },
            )
            .collect();
        languages.sort_by(|a, b| {
            b.share
                .partial_cmp(&a.share)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| a.name.cmp(&b.name))
        });
        Ok(CommitLanguagesResponse { languages })
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detection() {
        assert_eq!(detect("lib/foo.rb").map(|l| l.0), Some("Ruby"));
        assert_eq!(detect("Makefile").map(|l| l.0), Some("Makefile"));
        assert_eq!(detect("README.md"), None);
        assert!(is_vendored("node_modules/x/index.js"));
        assert!(is_vendored(".github/workflows/x.js"));
        assert!(is_documentation("docs/conf.py"));
        assert!(!is_vendored("src/vendor.rb"));
    }
}
