//! `FindLicense`: which license the repository's root declares.
//!
//! Gitaly uses go-license-detector (a corpus of every SPDX license and similarity scoring).
//! This is a smaller detector with the same inputs and outputs: candidate files are the
//! license-looking blobs in the root tree of `HEAD` (README-like files excluded, a file whose
//! whole content names another root file is followed), and each candidate is matched against
//! distinctive phrases of the licenses GitLab projects commonly use. A candidate that matches
//! nothing yields Gitaly's `other` answer. Known gap: rarer SPDX licenses come back as `other`.

use gitaly_proto::FindLicenseResponse;
use tonic::Status;

use crate::git::{self, GitDir};

const MAX_LICENSE_FILE: usize = 128 * 1024;

struct License {
    short: &'static str,
    name: &'static str,
    url: &'static str,
    nickname: &'static str,
}

const fn lic(
    short: &'static str,
    name: &'static str,
    url: &'static str,
    nickname: &'static str,
) -> License {
    License {
        short,
        name,
        url,
        nickname,
    }
}

const MIT: License = lic(
    "mit",
    "MIT License",
    "https://opensource.org/licenses/MIT",
    "",
);
const APACHE2: License = lic(
    "apache-2.0",
    "Apache License 2.0",
    "https://www.apache.org/licenses/LICENSE-2.0",
    "",
);
const AGPL3: License = lic(
    "agpl-3.0",
    "GNU Affero General Public License v3.0",
    "https://www.gnu.org/licenses/agpl-3.0-standalone.html",
    "GNU AGPLv3",
);
const LGPL3: License = lic(
    "lgpl-3.0",
    "GNU Lesser General Public License v3.0 only",
    "https://www.gnu.org/licenses/lgpl-3.0-standalone.html",
    "GNU LGPLv3",
);
const LGPL21: License = lic(
    "lgpl-2.1",
    "GNU Lesser General Public License v2.1 only",
    "https://www.gnu.org/licenses/old-licenses/lgpl-2.1-standalone.html",
    "GNU LGPLv2.1",
);
const GPL3: License = lic(
    "gpl-3.0",
    "GNU General Public License v3.0 only",
    "https://www.gnu.org/licenses/gpl-3.0-standalone.html",
    "GNU GPLv3",
);
const GPL3_PLUS: License = lic(
    "gpl-3.0+",
    "GNU General Public License v3.0 or later",
    "https://www.gnu.org/licenses/gpl-3.0-standalone.html",
    "",
);
const GPL2: License = lic(
    "gpl-2.0",
    "GNU General Public License v2.0 only",
    "https://www.gnu.org/licenses/old-licenses/gpl-2.0-standalone.html",
    "GNU GPLv2",
);
const GPL2_PLUS: License = lic(
    "gpl-2.0+",
    "GNU General Public License v2.0 or later",
    "https://www.gnu.org/licenses/old-licenses/gpl-2.0-standalone.html",
    "",
);
const MPL2: License = lic(
    "mpl-2.0",
    "Mozilla Public License 2.0",
    "https://www.mozilla.org/MPL/2.0/",
    "",
);
const BSD3: License = lic(
    "bsd-3-clause",
    "BSD 3-Clause \"New\" or \"Revised\" License",
    "https://opensource.org/licenses/BSD-3-Clause",
    "",
);
const BSD2: License = lic(
    "bsd-2-clause",
    "BSD 2-Clause \"Simplified\" License",
    "https://opensource.org/licenses/BSD-2-Clause",
    "",
);
const ISC: License = lic("isc", "ISC License", "https://www.isc.org/licenses/", "");
const UNLICENSE: License = lic("unlicense", "The Unlicense", "https://unlicense.org/", "");

/// Lowercase, words separated by single spaces, punctuation other than `.` and `,` dropped.
fn normalize(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut space = true;
    for c in text.chars().flat_map(char::to_lowercase) {
        if c.is_alphanumeric() || c == '.' || c == ',' || c == '+' {
            out.push(c);
            space = false;
        } else if !space && (c.is_whitespace() || c == '-' || c == '/') {
            out.push(' ');
            space = true;
        }
    }
    out
}

fn detect(text: &str) -> Option<&'static License> {
    let t = normalize(text);
    let has = |s: &str| t.contains(s);
    // The full GPL text includes the "how to apply" appendix with the "or later" wording, so
    // "or later" only counts for short notices.
    let full_gpl = has("terms and conditions for copying, distribution and modification");
    let or_later = has("or at your option any later version");
    if has("this is free and unencumbered software released into the public domain") {
        return Some(&UNLICENSE);
    }
    if has("gnu affero general public license") {
        return Some(&AGPL3);
    }
    if has("gnu lesser general public license") || has("gnu library general public license") {
        if has("version 3") {
            return Some(&LGPL3);
        }
        return Some(&LGPL21);
    }
    if has("gnu general public license") {
        let later = or_later && !full_gpl;
        return Some(match (has("version 3"), later) {
            (true, false) => &GPL3,
            (true, true) => &GPL3_PLUS,
            (false, false) => &GPL2,
            (false, true) => &GPL2_PLUS,
        });
    }
    if has("apache license") && has("version 2.0") {
        return Some(&APACHE2);
    }
    if has("mozilla public license") && has("2.0") {
        return Some(&MPL2);
    }
    if has("permission is hereby granted, free of charge, to any person obtaining a copy") {
        return Some(&MIT);
    }
    if has("permission to use, copy, modify, and or distribute this software for any purpose")
        || has("permission to use, copy, modify, and distribute this software for any purpose")
    {
        return Some(&ISC);
    }
    if has("redistribution and use in source and binary forms") {
        if has("neither the name") || has("names of its contributors") {
            return Some(&BSD3);
        }
        return Some(&BSD2);
    }
    None
}

fn is_readme(name: &str) -> bool {
    let lower = name.to_lowercase();
    let stem = lower
        .strip_suffix(".md")
        .or_else(|| lower.strip_suffix(".rst"))
        .or_else(|| lower.strip_suffix(".html"))
        .or_else(|| lower.strip_suffix(".txt"))
        .unwrap_or(&lower);
    stem.ends_with("readme") || stem.ends_with("guidelines")
}

/// `LICENSE`, `LICENCE.md`, `COPYING`, `UNLICENSE`, ... (Gitaly's canonical set).
fn is_canonical(name: &str) -> bool {
    let lower = name.to_lowercase();
    let stem = lower
        .strip_suffix(".md")
        .or_else(|| lower.strip_suffix(".txt"))
        .or_else(|| lower.strip_suffix(".html"))
        .or_else(|| lower.strip_suffix(".rst"))
        .unwrap_or(&lower);
    matches!(
        stem,
        "license" | "licence" | "unlicense" | "unlicence" | "copying"
    )
}

/// Names that go-license-detector reads as license files: canonical names and their variants
/// (`LICENSE-MIT`, `COPYING.LESSER`, `LICENSE-3RD-PARTY.md`, ...).
fn is_candidate(name: &str) -> bool {
    let lower = name.to_lowercase();
    [
        "license",
        "licence",
        "unlicense",
        "unlicence",
        "copying",
        "copyright",
    ]
    .iter()
    .any(|p| lower.starts_with(p))
}

async fn read_blob(dir: &GitDir, commit: &str, path: &str) -> Result<Option<String>, Status> {
    let out = git::run_raw(dir, ["cat-file", "blob", &format!("{commit}:{path}")], None).await?;
    if !out.success() {
        return Ok(None);
    }
    let mut data = out.stdout;
    data.truncate(MAX_LICENSE_FILE);
    Ok(Some(String::from_utf8_lossy(&data).into_owned()))
}

pub async fn find_license(dir: &GitDir) -> Result<FindLicenseResponse, Status> {
    let Some(commit) = git::rev_parse(dir, b"HEAD^{commit}").await? else {
        return Ok(FindLicenseResponse::default());
    };
    let out = git::run(dir, ["ls-tree", "-z", commit.as_str()]).await?;
    let mut blobs: Vec<String> = Vec::new();
    for entry in out.split(|b| *b == 0).filter(|e| !e.is_empty()) {
        let entry = String::from_utf8_lossy(entry);
        let Some((meta, path)) = entry.split_once('\t') else {
            continue;
        };
        if meta.split(' ').nth(1) == Some("blob") && !is_readme(path) {
            blobs.push(path.to_owned());
        }
    }

    let mut first_read: Option<String> = None;
    let mut matches: Vec<(String, &'static License)> = Vec::new();
    for name in blobs.iter().filter(|n| is_candidate(n)) {
        let Some(text) = read_blob(dir, &commit, name).await? else {
            continue;
        };
        if first_read.is_none() {
            first_read = Some(name.clone());
        }
        // A license file whose content is just the name of another root file points at it.
        let pointer = text.trim();
        if !pointer.is_empty()
            && !pointer.contains(char::is_whitespace)
            && blobs.iter().any(|b| b == pointer)
        {
            if let Some(target) = read_blob(dir, &commit, pointer).await?
                && let Some(l) = detect(&target)
            {
                matches.push((pointer.to_owned(), l));
            }
            continue;
        }
        if let Some(l) = detect(&text) {
            matches.push((name.clone(), l));
        }
    }

    matches.sort_by(|(a, la), (b, lb)| {
        is_canonical(b)
            .cmp(&is_canonical(a))
            .then_with(|| la.short.cmp(lb.short))
    });
    if let Some((path, l)) = matches.first() {
        return Ok(FindLicenseResponse {
            license_short_name: l.short.into(),
            license_name: l.name.into(),
            license_url: l.url.into(),
            license_path: path.clone(),
            license_nickname: l.nickname.into(),
        });
    }
    Ok(match first_read {
        Some(path) => FindLicenseResponse {
            license_short_name: "other".into(),
            license_name: "Other".into(),
            license_nickname: "LICENSE".into(),
            license_path: path,
            license_url: String::new(),
        },
        None => FindLicenseResponse::default(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_common_licenses() {
        let mit = "Permission is hereby granted, free of charge, to any person obtaining a copy\nof this software";
        assert_eq!(detect(mit).map(|l| l.short), Some("mit"));
        assert_eq!(
            detect("Apache License\n Version 2.0, January 2004").map(|l| l.short),
            Some("apache-2.0")
        );
        assert_eq!(
            detect("This is free and unencumbered software released into the public domain.")
                .map(|l| l.short),
            Some("unlicense")
        );
        assert!(detect("nothing to see").is_none());
    }

    #[test]
    fn file_classification() {
        assert!(is_canonical("LICENSE.md"));
        assert!(!is_canonical("LICENSE-3RD-PARTY.md"));
        assert!(is_candidate("COPYING-MIT"));
        assert!(is_readme("README.md"));
        assert!(!is_readme("LICENSE"));
    }
}
