//! Reference pattern matching as `git for-each-ref` does it, so ref-only RPCs can answer from
//! the synced ref snapshot without running git (which would need the objects).
//!
//! [`wildmatch`] is a port of git's `wildmatch.c` (`WM_PATHNAME`, optionally `WM_CASEFOLD`);
//! [`match_as_path`] is ref-filter's `match_name_as_path`.

const MATCH: i32 = 0;
const NOMATCH: i32 = 1;
const ABORT_ALL: i32 = -1;
const ABORT_TO_STARSTAR: i32 = -2;

/// ref-filter.c `match_name_as_path`: `pattern` matches `refname` when it is a prefix ending at a
/// `/` boundary, or when it matches as a pathname glob.
pub fn match_as_path(pattern: &[u8], refname: &[u8], ignore_case: bool) -> bool {
    let plen = pattern.len();
    if plen <= refname.len()
        && &refname[..plen] == pattern
        && (refname.len() == plen || refname[plen] == b'/' || pattern.last() == Some(&b'/'))
    {
        return true;
    }
    wildmatch(pattern, refname, ignore_case)
}

/// Any of `patterns` matches (`for-each-ref <patterns>...`).
pub fn match_any(patterns: &[Vec<u8>], refname: &[u8], ignore_case: bool) -> bool {
    patterns
        .iter()
        .any(|p| match_as_path(p, refname, ignore_case))
}

/// git `wildmatch(pattern, text, WM_PATHNAME [| WM_CASEFOLD])`.
pub fn wildmatch(pattern: &[u8], text: &[u8], casefold: bool) -> bool {
    dowild(pattern, 0, text, 0, casefold) == MATCH
}

fn at(s: &[u8], i: usize) -> u8 {
    s.get(i).copied().unwrap_or(0)
}

fn fold(c: u8, casefold: bool) -> u8 {
    if casefold { c.to_ascii_lowercase() } else { c }
}

fn dowild(pat: &[u8], mut p: usize, text: &[u8], mut t: usize, casefold: bool) -> i32 {
    loop {
        let mut p_ch = at(pat, p);
        if p_ch == 0 {
            break;
        }
        let mut t_ch = at(text, t);
        if t_ch == 0 && p_ch != b'*' {
            return ABORT_ALL;
        }
        t_ch = fold(t_ch, casefold);
        p_ch = fold(p_ch, casefold);
        match p_ch {
            b'?' => {
                if t_ch == b'/' {
                    return NOMATCH;
                }
            }
            b'*' => {
                p += 1;
                let match_slash;
                if at(pat, p) == b'*' {
                    let prev_is_boundary = p < 2 || at(pat, p - 2) == b'/';
                    while at(pat, p) == b'*' {
                        p += 1;
                    }
                    let next = at(pat, p);
                    if prev_is_boundary
                        && (next == 0 || next == b'/' || (next == b'\\' && at(pat, p + 1) == b'/'))
                    {
                        if next == b'/' && dowild(pat, p + 1, text, t, casefold) == MATCH {
                            return MATCH;
                        }
                        match_slash = true;
                    } else {
                        match_slash = false;
                    }
                } else {
                    match_slash = false;
                }
                if at(pat, p) == 0 {
                    if !match_slash && text[t.min(text.len())..].contains(&b'/') {
                        return NOMATCH;
                    }
                    return MATCH;
                } else if !match_slash && at(pat, p) == b'/' {
                    match text[t.min(text.len())..].iter().position(|&c| c == b'/') {
                        Some(i) => {
                            // The slash is consumed by the outer loop.
                            t += i + 1;
                            p += 1;
                            continue;
                        }
                        None => return NOMATCH,
                    }
                }
                let mut tc = t_ch;
                loop {
                    if tc == 0 {
                        break;
                    }
                    let matched = dowild(pat, p, text, t, casefold);
                    if matched != NOMATCH {
                        if !match_slash || matched != ABORT_TO_STARSTAR {
                            return matched;
                        }
                    } else if !match_slash && tc == b'/' {
                        return ABORT_TO_STARSTAR;
                    }
                    t += 1;
                    tc = at(text, t);
                }
                return ABORT_ALL;
            }
            b'[' => {
                p += 1;
                let mut c = at(pat, p);
                if c == b'^' {
                    c = b'!';
                }
                let negated = c == b'!';
                if negated {
                    p += 1;
                    c = at(pat, p);
                }
                let mut prev: u8 = 0;
                let mut matched = false;
                loop {
                    if c == 0 {
                        return ABORT_ALL;
                    }
                    if c == b'\\' {
                        p += 1;
                        c = at(pat, p);
                        if c == 0 {
                            return ABORT_ALL;
                        }
                        if t_ch == c {
                            matched = true;
                        }
                    } else if c == b'-'
                        && prev != 0
                        && at(pat, p + 1) != 0
                        && at(pat, p + 1) != b']'
                    {
                        p += 1;
                        c = at(pat, p);
                        if c == b'\\' {
                            p += 1;
                            c = at(pat, p);
                            if c == 0 {
                                return ABORT_ALL;
                            }
                        }
                        if t_ch <= c && t_ch >= prev {
                            matched = true;
                        } else if casefold && t_ch.is_ascii_lowercase() {
                            let up = t_ch.to_ascii_uppercase();
                            if up <= c && up >= prev {
                                matched = true;
                            }
                        }
                        c = 0;
                    } else if c == b'[' && at(pat, p + 1) == b':' {
                        let s = p + 2;
                        let mut q = s;
                        while at(pat, q) != 0 && at(pat, q) != b']' {
                            q += 1;
                        }
                        if at(pat, q) == 0 {
                            return ABORT_ALL;
                        }
                        if q == s || at(pat, q - 1) != b':' {
                            // No ":]": a plain '[' in the set; rescan from the ':'.
                            if t_ch == b'[' {
                                matched = true;
                            }
                            prev = b'[';
                            p = s - 1;
                            c = at(pat, p);
                            if c == b']' {
                                break;
                            }
                            continue;
                        }
                        let hit = match &pat[s..q - 1] {
                            b"alnum" => t_ch.is_ascii_alphanumeric(),
                            b"alpha" => t_ch.is_ascii_alphabetic(),
                            b"blank" => t_ch == b' ' || t_ch == b'\t',
                            b"cntrl" => t_ch.is_ascii_control(),
                            b"digit" => t_ch.is_ascii_digit(),
                            b"graph" => t_ch.is_ascii_graphic(),
                            b"lower" => t_ch.is_ascii_lowercase(),
                            b"print" => t_ch.is_ascii_graphic() || t_ch == b' ',
                            b"punct" => t_ch.is_ascii_punctuation(),
                            b"space" => t_ch.is_ascii_whitespace() || t_ch == 0x0b,
                            b"upper" => {
                                t_ch.is_ascii_uppercase() || (casefold && t_ch.is_ascii_lowercase())
                            }
                            b"xdigit" => t_ch.is_ascii_hexdigit(),
                            _ => return ABORT_ALL,
                        };
                        if hit {
                            matched = true;
                        }
                        p = q;
                        c = 0;
                    } else if t_ch == c {
                        matched = true;
                    }
                    prev = c;
                    p += 1;
                    c = at(pat, p);
                    if c == b']' {
                        break;
                    }
                }
                if matched == negated || t_ch == b'/' {
                    return NOMATCH;
                }
            }
            _ => {
                let expected = if p_ch == b'\\' {
                    p += 1;
                    at(pat, p)
                } else {
                    p_ch
                };
                if t_ch != expected {
                    return NOMATCH;
                }
            }
        }
        p += 1;
        t += 1;
    }
    if at(text, t) != 0 { NOMATCH } else { MATCH }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn path_prefixes() {
        assert!(match_as_path(b"refs/heads", b"refs/heads/main", false));
        assert!(match_as_path(b"refs/heads/", b"refs/heads/main", false));
        assert!(match_as_path(b"refs/heads/main", b"refs/heads/main", false));
        assert!(!match_as_path(b"refs/heads/ma", b"refs/heads/main", false));
        assert!(!match_as_path(
            b"refs/heads/main",
            b"refs/heads/main2",
            false
        ));
    }

    #[test]
    fn globs() {
        assert!(wildmatch(b"refs/tags/*", b"refs/tags/v1", false));
        assert!(!wildmatch(b"refs/tags/*", b"refs/tags/a/b", false));
        assert!(wildmatch(b"refs/**", b"refs/tags/a/b", false));
        assert!(wildmatch(b"refs/**/b", b"refs/tags/a/b", false));
        assert!(wildmatch(b"refs/**/b", b"refs/b", false));
        assert!(wildmatch(
            b"refs/tags/old-*",
            b"refs/tags/old-commit-tag",
            false
        ));
        assert!(wildmatch(b"refs/heads/v[0-9]", b"refs/heads/v7", false));
        assert!(!wildmatch(b"refs/heads/v[!0-9]", b"refs/heads/v7", false));
        assert!(wildmatch(
            b"refs/heads/v[[:digit:]]",
            b"refs/heads/v7",
            false
        ));
        assert!(wildmatch(b"refs/heads/?ain", b"refs/heads/main", false));
        assert!(wildmatch(b"refs/heads/*/x", b"refs/heads/a/x", false));
        assert!(!wildmatch(b"refs/heads/*/x", b"refs/heads/a/b/x", false));
        assert!(wildmatch(b"refs/heads/upper", b"refs/heads/UPPER", true));
        assert!(!wildmatch(b"refs/heads/upper", b"refs/heads/UPPER", false));
        assert!(wildmatch(b"refs/heads/\\*", b"refs/heads/*", false));
        assert!(!wildmatch(b"*feat*", b"refs/heads/feature", false));
        assert!(wildmatch(
            b"refs/heads/*feat*",
            b"refs/heads/my-feature",
            false
        ));
    }
}
