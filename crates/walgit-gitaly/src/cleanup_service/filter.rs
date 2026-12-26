//! A `git fast-export | <filter> | git fast-import` history rewrite covering the subset of
//! git-filter-repo that Gitaly's `RewriteHistory` uses: `--strip-blobs-with-ids` and
//! `--replace-text`, with filter-repo's default `--prune-empty=auto` (a non-merge commit whose
//! changes were all stripped is dropped and its children re-parented).
//!
//! The input must come from `git fast-export --all --show-original-ids --use-done-feature
//! --reencode=no --signed-tags=strip --fake-missing-tagger` (no `--no-data`, no `--mark-tags`).
//! Signed commits lose their signatures, as with filter-repo.

use std::collections::{HashMap, HashSet};
use std::io::{self, BufRead, Read, Write};

use regex::bytes::{Regex, RegexBuilder};

/// filter-repo's replacement when a `--replace-text` line has no `==>`.
const DEFAULT_REPLACEMENT: &[u8] = b"***REMOVED***";

/// What to rewrite.
#[derive(Default)]
pub struct Rules {
    /// Blob ids whose file entries are removed from every commit.
    pub strip_blobs: HashSet<String>,
    literals: Vec<(Vec<u8>, Vec<u8>)>,
    regexes: Vec<(Regex, Vec<u8>)>,
}

impl Rules {
    /// Parse `--replace-text` lines: `[literal:|regex:|glob:]<pattern>[==><replacement>]`.
    pub fn add_replacement(&mut self, line: &[u8]) -> Result<(), String> {
        let line = trim_crlf(line);
        let (pattern, replacement) = match rfind(line, b"==>") {
            Some(i) => (&line[..i], line[i + 3..].to_vec()),
            None => (line, DEFAULT_REPLACEMENT.to_vec()),
        };
        let regex = if let Some(r) = pattern.strip_prefix(b"regex:") {
            Some(String::from_utf8_lossy(r).into_owned())
        } else {
            pattern.strip_prefix(b"glob:").map(glob_to_regex)
        };
        if let Some(regex) = regex {
            let re = RegexBuilder::new(&regex)
                .unicode(false)
                .build()
                .map_err(|e| format!("invalid regex {regex:?}: {e}"))?;
            self.regexes.push((re, python_replacement(&replacement)));
            return Ok(());
        }
        let literal = pattern.strip_prefix(b"literal:").unwrap_or(pattern);
        if !literal.is_empty() {
            self.literals.push((literal.to_vec(), replacement));
        }
        Ok(())
    }

    fn redact(&self, data: Vec<u8>) -> Vec<u8> {
        let mut data = data;
        for (lit, rep) in &self.literals {
            data = replace_all(&data, lit, rep);
        }
        for (re, rep) in &self.regexes {
            data = re.replace_all(&data, rep.as_slice()).into_owned();
        }
        data
    }
}

fn trim_crlf(mut line: &[u8]) -> &[u8] {
    while let [rest @ .., b'\r' | b'\n'] = line {
        line = rest;
    }
    line
}

fn rfind(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).rposition(|w| w == needle)
}

fn replace_all(data: &[u8], from: &[u8], to: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(data.len());
    let mut i = 0;
    while i < data.len() {
        if data[i..].starts_with(from) {
            out.extend_from_slice(to);
            i += from.len();
        } else {
            out.push(data[i]);
            i += 1;
        }
    }
    out
}

/// `fnmatch.translate` for `*`, `?` and `[...]`; everything else literal.
fn glob_to_regex(glob: &[u8]) -> String {
    let glob = String::from_utf8_lossy(glob);
    let mut out = String::new();
    let mut chars = glob.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '*' => out.push_str(".*"),
            '?' => out.push('.'),
            '[' => {
                let class: String = chars.by_ref().take_while(|c| *c != ']').collect();
                let class = class
                    .strip_prefix('!')
                    .map_or(class.clone(), |c| format!("^{c}"));
                out.push('[');
                out.push_str(&class.replace('\\', "\\\\"));
                out.push(']');
            }
            other => out.push_str(&regex::escape(&other.to_string())),
        }
    }
    out
}

/// Python `re.sub` replacement (`\1`, `\g<1>`) → `regex` syntax (`${1}`), `$` made literal.
fn python_replacement(rep: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(rep.len());
    let mut i = 0;
    while i < rep.len() {
        match rep[i] {
            b'$' => out.extend_from_slice(b"$$"),
            b'\\' if i + 1 < rep.len() && rep[i + 1].is_ascii_digit() => {
                let start = i + 1;
                let mut end = start;
                while end < rep.len() && rep[end].is_ascii_digit() && end - start < 2 {
                    end += 1;
                }
                out.extend_from_slice(b"${");
                out.extend_from_slice(&rep[start..end]);
                out.push(b'}');
                i = end;
                continue;
            }
            b'\\' if rep[i + 1..].starts_with(b"g<") => {
                if let Some(close) = rep[i..].iter().position(|b| *b == b'>') {
                    out.extend_from_slice(b"${");
                    out.extend_from_slice(&rep[i + 3..i + close]);
                    out.push(b'}');
                    i += close + 1;
                    continue;
                }
                out.push(b'\\');
            }
            b'\\' if i + 1 < rep.len() => {
                let esc = match rep[i + 1] {
                    b'n' => Some(b'\n'),
                    b't' => Some(b'\t'),
                    b'\\' => Some(b'\\'),
                    _ => None,
                };
                if let Some(b) = esc {
                    out.push(b);
                    i += 2;
                    continue;
                }
                out.push(b'\\');
            }
            b => out.push(b),
        }
        i += 1;
    }
    out
}

fn invalid(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

/// A mark after pruning: `None` = "no commit" (everything up to here was pruned).
type Alias = Option<u64>;

struct State<'a> {
    rules: &'a Rules,
    /// Blob marks whose blob is stripped.
    stripped: HashSet<u64>,
    /// Pruned commit mark → the mark standing in for it.
    aliases: HashMap<u64, Alias>,
    /// Branch/ref → mark of its tip as exported (commit or reset), for the final fix-up.
    tips: HashMap<Vec<u8>, Alias>,
    tip_order: Vec<Vec<u8>>,
}

impl State<'_> {
    fn resolve(&self, mark: u64) -> Alias {
        let mut m = mark;
        // Aliases always point at earlier marks, so this terminates.
        while let Some(a) = self.aliases.get(&m) {
            m = (*a)?;
        }
        Some(m)
    }

    fn set_tip(&mut self, name: &[u8], tip: Alias) {
        if self.tips.insert(name.to_vec(), tip).is_none() {
            self.tip_order.push(name.to_vec());
        }
    }
}

/// Filter a fast-export stream into a fast-import stream.
pub fn filter(rules: &Rules, input: impl Read, mut out: impl Write) -> io::Result<()> {
    let mut input = io::BufReader::with_capacity(1 << 16, input);
    let mut st = State {
        rules,
        stripped: HashSet::new(),
        aliases: HashMap::new(),
        tips: HashMap::new(),
        tip_order: Vec::new(),
    };
    let mut line = Vec::new();
    loop {
        line.clear();
        if input.read_until(b'\n', &mut line)? == 0 {
            return Err(invalid("fast-export stream ended without 'done'"));
        }
        if line == b"blob\n" {
            blob(&mut st, &mut input, &mut out)?;
        } else if let Some(name) = line.strip_prefix(b"commit ") {
            let name = trim_crlf(name).to_vec();
            commit(&mut st, &name, &mut input, &mut out)?;
        } else if let Some(name) = line.strip_prefix(b"reset ") {
            let name = trim_crlf(name).to_vec();
            reset(&mut st, &name, &mut input, &mut out)?;
        } else if line.starts_with(b"tag ") {
            tag(&mut st, &line, &mut input, &mut out)?;
        } else if line == b"done\n" {
            // Pruning may have left refs pointing at dropped commits: point them explicitly.
            for name in &st.tip_order {
                match st.tips.get(name).copied().flatten() {
                    Some(mark) => {
                        out.write_all(b"reset ")?;
                        out.write_all(name)?;
                        writeln!(out, "\nfrom :{mark}\n")?;
                    }
                    None => {
                        out.write_all(b"reset ")?;
                        out.write_all(name)?;
                        out.write_all(b"\n\n")?;
                    }
                }
            }
            out.write_all(b"done\n")?;
            return out.flush();
        } else {
            out.write_all(&line)?;
        }
    }
}

fn read_line(input: &mut impl BufRead) -> io::Result<Vec<u8>> {
    let mut line = Vec::new();
    if input.read_until(b'\n', &mut line)? == 0 {
        return Err(invalid("unexpected end of fast-export stream"));
    }
    Ok(line)
}

/// `data <n>\n` + n bytes.
fn read_data(header: &[u8], input: &mut impl BufRead) -> io::Result<Vec<u8>> {
    let n: u64 = std::str::from_utf8(trim_crlf(&header[5..]))
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| invalid("bad data header in fast-export stream"))?;
    let mut data = Vec::new();
    input.take(n).read_to_end(&mut data)?;
    if data.len() as u64 != n {
        return Err(invalid("short data in fast-export stream"));
    }
    Ok(data)
}

fn parse_mark(line: &[u8], prefix: &[u8]) -> Option<u64> {
    let rest = trim_crlf(line.strip_prefix(prefix)?);
    std::str::from_utf8(rest.strip_prefix(b":")?)
        .ok()?
        .parse()
        .ok()
}

fn blob(st: &mut State<'_>, input: &mut impl BufRead, out: &mut impl Write) -> io::Result<()> {
    let mut header = Vec::new();
    let mut mark = None;
    let mut oid = None;
    loop {
        let line = read_line(input)?;
        if line.starts_with(b"data ") {
            let data = read_data(&line, input)?;
            // fast-export ends a blob with an optional LF.
            if input.fill_buf()?.first() == Some(&b'\n') {
                input.consume(1);
            }
            if oid.is_some_and(|o: String| st.rules.strip_blobs.contains(&o)) {
                if let Some(m) = mark {
                    st.stripped.insert(m);
                }
                return Ok(());
            }
            let data = st.rules.redact(data);
            out.write_all(b"blob\n")?;
            out.write_all(&header)?;
            writeln!(out, "data {}", data.len())?;
            out.write_all(&data)?;
            return out.write_all(b"\n");
        }
        if let Some(m) = parse_mark(&line, b"mark ") {
            mark = Some(m);
        }
        if let Some(o) = line.strip_prefix(b"original-oid ") {
            oid = Some(String::from_utf8_lossy(trim_crlf(o)).into_owned());
        }
        header.extend_from_slice(&line);
    }
}

fn commit(
    st: &mut State<'_>,
    name: &[u8],
    input: &mut impl BufRead,
    out: &mut impl Write,
) -> io::Result<()> {
    // Header up to and including the message.
    let mut header = Vec::new();
    let mut mark = None;
    loop {
        let line = read_line(input)?;
        if let Some(m) = parse_mark(&line, b"mark ") {
            mark = Some(m);
        }
        let is_data = line.starts_with(b"data ");
        header.extend_from_slice(&line);
        if is_data {
            header.extend_from_slice(&read_data(&line, input)?);
            break;
        }
    }
    // Parents, file changes, terminated by an empty line (or EOF-adjacent next command).
    let mut parents: Vec<(bool, u64)> = Vec::new();
    let mut changes: Vec<Vec<u8>> = Vec::new();
    let mut original_changes = 0usize;
    loop {
        let line = read_line(input)?;
        if line == b"\n" {
            break;
        }
        if let Some(m) = parse_mark(&line, b"from ") {
            parents.push((true, m));
        } else if let Some(m) = parse_mark(&line, b"merge ") {
            parents.push((false, m));
        } else if line.starts_with(b"from ") || line.starts_with(b"merge ") {
            return Err(invalid(
                "unsupported parent reference in fast-export stream",
            ));
        } else {
            original_changes += 1;
            if !strips(st, &line) {
                changes.push(line);
            }
        }
    }

    let resolved: Vec<Alias> = parents.iter().map(|(_, m)| st.resolve(*m)).collect();
    if parents.len() <= 1 && original_changes > 0 && changes.is_empty() {
        // Became empty through filtering: prune, children inherit our parent.
        let alias = resolved.first().copied().flatten();
        if let Some(m) = mark {
            st.aliases.insert(m, alias);
        }
        st.set_tip(name, alias);
        return Ok(());
    }

    let kept: Vec<u64> = resolved.iter().filter_map(|a| *a).collect();
    if kept.is_empty() {
        // A root commit (or one whose ancestry was pruned away): make fast-import start from
        // an empty tree rather than the branch's current tip.
        out.write_all(b"reset ")?;
        out.write_all(name)?;
        out.write_all(b"\n")?;
    }
    out.write_all(b"commit ")?;
    out.write_all(name)?;
    out.write_all(b"\n")?;
    out.write_all(&header)?;
    for (i, m) in kept.iter().enumerate() {
        if i == 0 {
            writeln!(out, "from :{m}")?;
        } else {
            writeln!(out, "merge :{m}")?;
        }
    }
    for c in &changes {
        out.write_all(c)?;
    }
    out.write_all(b"\n")?;
    st.set_tip(name, mark);
    Ok(())
}

/// Whether a file change line references a stripped blob.
fn strips(st: &State<'_>, line: &[u8]) -> bool {
    let Some(rest) = line.strip_prefix(b"M ") else {
        return false;
    };
    let mut parts = rest.splitn(3, |b| *b == b' ');
    let (_mode, dataref) = (parts.next(), parts.next());
    match dataref {
        Some(r) if r.first() == Some(&b':') => std::str::from_utf8(&r[1..])
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .is_some_and(|m| st.stripped.contains(&m)),
        Some(r) => st
            .rules
            .strip_blobs
            .contains(String::from_utf8_lossy(r).as_ref()),
        None => false,
    }
}

fn reset(
    st: &mut State<'_>,
    name: &[u8],
    input: &mut impl BufRead,
    out: &mut impl Write,
) -> io::Result<()> {
    let next = input.fill_buf()?;
    if !next.starts_with(b"from ") {
        // `reset <ref>` before a root commit: pass through.
        out.write_all(b"reset ")?;
        out.write_all(name)?;
        return out.write_all(b"\n");
    }
    let line = read_line(input)?;
    let mark = parse_mark(&line, b"from ")
        .ok_or_else(|| invalid("unsupported reset in fast-export stream"))?;
    // fast-export follows `from` with an empty line.
    if input.fill_buf()?.first() == Some(&b'\n') {
        input.consume(1);
    }
    let alias = st.resolve(mark);
    st.set_tip(name, alias);
    if let Some(m) = alias {
        out.write_all(b"reset ")?;
        out.write_all(name)?;
        writeln!(out, "\nfrom :{m}\n")?;
    }
    Ok(())
}

fn tag(
    st: &mut State<'_>,
    first: &[u8],
    input: &mut impl BufRead,
    out: &mut impl Write,
) -> io::Result<()> {
    let mut body = first.to_vec();
    let mut drop = false;
    loop {
        let line = read_line(input)?;
        if line.starts_with(b"data ") {
            body.extend_from_slice(&line);
            body.extend_from_slice(&read_data(&line, input)?);
            if input.fill_buf()?.first() == Some(&b'\n') {
                input.consume(1);
            }
            break;
        }
        if let Some(m) = parse_mark(&line, b"from ") {
            if st.stripped.contains(&m) {
                drop = true;
            }
            match st.resolve(m) {
                Some(r) => writeln!(body, "from :{r}")?,
                None => drop = true,
            }
            continue;
        }
        body.extend_from_slice(&line);
    }
    if drop {
        return Ok(());
    }
    out.write_all(&body)?;
    out.write_all(b"\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rules(blobs: &[&str], redactions: &[&str]) -> Rules {
        let mut r = Rules {
            strip_blobs: blobs.iter().map(|s| (*s).to_owned()).collect(),
            ..Rules::default()
        };
        for l in redactions {
            r.add_replacement(l.as_bytes()).unwrap();
        }
        r
    }

    #[test]
    fn replace_text_syntax() {
        let r = rules(
            &[],
            &[
                "hunter2",
                "literal:secret==>xxx",
                "regex:key=(\\w+)==>key=<\\1>",
                "glob:tok*n==>T",
                "",
            ],
        );
        let out = r.redact(b"pw hunter2, secret, key=abc, token $1".to_vec());
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "pw ***REMOVED***, xxx, key=<abc>, T $1"
        );
        let mut bad = Rules::default();
        assert!(bad.add_replacement(b"regex:(").is_err());
    }

    #[test]
    fn prunes_commits_that_become_empty() {
        let stream = b"feature done\n\
blob\nmark :1\noriginal-oid aaaa\ndata 3\nabc\n\
blob\nmark :2\noriginal-oid bbbb\ndata 6\nsecret\n\
reset refs/heads/main\n\
commit refs/heads/main\nmark :3\nauthor A <a> 0 +0000\ncommitter A <a> 0 +0000\ndata 2\nc1\nM 100644 :1 a\n\n\
commit refs/heads/main\nmark :4\nauthor A <a> 0 +0000\ncommitter A <a> 0 +0000\ndata 2\nc2from :3\nM 100644 :2 s\n\n\
reset refs/tags/t\nfrom :4\n\n\
done\n";
        let mut out = Vec::new();
        filter(&rules(&["bbbb"], &[]), &stream[..], &mut out).unwrap();
        let out = String::from_utf8(out).unwrap();
        assert!(!out.contains("secret"));
        assert!(!out.contains("mark :4"));
        assert!(out.contains("reset refs/tags/t\nfrom :3\n"));
        assert!(
            out.ends_with("reset refs/heads/main\nfrom :3\n\nreset refs/tags/t\nfrom :3\n\ndone\n")
        );
    }

    #[test]
    fn missing_done_is_an_error() {
        let mut out = Vec::new();
        assert!(filter(&Rules::default(), &b"feature done\n"[..], &mut out).is_err());
    }
}
