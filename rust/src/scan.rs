//! Go's `bufio.Scanner` splitting lines, over a body as it arrives, and Go's
//! `strings.TrimSpace`.

use std::io::Read;

/// Go's `bufio.ErrTooLong`.
pub(crate) const TOO_LONG: &str = "bufio.Scanner: token too long";

/// Lines of a stream as Go's scanner gives them: split at line feeds with a carriage return
/// before one dropped, a last line without one given at the end, and the scan failing once
/// a line reaches `max` bytes. After a failed read the bytes already read are given as a
/// last line, as Go's scanner gives them, and only then the failure.
pub(crate) struct Lines<R> {
    r: R,
    max: usize,
    buf: Vec<u8>,
    start: usize,
    done: bool,
    err: Option<String>,
}

impl<R: Read> Lines<R> {
    pub(crate) fn new(r: R, max: usize) -> Lines<R> {
        Lines {
            r,
            max,
            buf: Vec::new(),
            start: 0,
            done: false,
            err: None,
        }
    }

    /// The next line, or none at the end, after which [`Lines::err`] says why it ended.
    pub(crate) fn next_line(&mut self) -> Option<Vec<u8>> {
        loop {
            let pending = &self.buf[self.start..];
            if let Some(i) = pending.iter().position(|&c| c == b'\n') {
                let line = drop_cr(&pending[..i]).to_vec();
                self.start += i + 1;
                return Some(line);
            }
            if self.done {
                if pending.is_empty() {
                    return None;
                }
                let line = drop_cr(pending).to_vec();
                self.start = self.buf.len();
                return Some(line);
            }
            // Go's buffer is full once the line has max bytes with no line feed among them.
            if pending.len() >= self.max {
                self.err = Some(TOO_LONG.to_string());
                self.buf.clear();
                self.start = 0;
                self.done = true;
                return None;
            }
            if self.start > 0 {
                self.buf.drain(..self.start);
                self.start = 0;
            }
            let mut chunk = [0u8; 32 << 10];
            let want = chunk.len().min(self.max - self.buf.len());
            match self.r.read(&mut chunk[..want]) {
                Ok(0) => self.done = true,
                Ok(n) => self.buf.extend_from_slice(&chunk[..n]),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(e) => {
                    self.err = Some(e.to_string());
                    self.done = true;
                }
            }
        }
    }

    /// Why the lines ended, or none for the stream's end: Go's `scanner.Err()`.
    pub(crate) fn err(&self) -> Option<&str> {
        self.err.as_deref()
    }
}

fn drop_cr(line: &[u8]) -> &[u8] {
    line.strip_suffix(b"\r").unwrap_or(line)
}

/// Go's `strings.TrimSpace` over bytes: Unicode white space off both ends, a byte that is
/// no UTF-8 stopping it as Go's U+FFFD does.
pub(crate) fn trim_space(mut s: &[u8]) -> &[u8] {
    while let Some((c, n)) = first_char(s)
        && c.is_whitespace()
    {
        s = &s[n..];
    }
    while let Some((c, n)) = last_char(s)
        && c.is_whitespace()
    {
        s = &s[..s.len() - n];
    }
    s
}

fn first_char(s: &[u8]) -> Option<(char, usize)> {
    (1..=4.min(s.len())).find_map(|n| {
        std::str::from_utf8(&s[..n])
            .ok()
            .and_then(|t| t.chars().next().map(|c| (c, n)))
    })
}

fn last_char(s: &[u8]) -> Option<(char, usize)> {
    (1..=4.min(s.len())).find_map(|n| {
        std::str::from_utf8(&s[s.len() - n..])
            .ok()
            .and_then(|t| t.chars().next().map(|c| (c, n)))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn all(data: &[u8], max: usize) -> (Vec<Vec<u8>>, Option<String>) {
        let mut l = Lines::new(data, max);
        let mut out = Vec::new();
        while let Some(line) = l.next_line() {
            out.push(line);
        }
        (out, l.err().map(str::to_string))
    }

    #[test]
    fn lines_as_gos_scanner_gives_them() {
        let (lines, err) = all(b"a\r\nb\n\nc", 10);
        assert_eq!(lines, [&b"a"[..], b"b", b"", b"c"]);
        assert_eq!(err, None);
        // A line needs room for its line feed: 9 bytes and one fit in 10, 10 don't.
        assert_eq!(all(b"123456789\nx", 10).0.len(), 2);
        assert_eq!(
            all(b"1234567890\nx", 10),
            (vec![], Some(TOO_LONG.to_string()))
        );
        assert_eq!(all(b"123456789", 10).0, [b"123456789"]);
        assert_eq!(all(b"1234567890", 10), (vec![], Some(TOO_LONG.to_string())));
    }

    #[test]
    fn trim_space_as_gos() {
        assert_eq!(trim_space(" \t\u{a0}x y\u{3000}\r\n".as_bytes()), b"x y");
        assert_eq!(trim_space(b"\xff x \xff"), b"\xff x \xff");
        assert_eq!(trim_space(b"   "), b"");
    }
}
