use crate::batch::model::{MAX_KEY, MAX_VALUE};
use crate::{Error, Result};
use std::io::{self, BufRead, Write};

pub const MAX_LINE: usize = 2 * 1024 * 1024;

pub enum Line {
    Eof,
    Complete(String),
    Oversized,
    NonText,
}

pub fn read_line(reader: &mut impl BufRead) -> io::Result<Line> {
    let mut assembled = Vec::new();
    loop {
        let buffer = reader.fill_buf()?;
        if buffer.is_empty() {
            if assembled.is_empty() {
                return Ok(Line::Eof);
            }
            return Ok(Line::NonText);
        }
        let delimiter = buffer.iter().position(|byte| *byte == b'\n');
        let length = delimiter.map_or(buffer.len(), |index| index + 1);
        if assembled.len() + length > MAX_LINE {
            return Ok(Line::Oversized);
        }
        assembled.extend_from_slice(&buffer[..length]);
        reader.consume(length);
        if delimiter.is_some() {
            assembled.pop();
            if assembled.last() == Some(&b'\r') {
                assembled.pop();
            }
            return Ok(match String::from_utf8(assembled) {
                Ok(line) if line.is_ascii() && !line.bytes().any(|b| b < 32 && b != b'\t') => {
                    Line::Complete(line)
                }
                _ => Line::NonText,
            });
        }
    }
}

pub fn write_line(writer: &mut impl Write, line: &str) -> io::Result<()> {
    if line.len() >= MAX_LINE || line.contains(['\n', '\r']) {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid protocol line"));
    }
    writer.write_all(line.as_bytes())?;
    writer.write_all(b"\n")?;
    writer.flush()
}

const HEX: &[u8; 16] = b"0123456789abcdef";

pub fn hex(bytes: &[u8]) -> String {
    if bytes.is_empty() {
        return "-".into();
    }
    let mut text = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        text.push(HEX[(byte >> 4) as usize] as char);
        text.push(HEX[(byte & 15) as usize] as char);
    }
    text
}

fn nibble(byte: u8) -> Result<u8> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err(Error::Invalid("invalid hex digit".into())),
    }
}

pub fn unhex(text: &str, limit: usize) -> Result<Vec<u8>> {
    if text == "-" {
        return Ok(Vec::new());
    }
    if text.is_empty() || text.len() % 2 != 0 {
        return Err(Error::Invalid("expected an even number of hex digits".into()));
    }
    if text.len() / 2 > limit {
        return Err(Error::Limit("hex field exceeds byte limit".into()));
    }
    text.as_bytes().chunks_exact(2).map(|pair| {
        Ok((nibble(pair[0])? << 4) | nibble(pair[1])?)
    }).collect()
}

pub fn key(text: &str) -> Result<Vec<u8>> {
    unhex(text, MAX_KEY)
}

pub fn value(text: &str) -> Result<Vec<u8>> {
    unhex(text, MAX_VALUE)
}

pub fn bound(text: &str) -> Result<Option<Vec<u8>>> {
    if text == "*" {
        Ok(None)
    } else {
        key(text).map(Some)
    }
}

pub fn flag(value: bool) -> u8 {
    u8::from(value)
}

pub fn error_message(error: &Error) -> String {
    let safe: String = error.to_string().chars().map(|c| {
        if c.is_ascii_graphic() || c == ' ' { c } else { '?' }
    }).collect();
    format!("ERR {} {safe}", error.code())
}

pub fn remote_format(what: &str) -> Error {
    Error::Corrupt(format!("invalid {what} response from Cedarspan peer"))
}
