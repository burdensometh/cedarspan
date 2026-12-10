mod consume;
mod history;
mod snapshot;

pub use consume::{ConsumeOptions, consume};
pub use history::{HistoryOptions, history};
pub use snapshot::{DumpOptions, dump};

use super::wire::{self, Line};
use crate::{Error, Result};
use std::io::{BufReader, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

pub struct Client {
    reader: BufReader<TcpStream>,
    writer: TcpStream,
}

impl Client {
    pub fn connect(address: SocketAddr, timeout: Duration) -> Result<Self> {
        if timeout.is_zero() {
            return Err(Error::Invalid("client timeout must be positive".into()));
        }
        let writer = TcpStream::connect_timeout(&address, timeout)?;
        writer.set_nodelay(true)?;
        writer.set_read_timeout(Some(timeout))?;
        writer.set_write_timeout(Some(timeout))?;
        let reader = BufReader::new(writer.try_clone()?);
        Ok(Self { reader, writer })
    }

    pub fn request(&mut self, command: &str) -> Result<String> {
        if command.is_empty() || !command.is_ascii() {
            return Err(Error::Invalid("expected a nonempty ASCII command line".into()));
        }
        wire::write_line(&mut self.writer, command)?;
        match wire::read_line(&mut self.reader)? {
            Line::Complete(response) if response.starts_with("OK ") || response.starts_with("ERR ") => Ok(response),
            Line::Eof => Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "store closed connection").into()),
            _ => Err(wire::remote_format("line")),
        }
    }

    pub fn expect(&mut self, command: &str, label: &str) -> Result<Vec<String>> {
        let line = self.request(command)?;
        if line.starts_with("ERR ") {
            return Err(Error::Conflict(line));
        }
        let mut fields = line.split_ascii_whitespace();
        if fields.next() != Some("OK") || fields.next() != Some(label) {
            return Err(wire::remote_format(label));
        }
        Ok(fields.map(str::to_owned).collect())
    }
}

pub fn script(
    client: &mut Client,
    input: impl std::io::BufRead,
    mut output: impl Write,
    keep_going: bool,
) -> Result<()> {
    let mut input = input;
    let mut failure = None;
    loop {
        let line = match wire::read_line(&mut input)? {
            Line::Eof => break,
            Line::Complete(line) => line,
            Line::Oversized => return Err(Error::Limit("script command is too long".into())),
            Line::NonText => return Err(Error::Invalid("script commands require complete ASCII lines".into())),
        };
        let command = line.trim();
        if command.is_empty() || command.starts_with('#') {
            continue;
        }
        let response = client.request(command)?;
        writeln!(output, "{response}")?;
        output.flush()?;
        if response.starts_with("ERR ") {
            if !keep_going {
                return Err(Error::Conflict(response));
            }
            failure.get_or_insert(response);
        } else if command == "QUIT" {
            break;
        }
    }
    if let Some(failure) = failure {
        return Err(Error::Conflict(failure));
    }
    Ok(())
}
