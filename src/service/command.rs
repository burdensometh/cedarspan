use super::{automation, wire};
use crate::batch::model::{Condition, MAX_CHECKS, MAX_OPERATIONS, Mutation, Request, Test};
use crate::family::range::{Direction, Range};
use crate::feed::Start;
use crate::version::validate_name;
use crate::{Error, Result, Seq};
use std::str::FromStr;

pub const MAX_MULTIGET: usize = 32;

fn number<T: FromStr>(value: &str, label: &str) -> Result<T> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(Error::Invalid(format!("invalid {label}")));
    }
    value.parse().map_err(|_| Error::Invalid(format!("invalid {label}")))
}

fn name(value: &str) -> Result<String> {
    if !validate_name(value) {
        return Err(Error::Invalid("invalid identifier".into()));
    }
    Ok(value.to_owned())
}

pub type Target = (String, Vec<u8>);

#[derive(Debug)]
pub enum HandoffCommand {
    Begin { id: String, selection: Vec<String> },
    Page { id: String, family: String, after: Option<Vec<u8>>, limit: usize },
    Done { id: String },
    Poll { id: String, limit: usize },
    Ack { id: String, delivery: u64 },
    List,
}

pub enum Command {
    Ping,
    Quit,
    Help,
    Create(String),
    Batch(Request),
    Pin,
    Unpin,
    Families,
    Get(Target),
    MultiGet(Vec<Target>),
    Scan { family: String, range: Range, limit: usize },
    Flush(String),
    Compact(String),
    Status,
    Wal { after: Seq, limit: usize },
    Runs { family: String, after: u64, limit: usize, verify: bool },
    Wait { after: Seq, milliseconds: u64 },
    Subscribe { name: String, start: Start, families: Vec<String> },
    Unsubscribe(String),
    Poll { name: String, limit: usize },
    Confirm { name: String, id: u64 },
    Subs,
    Control,
    Resume,
    Checkpoint(String),
    Handoff(HandoffCommand),
    Auto(automation::Command),
}

pub const COMMANDS: &str = "PING QUIT HELP CREATE BATCH PIN UNPIN FAMILIES GET MULTIGET SCAN FLUSH COMPACT STATUS WAL RUNS WAIT SUBSCRIBE UNSUBSCRIBE POLL ACK SUBS CONTROL RESUME CHECKPOINT HANDOFF AUTO";

fn target(field: &str) -> Result<Target> {
    let (family, key) = field.split_once(':')
        .ok_or_else(|| Error::Invalid("expected family:key pair".into()))?;
    Ok((name(family)?, wire::key(key)?))
}

fn operation(field: &str, request: &mut Request) -> Result<()> {
    let mut fields = field.split(':');
    let kind = fields.next().unwrap_or_default();
    let family = fields.next().ok_or_else(|| Error::Invalid("missing operation family".into()))?;
    let key = fields.next().ok_or_else(|| Error::Invalid("missing operation key".into()))?;
    let family = name(family)?;
    let key = wire::key(key)?;
    let argument = fields.next();
    if fields.next().is_some() {
        return Err(Error::Invalid("too many operation fields".into()));
    }
    match (kind, argument) {
        ("P", Some(value)) => {
            request.writes.push(Mutation { family, key, value: Some(wire::value(value)?) });
        }
        ("D", None) => {
            request.writes.push(Mutation { family, key, value: None });
        }
        ("M", None) => {
            request.checks.push(Condition { family, key, test: Test::Missing });
        }
        ("E", Some(value)) => {
            request.checks.push(Condition { family, key, test: Test::Value(wire::value(value)?) });
        }
        ("R", Some(revision)) => {
            request.checks.push(Condition { family, key, test: Test::Revision(number(revision, "revision")?) });
        }
        _ => {
            return Err(Error::Invalid("unknown batch operation or wrong arity".into()));
        }
    }
    if request.writes.len() > MAX_OPERATIONS || request.checks.len() > MAX_CHECKS {
        return Err(Error::Limit("batch operation count exceeds limit".into()));
    }
    Ok(())
}

fn parse_batch(token: &str, fields: &[&str]) -> Result<Command> {
    let mut request = Request::default();
    if token != "-" {
        request.token = Some(token.to_owned());
    }
    for field in fields {
        operation(field, &mut request)?;
    }
    request.validate()?;
    Ok(Command::Batch(request))
}

fn selectors(selectors: &str) -> Result<Vec<String>> {
    if selectors == "*" {
        return Ok(Vec::new());
    }
    let mut names = selectors.split(',').map(name)
        .take(crate::version::MAX_FAMILIES + 1).collect::<Result<Vec<_>>>()?;
    let count = names.len();
    if count > crate::version::MAX_FAMILIES {
        return Err(Error::Limit("too many subscription selectors".into()));
    }
    names.sort_unstable();
    names.dedup();
    if names.len() != count {
        return Err(Error::Invalid("duplicate subscription selector".into()));
    }
    Ok(names)
}

fn parse_scan(family: &str, lower: &str, upper: &str, direction: &str, after: &str, limit: &str) -> Result<Command> {
    let direction = match direction {
        "F" => Direction::Forward,
        "R" => Direction::Reverse,
        _ => return Err(Error::Invalid("expected scan direction F or R".into())),
    };
    let range = Range {
        lower: wire::bound(lower)?,
        upper: wire::bound(upper)?,
        after: wire::bound(after)?,
        direction,
    };
    range.validate()?;
    Ok(Command::Scan { family: name(family)?, range, limit: number(limit, "scan limit")? })
}

pub fn parse(line: &str) -> Result<Command> {
    let fields = line.split_ascii_whitespace()
        .take(MAX_OPERATIONS + MAX_CHECKS + 3).collect::<Vec<_>>();
    match fields.as_slice() {
        ["PING"] => Ok(Command::Ping),
        ["QUIT"] => Ok(Command::Quit),
        ["HELP"] => Ok(Command::Help),
        ["CREATE", family] => Ok(Command::Create(name(family)?)),
        ["BATCH", token, rest @ ..] => parse_batch(token, rest),
        ["PIN"] => Ok(Command::Pin),
        ["UNPIN"] => Ok(Command::Unpin),
        ["FAMILIES"] => Ok(Command::Families),
        ["GET", family, key] => Ok(Command::Get((name(family)?, wire::key(key)?))),
        ["MULTIGET", rest @ ..] if !rest.is_empty() && rest.len() <= MAX_MULTIGET => {
            Ok(Command::MultiGet(rest.iter().map(|field| target(field)).collect::<Result<_>>()?))
        }
        ["SCAN", family, lower, upper, direction, after, limit] => {
            parse_scan(family, lower, upper, direction, after, limit)
        }
        ["FLUSH", family] => Ok(Command::Flush(name(family)?)),
        ["COMPACT", family] => Ok(Command::Compact(name(family)?)),
        ["STATUS"] => Ok(Command::Status),
        ["WAL", after, limit] => Ok(Command::Wal {
            after: number(after, "segment cursor")?,
            limit: number(limit, "segment limit")?,
        }),
        ["RUNS", family, after, limit, mode] => {
            let verify = match *mode {
                "LIST" => false,
                "VERIFY" => true,
                _ => return Err(Error::Invalid("expected run mode LIST or VERIFY".into())),
            };
            Ok(Command::Runs {
                family: name(family)?,
                after: number(after, "table cursor")?,
                limit: number(limit, "run limit")?,
                verify,
            })
        }
        ["WAIT", after, milliseconds] => Ok(Command::Wait {
            after: number(after, "commit position")?,
            milliseconds: number(milliseconds, "timeout")?,
        }),
        ["SUBSCRIBE", sub, after, selection] => Ok(Command::Subscribe {
            name: name(sub)?,
            start: if *after == "LATEST" { Start::Latest } else { Start::After(number(after, "subscription position")?) },
            families: selectors(selection)?,
        }),
        ["UNSUBSCRIBE", sub] => Ok(Command::Unsubscribe(name(sub)?)),
        ["POLL", sub, limit] => Ok(Command::Poll {
            name: name(sub)?,
            limit: number(limit, "delivery limit")?,
        }),
        ["ACK", sub, identity] => Ok(Command::Confirm {
            name: name(sub)?,
            id: number(identity, "delivery identity")?,
        }),
        ["SUBS"] => Ok(Command::Subs),
        ["CONTROL"] => Ok(Command::Control),
        ["RESUME"] => Ok(Command::Resume),
        ["CHECKPOINT", destination] => Ok(Command::Checkpoint(name(destination)?)),
        ["HANDOFF", "BEGIN", id, selection] => Ok(Command::Handoff(HandoffCommand::Begin {
            id: name(id)?,
            selection: selectors(selection)?,
        })),
        ["HANDOFF", "PAGE", id, family, after, limit] => Ok(Command::Handoff(HandoffCommand::Page {
            id: name(id)?,
            family: name(family)?,
            after: wire::bound(after)?,
            limit: number(limit, "handoff page limit")?,
        })),
        ["HANDOFF", "DONE", id] => Ok(Command::Handoff(HandoffCommand::Done { id: name(id)? })),
        ["HANDOFF", "POLL", id, limit] => Ok(Command::Handoff(HandoffCommand::Poll {
            id: name(id)?,
            limit: number(limit, "handoff delivery limit")?,
        })),
        ["HANDOFF", "ACK", id, identity] => Ok(Command::Handoff(HandoffCommand::Ack {
            id: name(id)?,
            delivery: number(identity, "handoff delivery identity")?,
        })),
        ["HANDOFF", "LIST"] => Ok(Command::Handoff(HandoffCommand::List)),
        ["AUTO", words @ ..] => automation::parse(words).map(Command::Auto),
        _ => Err(Error::Invalid("unknown command or wrong number of arguments".into())),
    }
}
