use super::Client;
use crate::recovery::Owner;
use crate::service::wire;
use crate::version::{disk, validate_name};
use crate::wal::codec::{Decoder, Encoder, envelope, open_envelope};
use crate::{Error, Result, Seq};
use std::io::Write;
use std::path::{Path, PathBuf};

const MAGIC: [u8; 8] = *b"CEDOUT01";
const BINDING: &str = "BINDING";

pub struct ConsumeOptions {
    pub subscription: String,
    pub source: String,
    pub out: PathBuf,
    pub page: usize,
    pub attempts: usize,
    pub wait_ms: u64,
}

struct Offered {
    id: u64,
    through: Seq,
    observed: Seq,
    transactions: Vec<String>,
}

fn parse_number(field: &str) -> Result<u64> {
    field.parse().map_err(|_| wire::remote_format("delivery boundary"))
}

/// Validate the before-image sentinel: `*` (never existed), `!` (tombstone), or
/// hex bytes where `-` denotes empty bytes.
fn validate_prior(field: &str) -> Result<()> {
    match field {
        "*" | "!" => Ok(()),
        other => wire::value(other).map(|_| ()),
    }
}

fn validate_operation(field: &str) -> Result<()> {
    let columns = field.split(':').collect::<Vec<_>>();
    let [kind, family, key, value @ ..] = columns.as_slice() else {
        return Err(wire::remote_format("delivery operation"));
    };
    if !validate_name(family) {
        return Err(wire::remote_format("delivery family"));
    }
    wire::key(key)?;
    match (*kind, value) {
        ("P", [value, prior]) => {
            wire::value(value)?;
            validate_prior(prior)?;
        }
        ("D", [prior]) => validate_prior(prior)?,
        _ => return Err(wire::remote_format("delivery operation tag")),
    }
    Ok(())
}

fn validate_transaction(field: &str, previous: Seq, through: Seq) -> Result<Seq> {
    let mut fields = field.split(',');
    let seq = parse_number(fields.next().ok_or_else(|| wire::remote_format("delivery transaction"))?)?;
    let token = fields.next().ok_or_else(|| wire::remote_format("delivery request identity"))?;
    if seq <= previous || seq > through || (token != "-" && !crate::batch::model::valid_token(token)) {
        return Err(wire::remote_format("delivery transaction order"));
    }
    let mut count = 0;
    for op in fields {
        validate_operation(op)?;
        count += 1;
    }
    if count == 0 || count > crate::batch::model::MAX_OPERATIONS {
        return Err(wire::remote_format("delivery transaction size"));
    }
    Ok(seq)
}

fn request(client: &mut Client, sub: &str, limit: usize) -> Result<Offered> {
    let fields = client.expect(&format!("POLL {sub} {limit}"), "POLL")?;
    let [id, through, observed, count, commits @ ..] = fields.as_slice() else {
        return Err(wire::remote_format("delivery"));
    };
    let id = parse_number(id)?;
    let through = parse_number(through)?;
    let observed = parse_number(observed)?;
    if parse_number(count)? != commits.len() as u64 || commits.len() > crate::feed::catalog::MAX_DELIVERY
        || (id == 0) != commits.is_empty() || through > observed
    {
        return Err(wire::remote_format("delivery cardinality"));
    }
    let mut previous = 0;
    for item in commits {
        previous = validate_transaction(item, previous, through)?;
    }
    Ok(Offered { id, through, observed, transactions: commits.to_vec() })
}

struct Spool {
    root: PathBuf,
    _owner: Owner,
}

impl Spool {
    fn bind(root: &Path, source: &str, subscription: &str) -> Result<Self> {
        disk::ensure_dir(root)?;
        let owner = Owner::acquire(root, true)?;
        let path = root.join(BINDING);
        let mut out = Encoder::default();
        out.string(source);
        out.string(subscription);
        let bytes = envelope(MAGIC, out.finish());
        match disk::read_file(&path, 4096) {
            Ok(existing) if existing == bytes => {}
            Ok(existing) => {
                let mut input = open_envelope(&existing, MAGIC)?;
                let associated_source = input.string(48)?;
                let associated_sub = input.string(48)?;
                input.end()?;
                return Err(Error::Conflict(format!(
                    "spool is associated with source {associated_source} and subscription {associated_sub}"
                )));
            }
            Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                disk::replace(&path, &bytes)?;
            }
            Err(error) => return Err(error),
        }
        Ok(Self { root: root.to_owned(), _owner: owner })
    }

    fn deliver(&self, offered: &Offered) -> Result<bool> {
        let path = self.root.join(format!("delivery-{:020}.log", offered.id));
        let mut output = format!("DELIVERY {} {} {}\n", offered.id, offered.through, offered.transactions.len());
        for commit in &offered.transactions {
            output.push_str(commit);
            output.push('\n');
        }
        match disk::read_file(&path, wire::MAX_LINE) {
            Ok(existing) if existing == output.as_bytes() => Ok(false),
            Ok(_) => Err(Error::Corrupt(format!("delivery {} conflicts with existing spool", offered.id))),
            Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                disk::replace(&path, output.as_bytes())?;
                Ok(true)
            }
            Err(error) => Err(error),
        }
    }
}

fn confirm(client: &mut Client, sub: &str, offered: &Offered) -> Result<()> {
    let fields = client.expect(&format!("ACK {sub} {}", offered.id), "ACK")?;
    let [cursor, duplicate] = fields.as_slice() else {
        return Err(wire::remote_format("confirmation"));
    };
    let cursor = parse_number(cursor)?;
    if cursor < offered.through || !matches!(duplicate.as_str(), "0" | "1") {
        return Err(wire::remote_format("confirmation position"));
    }
    Ok(())
}

pub fn consume(client: &mut Client, options: ConsumeOptions, mut output: impl Write) -> Result<()> {
    if !validate_name(&options.source) || !validate_name(&options.subscription)
        || !(1..=crate::feed::catalog::MAX_DELIVERY).contains(&options.page)
        || !(1..=100_000).contains(&options.attempts) || options.wait_ms > 30_000
    {
        return Err(Error::Invalid("invalid consume settings".into()));
    }
    let spool = Spool::bind(&options.out, &options.source, &options.subscription)?;
    for _ in 0..options.attempts {
        let offered = request(client, &options.subscription, options.page)?;
        if offered.id != 0 {
            let created = spool.deliver(&offered)?;
            confirm(client, &options.subscription, &offered)?;
            writeln!(output, "CONFIRMED {} {} {}", offered.id, offered.through, wire::flag(created))?;
            output.flush()?;
            continue;
        }
        if offered.through < offered.observed {
            continue;
        }
        if options.wait_ms == 0 {
            writeln!(output, "IDLE {}", offered.through)?;
            output.flush()?;
            return Ok(());
        }
        let request = format!("WAIT {} {}", offered.observed, options.wait_ms);
        let fields = client.expect(&request, "WAIT")?;
        let [seen] = fields.as_slice() else {
            return Err(wire::remote_format("wait"));
        };
        if parse_number(seen)? < offered.observed {
            return Err(wire::remote_format("wait position"));
        }
    }
    Ok(())
}
