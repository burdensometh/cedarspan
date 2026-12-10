use super::Client;
use crate::recovery::Owner;
use crate::service::wire;
use crate::version::identity::{self, StoreId};
use crate::version::{disk, validate_name};
use crate::wal::codec::{Encoder, envelope, open_envelope};
use crate::{Error, Result, Seq};
use std::io::Write;
use std::path::{Path, PathBuf};

const MAGIC: [u8; 8] = *b"CEDOUT01";
const BINDING: &str = "BINDING";
const BINDING_VERSION: u8 = 2;
const BINDING_LIMIT: usize = 4096;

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
        ("P", [value]) => {
            wire::value(value)?;
        }
        ("D", []) => {}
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

fn fetch_store_id(client: &mut Client) -> Result<StoreId> {
    let fields = client.expect("IDENTITY", "IDENTITY")?;
    let [text] = fields.as_slice() else {
        return Err(wire::remote_format("store identity"));
    };
    StoreId::from_hex(text).map_err(|_| wire::remote_format("store identity"))
}

fn encode_binding(source: &str, subscription: &str, store: &StoreId) -> Vec<u8> {
    let mut out = Encoder::default();
    out.u8(BINDING_VERSION);
    out.string(source);
    out.string(subscription);
    out.bytes(store.as_bytes());
    envelope(MAGIC, out.finish())
}

fn decode_binding(data: &[u8]) -> Result<(u8, String, String, StoreId)> {
    let mut input = open_envelope(data, MAGIC)?;
    let version = input.u8()?;
    let source = input.string(48)?;
    let subscription = input.string(48)?;
    let store = identity::decode_field(&mut input)?;
    input.end()?;
    Ok((version, source, subscription, store))
}

struct Spool {
    root: PathBuf,
    _owner: Owner,
}

impl Spool {
    /// Opens (or creates) the durable spool directory and verifies that it is
    /// bound to exactly the target store, source and subscription. The store
    /// identity is the stable discriminator between independent libraries
    /// that happen to reuse the same names and delivery numbers. A mismatch
    /// is reported before the caller issues any POLL or ACK.
    fn bind(root: &Path, source: &str, subscription: &str, store: &StoreId) -> Result<Self> {
        disk::ensure_dir(root)?;
        let owner = Owner::acquire(root, true)?;
        let path = root.join(BINDING);
        let bytes = encode_binding(source, subscription, store);
        match disk::read_file(&path, BINDING_LIMIT) {
            Ok(existing) if existing == bytes => {}
            Ok(existing) => {
                let association = match decode_binding(&existing) {
                    Ok((version, old_source, old_sub, old_store)) => format!(
                        "BINDING v{version} is associated with store {} (source {old_source}, \
                         subscription {old_sub}); the connected target is store {} (source {source}, \
                         subscription {subscription})",
                        old_store.to_hex(),
                        store.to_hex(),
                    ),
                    Err(_) => "BINDING is unreadable or from an incompatible format".to_owned(),
                };
                return Err(Error::Conflict(format!(
                    "consume directory {} cannot be used for this target: {association}; \
                     refusing to poll or acknowledge a delivery from another library",
                    root.display(),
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
    // Establish the target library's stable identity before touching the
    // spool directory: this is what makes a reused directory fail closed when
    // the client target was switched to a different store.
    let store = fetch_store_id(client)?;
    let spool = Spool::bind(&options.out, &options.source, &options.subscription, &store)?;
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
