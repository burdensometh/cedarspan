use super::Client;
use crate::service::wire;
use crate::version::{disk, validate_name};
use crate::{Error, Result, Seq};
use std::collections::BTreeSet;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

pub struct HandoffOptions {
    pub id: String,
    pub out: Option<PathBuf>,
    /// Empty means every family reported by the handoff (`*`).
    pub families: Vec<String>,
    pub page: usize,
    pub tail_limit: usize,
    pub wait_ms: u64,
    pub attempts: usize,
    pub verify: bool,
}

/// Local merged projection: family -> key -> (revision, value). A `None`
/// value is a tombstone that must stay absent from a live scan.
#[derive(Default)]
struct Projection {
    families: std::collections::BTreeMap<String, std::collections::BTreeMap<Vec<u8>, (Seq, Option<Vec<u8>>)>>,
}

impl Projection {
    fn apply_cell(&mut self, family: &str, key: Vec<u8>, seq: Seq, value: Option<Vec<u8>>) {
        self.families.entry(family.to_owned()).or_default().insert(key, (seq, value));
    }

    /// Apply one encoded transaction (`seq,token,P:f:k:v,...`). Only the
    /// selected families touch this projection; the batch itself was delivered
    /// whole so cross-family atomicity is preserved at the stream boundary.
    fn apply_transaction(&mut self, selected: &BTreeSet<String>, tx: &str) -> Result<Seq> {
        let mut fields = tx.split(',');
        let seq = fields.next().ok_or_else(|| wire::remote_format("handoff transaction"))?
            .parse::<Seq>().map_err(|_| wire::remote_format("handoff transaction seq"))?;
        let token = fields.next().ok_or_else(|| wire::remote_format("handoff transaction token"))?;
        if token != "-" && !crate::batch::model::valid_token(token) {
            return Err(wire::remote_format("handoff transaction token"));
        }
        let mut operations = 0;
        for operation in fields {
            let mut parts = operation.split(':');
            let kind = parts.next().unwrap_or_default();
            let family = parts.next().ok_or_else(|| wire::remote_format("handoff op family"))?;
            let key_text = parts.next().ok_or_else(|| wire::remote_format("handoff op key"))?;
            let argument = parts.next();
            if parts.next().is_some() {
                return Err(wire::remote_format("handoff op arity"));
            }
            let key = wire::key(key_text)?;
            if selected.contains(family) {
                match (kind, argument) {
                    ("P", Some(value_text)) => {
                        self.apply_cell(family, key, seq, Some(wire::value(value_text)?));
                    }
                    ("D", None) => {
                        self.apply_cell(family, key, seq, None);
                    }
                    _ => return Err(wire::remote_format("handoff operation")),
                }
            }
            operations += 1;
        }
        if operations == 0 {
            return Err(wire::remote_format("handoff empty transaction"));
        }
        Ok(seq)
    }
}

struct Offered {
    id: u64,
    through: Seq,
    observed: Seq,
    transactions: Vec<String>,
}

fn parse_number(field: &str, what: &str) -> Result<u64> {
    field.parse().map_err(|_| wire::remote_format(what))
}

fn poll_tail(client: &mut Client, id: &str, limit: usize) -> Result<Offered> {
    let fields = client.expect(&format!("HANDOFF POLL {id} {limit}"), "HANDOFF")?;
    let [action, delivery, through, observed, count, commits @ ..] = fields.as_slice() else {
        return Err(wire::remote_format("handoff poll"));
    };
    if action != "POLL" {
        return Err(wire::remote_format("handoff poll tag"));
    }
    let delivery = parse_number(delivery, "handoff delivery")?;
    let through = parse_number(through, "handoff through")? as Seq;
    let observed = parse_number(observed, "handoff observed")? as Seq;
    let count = parse_number(count, "handoff count")?;
    if count != commits.len() as u64 || commits.len() > crate::handoff::MAX_TAIL
        || (delivery == 0) != commits.is_empty() || through > observed
    {
        return Err(wire::remote_format("handoff delivery cardinality"));
    }
    let mut previous = 0u64;
    for tx in commits {
        let seq = tx.split(',').next().and_then(|s| s.parse::<u64>().ok())
            .ok_or_else(|| wire::remote_format("handoff transaction order"))?;
        if seq <= previous || seq > through {
            return Err(wire::remote_format("handoff transaction order"));
        }
        previous = seq;
    }
    Ok(Offered { id: delivery, through, observed, transactions: commits.to_vec() })
}

fn parse_snapshot_row(item: &str) -> Result<(Vec<u8>, Seq, Option<Vec<u8>>)> {
    let mut parts = item.split(':');
    let key = parts.next().ok_or_else(|| wire::remote_format("handoff row key"))?;
    let revision = parts.next().ok_or_else(|| wire::remote_format("handoff row revision"))?;
    let cell = parts.next().ok_or_else(|| wire::remote_format("handoff row cell"))?;
    if parts.next().is_some() {
        return Err(wire::remote_format("handoff row arity"));
    }
    let key = wire::key(key)?;
    let seq = revision.parse::<Seq>().map_err(|_| wire::remote_format("handoff row revision"))?;
    if seq == 0 {
        return Err(wire::remote_format("handoff row revision"));
    }
    let value = match cell {
        "!" => None,
        "-" => Some(Vec::new()),
        hex_text => Some(wire::value(hex_text)?),
    };
    Ok((key, seq, value))
}

fn write_meta(dir: &Path, id: &str, base: Seq, families: &[String]) -> Result<()> {
    let content = format!("id={id}\nbase={base}\nfamilies={}\n", families.join(","));
    disk::replace(&dir.join("handoff.meta"), content.as_bytes())
}

fn check_meta(dir: &Path, id: &str) -> Result<()> {
    let path = dir.join("handoff.meta");
    match fs::read_to_string(&path) {
        Ok(text) => {
            let recorded = text.lines().find_map(|line| line.strip_prefix("id="));
            if recorded != Some(id) {
                return Err(Error::Conflict(format!(
                    "handoff directory {} is bound to another identity", dir.display()
                )));
            }
            Ok(())
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// Replay durable delivery spools from an earlier process run so a resumed
/// consumer rebuilds the tail it has already applied.
fn replay_spool(dir: &Path, selected: &BTreeSet<String>, projection: &mut Projection) -> Result<usize> {
    let mut paths = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        if name.to_string_lossy().starts_with("delivery-")
            && name.to_string_lossy().ends_with(".log")
            && entry.file_type()?.is_file()
        {
            paths.push(entry.path());
        }
    }
    paths.sort();
    let mut transactions = 0;
    for path in paths {
        let text = fs::read_to_string(&path)?;
        let mut lines = text.lines();
        let header = lines.next().ok_or_else(|| Error::Corrupt("empty handoff spool".into()))?;
        if !header.starts_with("DELIVERY ") {
            return Err(Error::Corrupt(format!("bad handoff spool header in {}", path.display())));
        }
        for tx in lines {
            if tx.trim().is_empty() {
                continue;
            }
            projection.apply_transaction(selected, tx)?;
            transactions += 1;
        }
    }
    Ok(transactions)
}

fn spool_delivery(dir: &Path, offered: &Offered) -> Result<bool> {
    let path = dir.join(format!("delivery-{:020}.log", offered.id));
    let mut content = format!(
        "DELIVERY {} {} {}\n", offered.id, offered.through, offered.transactions.len()
    );
    for tx in &offered.transactions {
        content.push_str(tx);
        content.push('\n');
    }
    match disk::read_file(&path, wire::MAX_LINE) {
        Ok(existing) if existing.as_slice() == content.as_bytes() => Ok(false),
        Ok(_) => Err(Error::Corrupt(format!("handoff delivery {} spool conflicts", offered.id))),
        Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
            disk::replace(&path, content.as_bytes())?;
            Ok(true)
        }
        Err(error) => Err(error),
    }
}

fn verify_live(
    client: &mut Client,
    families: &[String],
    page: usize,
    projection: &Projection,
) -> Result<u64> {
    let pin = client.expect("PIN", "PIN")?;
    let [pin_seq] = pin.as_slice() else {
        return Err(wire::remote_format("pin"));
    };
    let pin_seq = pin_seq.parse::<Seq>().map_err(|_| wire::remote_format("pin sequence"))?;
    let mut live_total = 0u64;
    for family in families {
        let mut expected: std::collections::BTreeMap<Vec<u8>, (Seq, Vec<u8>)> =
            std::collections::BTreeMap::new();
        let mut after: Option<Vec<u8>> = None;
        loop {
            let after_token = after.as_deref().map(wire::hex).unwrap_or_else(|| "*".into());
            let request = format!("SCAN {family} * * F {after_token} {page}");
            let fields = client.expect(&request, "SCAN")?;
            let [seen, more, examined, rows @ ..] = fields.as_slice() else {
                return Err(wire::remote_format("scan page"));
            };
            if seen.parse::<Seq>().ok() != Some(pin_seq) || examined.parse::<usize>().is_err() {
                return Err(wire::remote_format("scan view"));
            }
            for item in rows {
                let mut parts = item.split(':');
                let key = parts.next().ok_or_else(|| wire::remote_format("scan row"))?;
                let revision = parts.next().ok_or_else(|| wire::remote_format("scan revision"))?;
                let value = parts.next().ok_or_else(|| wire::remote_format("scan value"))?;
                if parts.next().is_some() {
                    return Err(wire::remote_format("scan row arity"));
                }
                let key = wire::key(key)?;
                let seq = revision.parse::<Seq>().map_err(|_| wire::remote_format("scan revision"))?;
                let value = wire::value(value)?;
                if expected.insert(key.clone(), (seq, value)).is_some() {
                    return Err(wire::remote_format("scan duplicate key"));
                }
                after = Some(key);
            }
            if *more == "0" {
                break;
            }
            if *more != "1" || rows.is_empty() {
                return Err(wire::remote_format("scan pagination"));
            }
        }
        live_total += expected.len() as u64;
        let merged = projection.families.get(family);
        for (key, (seq, value)) in &expected {
            match merged.and_then(|map| map.get(key)) {
                Some((mseq, Some(mvalue))) if mseq == seq && mvalue == value => {}
                other => {
                    return Err(Error::Conflict(format!(
                        "handoff merge mismatch in {family} key {}: live={seq}:{} merged={other:?}",
                        wire::hex(key), wire::hex(value)
                    )));
                }
            }
        }
        if let Some(merged) = merged {
            for (key, (seq, value)) in merged {
                match value {
                    Some(_) if expected.contains_key(key) => {}
                    Some(_) => {
                        return Err(Error::Conflict(format!(
                            "handoff merge has extra live {family} key {} at revision {seq}",
                            wire::hex(key)
                        )));
                    }
                    None if expected.contains_key(key) => {
                        return Err(Error::Conflict(format!(
                            "handoff tombstone {family} key {} is live on the server at {}",
                            wire::hex(key),
                            expected[key].0
                        )));
                    }
                    None => {}
                }
            }
        }
    }
    let unpin = client.expect("UNPIN", "UNPIN")?;
    if unpin.as_slice() != [pin_seq.to_string()] {
        return Err(wire::remote_format("unpin sequence"));
    }
    Ok(live_total)
}

pub fn handoff(client: &mut Client, options: HandoffOptions, mut output: impl Write) -> Result<()> {
    if !validate_name(&options.id) {
        return Err(Error::Invalid("invalid handoff identity".into()));
    }
    if !(1..=crate::handoff::MAX_PAGE_ROWS).contains(&options.page) {
        return Err(Error::Invalid("handoff page size out of range".into()));
    }
    if !(1..=crate::handoff::MAX_TAIL).contains(&options.tail_limit) {
        return Err(Error::Invalid("handoff tail limit out of range".into()));
    }
    if options.wait_ms > 30_000 {
        return Err(Error::Invalid("handoff wait exceeds 30 seconds".into()));
    }
    if options.attempts == 0 {
        return Err(Error::Invalid("handoff attempts must be positive".into()));
    }
    if let Some(dir) = &options.out {
        disk::ensure_dir(dir)?;
        check_meta(dir, &options.id)?;
    }

    let selection = if options.families.is_empty() {
        "*".to_owned()
    } else {
        options.families.join(",")
    };
    let mut projection = Projection::default();

    // 1. Begin / resume the durable identity at one shared commit position.
    let fields = client.expect(&format!("HANDOFF BEGIN {} {selection}", options.id), "HANDOFF")?;
    let [action, id, base_text, duplicate_text, rows_text, family_csv] = fields.as_slice() else {
        return Err(wire::remote_format("handoff begin"));
    };
    if action != "BEGIN" || id != &options.id {
        return Err(wire::remote_format("handoff begin identity"));
    }
    let base = base_text.parse::<Seq>().map_err(|_| wire::remote_format("handoff base"))?;
    let duplicate = *duplicate_text == "1";
    let snapshot_rows = rows_text.parse::<u64>().map_err(|_| wire::remote_format("handoff rows"))?;
    let families: Vec<String> = if *family_csv == "*" {
        Vec::new()
    } else {
        family_csv.split(',').filter(|name| !name.is_empty()).map(str::to_owned).collect()
    };
    if families.is_empty() {
        return Err(wire::remote_format("handoff family selection"));
    }
    // The server's BEGIN receipt is the authoritative selection for filtering
    // tail operations and verification.
    let selected: BTreeSet<String> = families.iter().cloned().collect();
    if let Some(dir) = &options.out {
        write_meta(dir, &options.id, base, &families)?;
    }
    writeln!(
        output,
        "HANDOFF_BEGIN id={} base={} duplicate={} rows={} families={}",
        id, base, duplicate as u8, snapshot_rows, family_csv
    )?;
    output.flush()?;

    // 2. Export every family's frozen snapshot with resumable key cursors.
    let mut collected = 0u64;
    for family in &families {
        let mut after: Option<Vec<u8>> = None;
        loop {
            let after_token = after.as_deref().map(wire::hex).unwrap_or_else(|| "*".into());
            let request = format!("HANDOFF PAGE {} {family} {after_token} {}", options.id, options.page);
            let fields = client.expect(&request, "HANDOFF")?;
            let [action, pid, pbase, pfamily, more, examined, rows @ ..] = fields.as_slice() else {
                return Err(wire::remote_format("handoff page"));
            };
            if action != "PAGE" || pid != &options.id || pfamily != family
                || pbase.parse::<Seq>().map_err(|_| wire::remote_format("handoff page base"))? != base
                || examined.parse::<usize>().is_err()
            {
                return Err(wire::remote_format("handoff page echo"));
            }
            let mut last_key: Option<Vec<u8>> = None;
            for item in rows {
                let (key, seq, cell) = parse_snapshot_row(item)?;
                projection.apply_cell(family, key.clone(), seq, cell);
                last_key = Some(key);
                collected += 1;
            }
            if *more == "0" {
                break;
            }
            if *more != "1" || rows.is_empty() || last_key.is_none() {
                return Err(wire::remote_format("handoff page pagination"));
            }
            after = last_key;
        }
        writeln!(output, "HANDOFF_FAMILY {family}")?;
        output.flush()?;
    }
    if collected != snapshot_rows {
        return Err(Error::Corrupt(format!(
            "handoff snapshot row count mismatch: collected {collected}, receipt reports {snapshot_rows}"
        )));
    }

    // A resumed client process rebuilds already-spooled tail effects on top of
    // the freshly re-exported base snapshot. Re-applying a pending delivery
    // returned by the server later is idempotent (same revision and bytes).
    if let Some(dir) = &options.out {
        let replayed = replay_spool(dir, &selected, &mut projection)?;
        if replayed > 0 {
            writeln!(output, "HANDOFF_SPOOL_REPLAY transactions={replayed}")?;
            output.flush()?;
        }
    }

    // 3. The snapshot receipt; retrying DONE after a lost reply is idempotent.
    let fields = client.expect(&format!("HANDOFF DONE {}", options.id), "HANDOFF")?;
    let [action, done_id, done_base, done_rows, done_dup] = fields.as_slice() else {
        return Err(wire::remote_format("handoff done"));
    };
    if action != "DONE" || done_id != &options.id
        || done_base.parse::<Seq>().map_err(|_| wire::remote_format("handoff done base"))? != base
        || done_rows.parse::<u64>().map_err(|_| wire::remote_format("handoff done rows"))? != snapshot_rows
    {
        return Err(wire::remote_format("handoff done receipt"));
    }
    writeln!(output, "HANDOFF_DONE id={id} base={base} rows={snapshot_rows} duplicate={done_dup}")?;
    output.flush()?;

    // 4. Drain the complete-batch tail, spooling each delivery before ACK.
    let mut tail_commits = 0usize;
    let mut tail_through = base;
    for _ in 0..options.attempts {
        let offered = poll_tail(client, &options.id, options.tail_limit)?;
        if offered.id != 0 {
            if let Some(dir) = &options.out {
                spool_delivery(dir, &offered)?;
            }
            for tx in &offered.transactions {
                let seq = projection.apply_transaction(&selected, tx)?;
                tail_through = tail_through.max(seq);
            }
            tail_commits += offered.transactions.len();
            let acked = client.expect(&format!("HANDOFF ACK {} {}", options.id, offered.id), "HANDOFF")?;
            let [action, cursor, duplicate] = acked.as_slice() else {
                return Err(wire::remote_format("handoff ack"));
            };
            if action != "ACK" {
                return Err(wire::remote_format("handoff ack tag"));
            }
            tail_through = cursor.parse::<Seq>().map_err(|_| wire::remote_format("handoff ack cursor"))?;
            writeln!(
                output,
                "HANDOFF_DELIVERY id={} through={} commits={} ack_duplicate={}",
                offered.id, offered.through, offered.transactions.len(), duplicate
            )?;
            output.flush()?;
            continue;
        }
        if offered.through < offered.observed {
            continue;
        }
        if options.wait_ms == 0 {
            break;
        }
        let waited = client.expect(&format!("WAIT {} {}", offered.observed, options.wait_ms), "WAIT")?;
        let [seen] = waited.as_slice() else {
            return Err(wire::remote_format("wait"));
        };
        if seen.parse::<Seq>().map_err(|_| wire::remote_format("wait position"))? < offered.observed {
            return Err(wire::remote_format("wait position"));
        }
    }

    let live = if options.verify {
        verify_live(client, &families, options.page, &projection)?
    } else {
        0
    };
    writeln!(
        output,
        "HANDOFF_OK id={} base={} tail_commits={} cursor={} snapshot_rows={} live_rows={} verified={}",
        options.id, base, tail_commits, tail_through, snapshot_rows, live,
        u8::from(options.verify)
    )?;
    output.flush()?;
    Ok(())
}
