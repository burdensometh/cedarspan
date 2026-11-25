use super::{Cell, Rows};
use crate::batch::model::{MAX_KEY, MAX_VALUE};
use crate::version::{TableRef, disk, table_name};
use crate::wal::codec::{Decoder, Encoder, envelope, open_envelope};
use crate::{Error, FamilyId, Result};
use std::path::Path;
use std::fs::File;
use std::sync::Arc;

const MAGIC: [u8; 8] = *b"CEDSST01";
pub const MAX_BYTES: usize = 128 * 1024 * 1024;
pub const MAX_ROWS: usize = 1_000_000;

#[derive(Clone, Debug)]
pub struct Run {
    pub descriptor: TableRef,
    pub rows: Arc<Rows>,
}

fn summary(rows: &Rows, number: u64, bytes: u64) -> Result<TableRef> {
    let (min_seq, max_seq) = rows.values().fold((u64::MAX, 0), |(low, high), cell| {
        (low.min(cell.seq), high.max(cell.seq))
    });
    if min_seq == 0 || max_seq == 0 || rows.len() > MAX_ROWS {
        return Err(Error::Limit("table has invalid extent".into()));
    }
    Ok(TableRef { number, min_seq, max_seq, rows: rows.len() as u64, bytes })
}

fn encode(family: FamilyId, number: u64, rows: &Rows) -> Result<Vec<u8>> {
    if rows.len() > MAX_ROWS {
        return Err(Error::Limit("too many sorted table rows".into()));
    }
    let size: usize = rows.iter().map(|(key, cell)| cell.cost(key.len())).sum();
    if size + 36 > MAX_BYTES {
        return Err(Error::Limit("sorted table too large".into()));
    }
    let mut out = Encoder::default();
    out.u32(family);
    out.u64(number);
    out.u32(rows.len() as u32);
    for (key, cell) in rows {
        out.bytes(key);
        out.u64(cell.seq);
        match &cell.value {
            Some(value) => {
                out.u8(1);
                out.bytes(value);
            }
            None => out.u8(0),
        }
    }
    Ok(envelope(MAGIC, out.finish()))
}

fn decode(bytes: &[u8], family: FamilyId, descriptor: &TableRef) -> Result<Rows> {
    let mut input = open_envelope(bytes, MAGIC)?;
    if input.u32()? != family || input.u64()? != descriptor.number {
        return Err(Error::Corrupt("sorted table identity differs from manifest".into()));
    }
    let count = input.count(MAX_ROWS)?;
    if count as u64 != descriptor.rows {
        return Err(Error::Corrupt("sorted table row count differs from manifest".into()));
    }
    let mut rows = Rows::new();
    for _ in 0..count {
        let key = input.bytes(MAX_KEY)?.to_vec();
        let seq = input.u64()?;
        if seq < descriptor.min_seq || seq > descriptor.max_seq {
            return Err(Error::Corrupt("sorted table row beyond revision bounds".into()));
        }
        if rows.last_key_value().is_some_and(|(previous, _)| previous >= &key) {
            return Err(Error::Corrupt("sorted table keys out of order".into()));
        }
        let value = match input.u8()? {
            0 => None,
            1 => Some(input.bytes(MAX_VALUE)?.to_vec()),
            _ => return Err(Error::Corrupt("invalid sorted table row tag".into())),
        };
        rows.insert(key, Cell { seq, value });
    }
    input.end()?;
    let actual = summary(&rows, descriptor.number, bytes.len() as u64)
        .map_err(|e| Error::Corrupt(e.to_string()))?;
    if actual != *descriptor {
        return Err(Error::Corrupt("sorted table bounds differ from manifest".into()));
    }
    Ok(rows)
}

impl Run {
    pub fn verify_handle(file: File, family: FamilyId, descriptor: &TableRef, expected: &Rows) -> Result<()> {
        let bytes = disk::read_handle(file, MAX_BYTES, "published sorted table")?;
        let actual = decode(&bytes, family, descriptor)?;
        if &actual != expected {
            return Err(Error::Corrupt(format!("sorted table {} differs from its opened view", descriptor.number)));
        }
        Ok(())
    }

    pub fn save(dir: &Path, family: FamilyId, number: u64, rows: Arc<Rows>) -> Result<Self> {
        let bytes = encode(family, number, &rows)?;
        let descriptor = summary(&rows, number, bytes.len() as u64)?;
        let target = dir.join(table_name(family, number));
        if target.try_exists()? {
            return Err(Error::Corrupt(format!("table already exists: {}", target.display())));
        }
        disk::replace(&target, &bytes)?;
        Ok(Self { descriptor, rows })
    }

    pub fn load(dir: &Path, family: FamilyId, descriptor: &TableRef) -> Result<Self> {
        let path = dir.join(descriptor.filename(family));
        let bytes = disk::read_file(&path, MAX_BYTES).map_err(|error| match error {
            Error::Io(ref cause) if cause.kind() == std::io::ErrorKind::NotFound => {
                Error::Corrupt(format!("published table missing: {}", path.display()))
            }
            other => other,
        })?;
        if bytes.len() as u64 != descriptor.bytes {
            return Err(Error::Corrupt(format!("table size mismatch: {}", path.display())));
        }
        let rows = decode(&bytes, family, descriptor).map_err(|error| match error {
            Error::Corrupt(message) => Error::Corrupt(format!("{}: {message}", path.display())),
            other => other,
        })?;
        Ok(Self { descriptor: descriptor.clone(), rows: Arc::new(rows) })
    }
}
