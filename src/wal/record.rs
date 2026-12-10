use super::codec::{Decoder, Encoder, checksum};
use crate::batch::model::{
    Change, Commit, Condition, MAX_CHECKS, MAX_KEY, MAX_OPERATIONS, MAX_TOKEN, MAX_VALUE, Mutation,
    Prior, Request, Test,
};
use crate::{Error, Result, Seq};

const PREPARE: u8 = 1;
const COMMIT: u8 = 2;

pub const MAX_FRAME: usize = 600 * 1024;

pub struct Prepared {
    pub commit: Commit,
    pub digest: u32,
}

pub enum Record {
    Prepare(Prepared),
    Commit { seq: Seq, prepare_crc: u32 },
}

fn token(out: &mut Encoder, value: Option<&str>) {
    match value {
        Some(value) => {
            out.u8(1);
            out.string(value);
        }
        None => out.u8(0),
    }
}

fn value(out: &mut Encoder, bytes: Option<&[u8]>) {
    match bytes {
        Some(bytes) => {
            out.u8(1);
            out.bytes(bytes);
        }
        None => out.u8(0),
    }
}

pub fn encode_prepare(commit: &Commit) -> Vec<u8> {
    let mut out = Encoder::default();
    out.u8(PREPARE);
    out.u64(commit.seq);
    token(&mut out, commit.request.token.as_deref());
    out.u32(commit.request.checks.len() as u32);
    for condition in &commit.request.checks {
        out.string(&condition.family);
        out.bytes(&condition.key);
        match &condition.test {
            Test::Missing => out.u8(0),
            Test::Value(value) => {
                out.u8(1);
                out.bytes(value);
            }
            Test::Revision(seq) => {
                out.u8(2);
                out.u64(*seq);
            }
        }
    }
    out.u32(commit.request.writes.len() as u32);
    for (write, change) in commit.request.writes.iter().zip(&commit.changes) {
        out.u32(change.family);
        out.string(&write.family);
        out.bytes(&write.key);
        value(&mut out, write.value.as_deref());
    }
    out.finish()
}

pub fn encode_commit(seq: Seq, prepare_crc: u32) -> Vec<u8> {
    let mut out = Encoder::default();
    out.u8(COMMIT);
    out.u64(seq);
    out.u32(prepare_crc);
    out.finish()
}

fn take_token(input: &mut Decoder<'_>) -> Result<Option<String>> {
    match input.u8()? {
        0 => Ok(None),
        1 => Ok(Some(input.string(MAX_TOKEN)?)),
        _ => Err(Error::Corrupt("invalid token tag".into())),
    }
}

fn take_value(input: &mut Decoder<'_>) -> Result<Option<Vec<u8>>> {
    match input.u8()? {
        0 => Ok(None),
        1 => Ok(Some(input.bytes(MAX_VALUE)?.to_vec())),
        _ => Err(Error::Corrupt("invalid value tag".into())),
    }
}

fn take_condition(input: &mut Decoder<'_>) -> Result<Condition> {
    let family = input.string(48)?;
    let key = input.bytes(MAX_KEY)?.to_vec();
    let test = match input.u8()? {
        0 => Test::Missing,
        1 => Test::Value(input.bytes(MAX_VALUE)?.to_vec()),
        2 => Test::Revision(input.u64()?),
        _ => return Err(Error::Corrupt("invalid write condition".into())),
    };
    Ok(Condition { family, key, test })
}

fn decode_prepare(input: &mut Decoder<'_>, seq: Seq, digest: u32) -> Result<Prepared> {
    let token = take_token(input)?;
    let count = input.count(MAX_CHECKS)?;
    let mut checks = Vec::with_capacity(count);
    for _ in 0..count {
        checks.push(take_condition(input)?);
    }
    let count = input.count(MAX_OPERATIONS)?;
    let mut changes = Vec::with_capacity(count);
    let mut writes = Vec::with_capacity(count);
    for _ in 0..count {
        let family_id = input.u32()?;
        if family_id == 0 {
            return Err(Error::Corrupt("invalid family ID in log".into()));
        }
        let family = input.string(48)?;
        let key = input.bytes(MAX_KEY)?.to_vec();
        let value = take_value(input)?;
        // The prior state is reconstructed from the replayed projection in
        // recovery, so the durable log stays identical for older and newer builds.
        changes.push(Change { family: family_id, key: key.clone(), prior: Prior::Absent, value: value.clone() });
        writes.push(Mutation { family, key, value });
    }
    let request = Request { token, checks, writes };
    request.validate().map_err(|error| Error::Corrupt(format!("invalid logged request: {error}")))?;
    Ok(Prepared { commit: Commit { seq, request, changes }, digest })
}

pub fn decode(bytes: &[u8]) -> Result<Record> {
    let mut input = Decoder::new(bytes);
    let kind = input.u8()?;
    let seq = input.u64()?;
    if seq == 0 {
        return Err(Error::Corrupt("zero sequence in WAL".into()));
    }
    let record = match kind {
        PREPARE => Record::Prepare(decode_prepare(&mut input, seq, checksum(bytes))?),
        COMMIT => Record::Commit { seq, prepare_crc: input.u32()? },
        _ => return Err(Error::Corrupt("unknown WAL record type".into())),
    };
    input.end()?;
    Ok(record)
}
