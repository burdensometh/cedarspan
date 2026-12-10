use crate::version::validate_name;
use crate::{Error, FamilyId, Result, Seq};

pub const MAX_KEY: usize = 1024;
pub const MAX_VALUE: usize = 16 * 1024;
pub const MAX_OPERATIONS: usize = 256;
pub const MAX_CHECKS: usize = 256;
pub const MAX_BATCH_BYTES: usize = 512 * 1024;
pub const MAX_TOKEN: usize = 96;

pub fn valid_token(s: &str) -> bool {
    !s.is_empty() && s.len() <= MAX_TOKEN
        && s.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Test {
    Missing,
    Value(Vec<u8>),
    Revision(Seq),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Condition {
    pub family: String,
    pub key: Vec<u8>,
    pub test: Test,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Mutation {
    pub family: String,
    pub key: Vec<u8>,
    pub value: Option<Vec<u8>>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Request {
    pub token: Option<String>,
    pub checks: Vec<Condition>,
    pub writes: Vec<Mutation>,
}

fn validate_target(family: &str, key: &[u8]) -> Result<()> {
    if !validate_name(family) {
        return Err(Error::Invalid("invalid family name".into()));
    }
    if key.len() > MAX_KEY {
        return Err(Error::Limit("key too long".into()));
    }
    Ok(())
}

impl Request {
    pub fn validate(&self) -> Result<()> {
        if self.token.as_deref().is_some_and(|token| !valid_token(token)) {
            return Err(Error::Invalid("invalid request token".into()));
        }
        if self.writes.is_empty() || self.writes.len() > MAX_OPERATIONS || self.checks.len() > MAX_CHECKS {
            return Err(Error::Limit("batch operation count out of range".into()));
        }
        let mut bytes = 0;
        for condition in &self.checks {
            validate_target(&condition.family, &condition.key)?;
            let value = match &condition.test {
                Test::Value(value) => value.len(),
                Test::Revision(0) => return Err(Error::Invalid("revision must be positive".into())),
                _ => 0,
            };
            if value > MAX_VALUE {
                return Err(Error::Limit("condition value too long".into()));
            }
            bytes += condition.family.len() + condition.key.len() + value;
        }
        for write in &self.writes {
            validate_target(&write.family, &write.key)?;
            let value = write.value.as_ref().map_or(0, Vec::len);
            if value > MAX_VALUE {
                return Err(Error::Limit("value too long".into()));
            }
            bytes += write.family.len() + write.key.len() + value;
        }
        if bytes > MAX_BATCH_BYTES {
            return Err(Error::Limit("batch payload exceeds byte limit".into()));
        }
        Ok(())
    }
}

/// The state a key had immediately before one commit applied.
///
/// `Absent` means no revision of the key existed at all, whereas `Value(None)`
/// means the key carried a tombstone. An empty byte string is `Value(Some(vec![]))`
/// and must stay distinguishable from both.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Prior {
    Absent,
    Value(Option<Vec<u8>>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Change {
    pub family: FamilyId,
    pub key: Vec<u8>,
    /// State of the key before this commit. The first mutation of a key in a batch
    /// reports the committed state; later mutations on the same key report the
    /// state produced by the previous mutation in the batch.
    pub prior: Prior,
    pub value: Option<Vec<u8>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Commit {
    pub seq: Seq,
    pub request: Request,
    pub changes: Vec<Change>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Receipt {
    pub seq: Seq,
    pub duplicate: bool,
    pub mutations: usize,
}
