//! Cedarspan's embedded engine and TCP transport for Linux.

pub mod batch;
pub mod family;
pub mod feed;
pub mod recovery;
pub mod service;
pub mod version;
pub mod wal;

use std::fmt;
use std::io;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    Invalid(String),
    Corrupt(String),
    Conflict(String),
    Missing(String),
    Busy(String),
    Limit(String),
    Stopped,
    Quarantined(String),
}

impl Error {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Io(_) => "IO",
            Self::Invalid(_) => "INVALID",
            Self::Corrupt(_) => "CORRUPT",
            Self::Conflict(_) => "CONFLICT",
            Self::Missing(_) => "MISSING",
            Self::Busy(_) => "BUSY",
            Self::Limit(_) => "LIMIT",
            Self::Stopped => "STOPPED",
            Self::Quarantined(_) => "QUARANTINED",
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(err) => write!(f, "{err}"),
            Self::Invalid(message)
            | Self::Corrupt(message)
            | Self::Conflict(message)
            | Self::Missing(message)
            | Self::Busy(message)
            | Self::Limit(message)
            | Self::Quarantined(message) => f.write_str(message),
            Self::Stopped => f.write_str("storage writes are disabled after a persistence error"),
        }
    }
}

impl std::error::Error for Error {}

impl From<io::Error> for Error {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}

pub type Seq = u64;
pub type FamilyId = u32;
