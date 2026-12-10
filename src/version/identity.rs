//! Stable identity of one storage directory.
//!
//! A store identity is generated once when a directory is first opened and
//! persisted in `STOREID`. It is independent of the network address the
//! service listens on, so restarting the same library at another port keeps
//! the same identity. Two independently created directories receive distinct
//! identities even when they use identical family, subscription and delivery
//! names. Checkpoint copies carry the identity of the snapshot they were
//! taken from.

use crate::wal::codec::{Decoder, Encoder, envelope, open_envelope};
use crate::version::disk;
use crate::{Error, Result};
use std::fs::File;
use std::io::Read;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

pub const FILE: &str = "STOREID";
pub const MAGIC: [u8; 8] = *b"CEDIDN01";
pub const LEN: usize = 16;
const BODY_VERSION: u8 = 1;
const MAX_FILE: usize = 1024;

const HEX: &[u8; 16] = b"0123456789abcdef";

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct StoreId([u8; LEN]);

impl StoreId {
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        if bytes.len() != LEN {
            return Err(Error::Corrupt("store identity must be 16 bytes".into()));
        }
        let mut id = [0u8; LEN];
        id.copy_from_slice(bytes);
        Ok(Self(id))
    }

    pub fn as_bytes(&self) -> &[u8; LEN] {
        &self.0
    }

    pub fn to_hex(&self) -> String {
        let mut text = String::with_capacity(LEN * 2);
        for byte in &self.0 {
            text.push(HEX[(byte >> 4) as usize] as char);
            text.push(HEX[(byte & 0x0f) as usize] as char);
        }
        text
    }

    pub fn from_hex(text: &str) -> Result<Self> {
        if text.len() != LEN * 2 || !text.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(Error::Invalid("invalid store identity hexadecimal".into()));
        }
        let mut bytes = [0u8; LEN];
        for (index, pair) in text.as_bytes().chunks_exact(2).enumerate() {
            let nibble = |byte: u8| -> u8 {
                match byte {
                    b'0'..=b'9' => byte - b'0',
                    b'a'..=b'f' => byte - b'a' + 10,
                    _ => byte - b'A' + 10,
                }
            };
            bytes[index] = (nibble(pair[0]) << 4) | nibble(pair[1]);
        }
        Ok(Self(bytes))
    }

    fn generate() -> Self {
        let mut bytes = [0u8; LEN];
        // Linux provides a kernel entropy source; the project is Linux-only.
        if File::open("/dev/urandom")
            .and_then(|mut file| file.read_exact(&mut bytes))
            .is_ok()
        {
            return Self(bytes);
        }
        // Defensive fallback for environments without the device node: mix
        // wall clock, process id and a process-local monotonic salt.
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_nanos() as u64)
            .unwrap_or(0);
        let salt = COUNTER.fetch_add(1, Ordering::Relaxed);
        let state = nanos ^ (std::process::id() as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15)
            ^ salt.wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let mix = |value: u64| -> u64 {
            let mut z = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        };
        let first = mix(state);
        let second = mix(state ^ first);
        bytes[..8].copy_from_slice(&first.to_le_bytes());
        bytes[8..].copy_from_slice(&second.to_le_bytes());
        Self(bytes)
    }

    fn encode(&self) -> Vec<u8> {
        let mut out = Encoder::default();
        out.u8(BODY_VERSION);
        out.bytes(&self.0);
        envelope(MAGIC, out.finish())
    }

    fn decode(data: &[u8]) -> Result<Self> {
        let mut input = open_envelope(data, MAGIC)?;
        let version = input.u8()?;
        if version != BODY_VERSION {
            return Err(Error::Corrupt("unsupported store identity version".into()));
        }
        let id = Self::from_bytes(input.bytes(LEN)?)?;
        input.end()?;
        Ok(id)
    }

    pub fn load(root: &Path) -> Result<Option<Self>> {
        match disk::read_file(&root.join(FILE), MAX_FILE) {
            Ok(data) => Self::decode(&data).map(Some),
            Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Returns the directory's identity, creating and durably publishing one
    /// on first use. The caller holds the store's exclusive owner lock.
    pub fn load_or_create(root: &Path) -> Result<Self> {
        if let Some(id) = Self::load(root)? {
            return Ok(id);
        }
        let id = Self::generate();
        disk::replace(&root.join(FILE), &id.encode())?;
        Ok(id)
    }
}

/// Decodes a length-prefixed identity field embedded in another envelope
/// body (the client spool binding).
pub fn decode_field(input: &mut Decoder<'_>) -> Result<StoreId> {
    StoreId::from_bytes(input.bytes(LEN)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    static SEQ: AtomicU64 = AtomicU64::new(0);

    fn temp_dir(label: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!(
            "cedarspan-id-{label}-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed),
        ));
        std::fs::create_dir_all(&path).unwrap();
        path
    }

    #[test]
    fn identity_is_stable_and_distinct_per_directory() {
        let first = temp_dir("a");
        let second = temp_dir("b");
        let id_a = StoreId::load_or_create(&first).unwrap();
        assert_eq!(StoreId::load_or_create(&first).unwrap(), id_a);
        assert_eq!(StoreId::from_hex(&id_a.to_hex()).unwrap(), id_a);
        let id_b = StoreId::load_or_create(&second).unwrap();
        assert_ne!(id_a, id_b);
        assert!(StoreId::load(&first).unwrap().is_some_and(|id| id == id_a));
        std::fs::remove_dir_all(&first).unwrap();
        std::fs::remove_dir_all(&second).unwrap();
    }

    #[test]
    fn hex_rejects_wrong_length_and_non_hex() {
        assert!(StoreId::from_hex(&"0".repeat(32)).is_ok());
        assert!(StoreId::from_hex(&"0".repeat(31)).is_err());
        assert!(StoreId::from_hex(&"z".repeat(32)).is_err());
    }
}
