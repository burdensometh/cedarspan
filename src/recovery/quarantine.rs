//! Persistent per-family quarantine state.
//!
//! A family is quarantined when an online check finds one of its published
//! files missing or failing verification. The decision is durable so that the
//! isolation still applies after the process is reopened. Quarantine is
//! deliberately sticky: recovery requires an explicit operator action
//! (removing the marker after repairing the files).

use crate::wal::codec::{Encoder, envelope, open_envelope};
use crate::version::disk;
use crate::{Error, FamilyId, Result};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

const FILE: &str = "QUARANTINE";
/// File name at the store root, re-exported for directory validation.
pub const FILE_NAME: &str = FILE;
const MAGIC: [u8; 8] = *b"CEDQA001";
const MAX_FILE: usize = 1024 * 1024;
const MAX_REASON: usize = 512;

/// Mutable, process-wide view of which families are quarantined.
#[derive(Clone, Debug, Default)]
pub struct Quarantine {
    inner: Arc<RwLock<BTreeMap<FamilyId, String>>>,
}

impl Quarantine {
    pub fn from_map(map: BTreeMap<FamilyId, String>) -> Self {
        Self { inner: Arc::new(RwLock::new(map)) }
    }

    pub fn is_quarantined(&self, family: FamilyId) -> bool {
        self.inner.read().unwrap().contains_key(&family)
    }

    pub fn reason(&self, family: FamilyId) -> Option<String> {
        self.inner.read().unwrap().get(&family).cloned()
    }

    pub fn ids(&self) -> Vec<FamilyId> {
        self.inner.read().unwrap().keys().copied().collect()
    }

    pub fn snapshot(&self) -> BTreeMap<FamilyId, String> {
        self.inner.read().unwrap().clone()
    }

    /// Records a family as quarantined. Returns true when this is a new
    /// quarantine rather than a repeat of an existing one.
    pub fn mark(&self, family: FamilyId, reason: &str) -> bool {
        debug_assert!(!reason.is_empty());
        let mut guard = self.inner.write().unwrap();
        if guard.contains_key(&family) {
            return false;
        }
        guard.insert(family, reason.to_owned()).is_none()
    }

    pub fn contains_any<'a>(&self, families: impl IntoIterator<Item = &'a FamilyId>) -> Option<FamilyId> {
        let guard = self.inner.read().unwrap();
        families.into_iter().find(|id| guard.contains_key(id)).copied()
    }
}

/// On-disk quarantine marker living at the store root.
pub struct Marker;

impl Marker {
    pub fn path(root: &Path) -> PathBuf {
        root.join(FILE)
    }

    pub fn load(root: &Path) -> Result<BTreeMap<FamilyId, String>> {
        let path = Self::path(root);
        let bytes = match disk::read_file(&path, MAX_FILE) {
            Ok(bytes) => bytes,
            Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(BTreeMap::new());
            }
            Err(error) => return Err(error),
        };
        let mut input = open_envelope(&bytes, MAGIC)?;
        let count = input.count(crate::version::MAX_FAMILIES)?;
        let mut families = BTreeMap::new();
        for _ in 0..count {
            let id = input.u32()?;
            if id == 0 {
                return Err(Error::Corrupt("invalid quarantined family identity".into()));
            }
            let reason = input.string(MAX_REASON)?;
            if reason.is_empty() {
                return Err(Error::Corrupt("quarantine reason is empty".into()));
            }
            if families.insert(id, reason).is_some() {
                return Err(Error::Corrupt("duplicate quarantined family".into()));
            }
        }
        input.end()?;
        Ok(families)
    }

    pub fn save(root: &Path, families: &BTreeMap<FamilyId, String>) -> Result<()> {
        let mut out = Encoder::default();
        out.u32(families.len() as u32);
        for (id, reason) in families {
            out.u32(*id);
            out.string(reason);
        }
        disk::replace(&Self::path(root), &envelope(MAGIC, out.finish()))
    }
}
