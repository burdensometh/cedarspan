use crate::version::{disk, validate_name};
use crate::wal::codec::{Decoder, Encoder, envelope, open_envelope};
use crate::{Error, FamilyId, Result, Seq};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

const FILE: &str = "SUBSCRIPTIONS";
const MAGIC: [u8; 8] = *b"CEDSUB01";
const MAX_CATALOG: usize = 4 * 1024 * 1024;
pub const MAX_SUBSCRIPTIONS: usize = 256;
pub const MAX_DELIVERY: usize = 64;

#[derive(Clone, Debug)]
pub struct Offer {
    pub id: u64,
    pub through: Seq,
    pub sequences: Vec<Seq>,
}

impl Offer {
    fn encode(&self, out: &mut Encoder) {
        out.u64(self.id);
        out.u64(self.through);
        out.u32(self.sequences.len() as u32);
        for seq in &self.sequences {
            out.u64(*seq);
        }
    }

    fn decode(input: &mut Decoder<'_>, cursor: Seq, last_ack: u64) -> Result<Self> {
        let id = input.u64()?;
        let through = input.u64()?;
        if id <= last_ack || through <= cursor {
            return Err(Error::Corrupt("invalid pending delivery boundary".into()));
        }
        let count = input.count(MAX_DELIVERY)?;
        if count == 0 {
            return Err(Error::Corrupt("empty pending delivery".into()));
        }
        let mut sequences = Vec::with_capacity(count);
        let mut previous = cursor;
        for _ in 0..count {
            let seq = input.u64()?;
            if seq <= previous || seq > through {
                return Err(Error::Corrupt("invalid pending delivery sequence".into()));
            }
            sequences.push(seq);
            previous = seq;
        }
        Ok(Self { id, through, sequences })
    }
}

#[derive(Clone, Debug)]
pub struct Subscriber {
    pub name: String,
    pub families: BTreeSet<FamilyId>,
    pub cursor: Seq,
    pub last_ack: u64,
    pub pending: Option<Offer>,
}

impl Subscriber {
    fn encode(&self, out: &mut Encoder) {
        out.string(&self.name);
        out.u64(self.cursor);
        out.u64(self.last_ack);
        out.u32(self.families.len() as u32);
        for id in &self.families {
            out.u32(*id);
        }
        if let Some(offer) = &self.pending {
            out.u8(1);
            offer.encode(out);
        } else {
            out.u8(0);
        }
    }

    fn decode(input: &mut Decoder<'_>) -> Result<Self> {
        let name = input.string(48)?;
        if !validate_name(&name) {
            return Err(Error::Corrupt("invalid subscription name".into()));
        }
        let cursor = input.u64()?;
        let last_ack = input.u64()?;
        let mut families = BTreeSet::new();
        for _ in 0..input.count(crate::version::MAX_FAMILIES)? {
            let id = input.u32()?;
            if id == 0 || !families.insert(id) {
                return Err(Error::Corrupt("invalid subscription family identity".into()));
            }
        }
        let pending = match input.u8()? {
            0 => None,
            1 => Some(Offer::decode(input, cursor, last_ack)?),
            _ => return Err(Error::Corrupt("invalid pending delivery tag".into())),
        };
        Ok(Self { name, families, cursor, last_ack, pending })
    }
}

#[derive(Clone, Debug)]
pub struct Catalog {
    pub next_delivery: u64,
    pub subscriptions: BTreeMap<String, Subscriber>,
}

impl Default for Catalog {
    fn default() -> Self {
        Self { next_delivery: 1, subscriptions: BTreeMap::new() }
    }
}

impl Catalog {
    pub fn load(root: &Path) -> Result<Self> {
        let path = root.join(FILE);
        let bytes = match disk::read_file(&path, MAX_CATALOG) {
            Ok(bytes) => bytes,
            Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(Self::default());
            }
            Err(error) => return Err(error),
        };
        let mut input = open_envelope(&bytes, MAGIC)?;
        let next_delivery = input.u64()?;
        if next_delivery == 0 {
            return Err(Error::Corrupt("invalid delivery allocator".into()));
        }
        let count = input.count(MAX_SUBSCRIPTIONS)?;
        let mut subscriptions = BTreeMap::new();
        let mut assigned = BTreeSet::new();
        for _ in 0..count {
            let sub = Subscriber::decode(&mut input)?;
            for id in std::iter::once(sub.last_ack).chain(sub.pending.iter().map(|offer| offer.id)) {
                if id != 0 && (id >= next_delivery || !assigned.insert(id)) {
                    return Err(Error::Corrupt("duplicate or unallocated delivery identity".into()));
                }
            }
            if subscriptions.insert(sub.name.clone(), sub).is_some() {
                return Err(Error::Corrupt("duplicate subscription identity".into()));
            }
        }
        input.end()?;
        Ok(Self { next_delivery, subscriptions })
    }

    pub fn save(&self, root: &Path) -> Result<()> {
        let mut out = Encoder::default();
        out.u64(self.next_delivery);
        out.u32(self.subscriptions.len() as u32);
        for sub in self.subscriptions.values() {
            sub.encode(&mut out);
        }
        let bytes = envelope(MAGIC, out.finish());
        disk::replace(&root.join(FILE), &bytes)
    }

    pub fn allocate(&mut self) -> Result<u64> {
        let id = self.next_delivery;
        self.next_delivery = id.checked_add(1)
            .ok_or_else(|| Error::Limit("delivery identities exhausted".into()))?;
        Ok(id)
    }
}
