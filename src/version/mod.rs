pub mod disk;

use crate::wal::codec::{Decoder, Encoder, envelope, open_envelope};
use crate::{Error, FamilyId, Result, Seq};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

const MANIFEST: &str = "MANIFEST";
const MAGIC: [u8; 8] = *b"CEDVER01";
pub const MAX_FAMILIES: usize = 128;
pub const MAX_TABLES: usize = 1024;
const MAX_MANIFEST: usize = 4 * 1024 * 1024;

pub fn validate_name(name: &str) -> bool {
    !name.is_empty() && name.len() <= 48
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableRef {
    pub number: u64,
    pub min_seq: Seq,
    pub max_seq: Seq,
    pub rows: u64,
    pub bytes: u64,
}

impl TableRef {
    fn encode(&self, out: &mut Encoder) {
        out.u64(self.number);
        out.u64(self.min_seq);
        out.u64(self.max_seq);
        out.u64(self.rows);
        out.u64(self.bytes);
    }

    fn decode(input: &mut Decoder<'_>) -> Result<Self> {
        let table = Self {
            number: input.u64()?,
            min_seq: input.u64()?,
            max_seq: input.u64()?,
            rows: input.u64()?,
            bytes: input.u64()?,
        };
        if table.number == 0 || table.min_seq == 0 || table.max_seq < table.min_seq
            || table.rows == 0 || table.bytes == 0
        {
            return Err(Error::Corrupt("invalid run descriptor".into()));
        }
        Ok(table)
    }

    pub fn filename(&self, id: FamilyId) -> String {
        table_name(id, self.number)
    }
}

pub fn table_name(family: FamilyId, number: u64) -> String {
    format!("f{family:08x}-{number:016x}.sst")
}

pub fn table_filename(name: &str) -> bool {
    let Some(core) = name.strip_prefix('f').and_then(|s| s.strip_suffix(".sst")) else {
        return false;
    };
    let Some((family, number)) = core.split_once('-') else {
        return false;
    };
    family.len() == 8 && number.len() == 16
        && family.bytes().chain(number.bytes()).all(|b| b.is_ascii_hexdigit())
}

#[derive(Clone, Debug)]
pub struct FamilyVersion {
    pub id: FamilyId,
    pub name: String,
    pub frontier: Seq,
    pub tables: Vec<TableRef>,
}

impl FamilyVersion {
    fn encode(&self, out: &mut Encoder) {
        out.u32(self.id);
        out.string(&self.name);
        out.u64(self.frontier);
        out.u32(self.tables.len() as u32);
        for table in &self.tables {
            table.encode(out);
        }
    }

    fn decode(input: &mut Decoder<'_>) -> Result<Self> {
        let id = input.u32()?;
        let name = input.string(48)?;
        if id == 0 || !validate_name(&name) {
            return Err(Error::Corrupt("invalid column family descriptor".into()));
        }
        let frontier = input.u64()?;
        let count = input.count(MAX_TABLES)?;
        let mut tables = Vec::with_capacity(count);
        for _ in 0..count {
            let table = TableRef::decode(input)?;
            if table.max_seq > frontier {
                return Err(Error::Corrupt(format!("table beyond frontier for {name}")));
            }
            tables.push(table);
        }
        // Table numbers stay strictly ordered, but revision ranges may overlap:
        // a split compaction writes several tables whose disjoint key spaces can
        // share the same revision span. Key uniqueness is checked per table on
        // load and reads reconcile duplicates across runs by highest revision.
        if tables.windows(2).any(|w| w[0].number >= w[1].number) {
            return Err(Error::Corrupt(format!("unsorted run identities for {name}")));
        }
        Ok(Self { id, name, frontier, tables })
    }
}

#[derive(Clone, Debug)]
pub struct Manifest {
    pub generation: u64,
    pub next_family: FamilyId,
    pub next_table: u64,
    pub families: BTreeMap<FamilyId, FamilyVersion>,
}

impl Default for Manifest {
    fn default() -> Self {
        Self {
            generation: 0,
            next_family: 1,
            next_table: 1,
            families: BTreeMap::new(),
        }
    }
}

impl Manifest {
    pub fn load(root: &Path) -> Result<Option<Self>> {
        let path = root.join(MANIFEST);
        match disk::read_file(&path, MAX_MANIFEST) {
            Ok(data) => Self::decode(&data).map(Some),
            Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    fn decode(data: &[u8]) -> Result<Self> {
        let mut input = open_envelope(data, MAGIC)?;
        let generation = input.u64()?;
        let next_family = input.u32()?;
        let next_table = input.u64()?;
        if next_family == 0 || next_table == 0 {
            return Err(Error::Corrupt("manifest allocators are zero".into()));
        }
        let count = input.count(MAX_FAMILIES)?;
        let mut families = BTreeMap::new();
        let mut names = BTreeSet::new();
        let mut table_numbers = BTreeSet::new();
        for _ in 0..count {
            let family = FamilyVersion::decode(&mut input)?;
            if family.id >= next_family || !names.insert(family.name.clone()) {
                return Err(Error::Corrupt("repeated family name or invalid family identity".into()));
            }
            for table in &family.tables {
                if table.number >= next_table || !table_numbers.insert(table.number) {
                    return Err(Error::Corrupt("repeated or unallocated table identity".into()));
                }
            }
            if families.insert(family.id, family).is_some() {
                return Err(Error::Corrupt("repeated family identity".into()));
            }
        }
        input.end()?;
        Ok(Self { generation, next_family, next_table, families })
    }

    pub fn publish(&self, root: &Path) -> Result<()> {
        let mut out = Encoder::default();
        out.u64(self.generation);
        out.u32(self.next_family);
        out.u64(self.next_table);
        out.u32(self.families.len() as u32);
        for family in self.families.values() {
            family.encode(&mut out);
        }
        let data = envelope(MAGIC, out.finish());
        if data.len() > MAX_MANIFEST {
            return Err(Error::Limit("manifest is full".into()));
        }
        disk::replace(&root.join(MANIFEST), &data)
    }

    pub fn bump(&mut self) -> Result<()> {
        self.generation = self.generation.checked_add(1)
            .ok_or_else(|| Error::Limit("manifest generation exhausted".into()))?;
        Ok(())
    }

    pub fn create_family(&mut self, name: &str) -> Result<FamilyVersion> {
        if !validate_name(name) {
            return Err(Error::Invalid("invalid family name".into()));
        }
        if self.families.values().any(|family| family.name == name) {
            return Err(Error::Conflict(format!("family {name} already exists")));
        }
        if self.families.len() >= MAX_FAMILIES {
            return Err(Error::Limit("column family limit reached".into()));
        }
        let family = FamilyVersion {
            id: self.next_family,
            name: name.to_owned(),
            frontier: 0,
            tables: Vec::new(),
        };
        self.next_family = self.next_family.checked_add(1)
            .ok_or_else(|| Error::Limit("column family IDs exhausted".into()))?;
        self.bump()?;
        self.families.insert(family.id, family.clone());
        Ok(family)
    }

    pub fn allocate_table(&mut self) -> Result<u64> {
        let number = self.next_table;
        self.next_table = number.checked_add(1)
            .ok_or_else(|| Error::Limit("sorted table IDs exhausted".into()))?;
        Ok(number)
    }

    pub fn files(&self) -> BTreeSet<String> {
        self.families.values()
            .flat_map(|family| family.tables.iter().map(|table| table.filename(family.id)))
            .collect()
    }
}
