use super::codec::checksum;
use super::record::{self, MAX_FRAME, Prepared, Record};
use crate::batch::model::Commit;
use crate::version::disk;
use crate::{Error, Result, Seq};
use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

const SIGNATURE: [u8; 8] = *b"CEDLOG01";
const FRAME_MAGIC: [u8; 4] = *b"CEDF";
pub const HEADER: u64 = 20;
const FRAME_HEADER: usize = 12;

pub fn filename(start: Seq) -> String {
    format!("{start:020}.wal")
}

pub fn files(dir: &Path) -> Result<Vec<(Seq, PathBuf)>> {
    let mut paths = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let Some(prefix) = name.strip_suffix(".wal") else {
            continue;
        };
        let start = prefix.parse::<Seq>()
            .map_err(|_| Error::Corrupt(format!("invalid WAL segment {name}")))?;
        if start == 0 || filename(start) != name || !entry.file_type()?.is_file() {
            return Err(Error::Corrupt(format!("invalid WAL segment {name}")));
        }
        paths.push((start, entry.path()));
    }
    paths.sort_unstable_by_key(|(start, _)| *start);
    Ok(paths)
}

pub fn header(start: Seq) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(HEADER as usize);
    bytes.extend_from_slice(&SIGNATURE);
    bytes.extend_from_slice(&start.to_le_bytes());
    let sum = checksum(&bytes);
    bytes.extend_from_slice(&sum.to_le_bytes());
    bytes
}

pub fn frame(body: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(FRAME_HEADER + body.len());
    bytes.extend_from_slice(&FRAME_MAGIC);
    let size = body.len() as u32;
    bytes.extend_from_slice(&size.to_le_bytes());
    bytes.extend_from_slice(&checksum(body).to_le_bytes());
    bytes.extend_from_slice(body);
    bytes
}

pub struct SegmentWriter {
    file: File,
    pub start: Seq,
    pub bytes: u64,
}

impl SegmentWriter {
    pub fn create(dir: &Path, start: Seq) -> Result<Self> {
        let path = dir.join(filename(start));
        if path.try_exists()? {
            return Err(Error::Corrupt(format!("WAL segment {start} already exists")));
        }
        disk::replace(&path, &header(start))?;
        Self::open(&path, start)
    }

    pub fn open(path: &Path, start: Seq) -> Result<Self> {
        let file = OpenOptions::new().append(true).open(path)?;
        let bytes = file.metadata()?.len();
        Ok(Self { file, start, bytes })
    }

    pub fn append(&mut self, data: &[u8]) -> Result<()> {
        self.file.write_all(data)?;
        self.bytes += data.len() as u64;
        Ok(())
    }

    pub fn sync(&mut self) -> Result<()> {
        self.file.sync_data()?;
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct SegmentInfo {
    pub start: Seq,
    pub end: Option<Seq>,
    pub bytes: u64,
    pub safe_bytes: u64,
}

pub struct Scan {
    pub info: SegmentInfo,
    pub commits: Vec<Arc<Commit>>,
}

enum Frame {
    End,
    Partial,
    Whole(Vec<u8>),
}

fn read_up_to(reader: &mut impl Read, buffer: &mut [u8]) -> Result<usize> {
    let mut offset = 0;
    while offset < buffer.len() {
        match reader.read(&mut buffer[offset..]) {
            Ok(0) => break,
            Ok(bytes) => offset += bytes,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error.into()),
        }
    }
    Ok(offset)
}

fn read_frame(reader: &mut impl Read) -> Result<Frame> {
    let mut head = [0; FRAME_HEADER];
    let size = read_up_to(reader, &mut head)?;
    if size == 0 {
        return Ok(Frame::End);
    }
    if size < head.len() {
        if head[..size.min(4)] != FRAME_MAGIC[..size.min(4)] {
            return Err(Error::Corrupt("invalid partial WAL frame signature".into()));
        }
        return Ok(Frame::Partial);
    }
    if head[..4] != FRAME_MAGIC {
        return Err(Error::Corrupt("invalid WAL frame signature".into()));
    }
    let length = u32::from_le_bytes(head[4..8].try_into().unwrap()) as usize;
    if length == 0 || length > MAX_FRAME {
        return Err(Error::Corrupt(format!("invalid WAL frame size {length}")));
    }
    let mut body = vec![0; length];
    if read_up_to(reader, &mut body)? != length {
        return Ok(Frame::Partial);
    }
    let expected = u32::from_le_bytes(head[8..].try_into().unwrap());
    if checksum(&body) != expected {
        return Err(Error::Corrupt("complete WAL frame has invalid checksum".into()));
    }
    Ok(Frame::Whole(body))
}

fn segment_error(error: Error, path: &Path, offset: u64) -> Error {
    match error {
        Error::Corrupt(message) => Error::Corrupt(format!("{} at byte {offset}: {message}", path.display())),
        other => other,
    }
}

pub fn scan(path: &Path, start: Seq, is_tail: bool) -> Result<Scan> {
    let file = File::open(path)?;
    let bytes = file.metadata()?.len();
    let mut reader = BufReader::new(file);
    let mut actual_header = [0; HEADER as usize];
    if read_up_to(&mut reader, &mut actual_header)? != actual_header.len()
        || actual_header.as_slice() != header(start).as_slice()
    {
        return Err(Error::Corrupt(format!("invalid header in {}", path.display())));
    }
    let mut commits = Vec::new();
    let mut pending: Option<Prepared> = None;
    let mut safe_bytes = HEADER;
    let mut offset = HEADER;
    let mut next = start;
    loop {
        let body = match read_frame(&mut reader).map_err(|error| segment_error(error, path, offset))? {
            Frame::Whole(body) => body,
            Frame::End | Frame::Partial => break,
        };
        match record::decode(&body).map_err(|error| segment_error(error, path, offset))? {
            Record::Prepare(prepared) => {
                if pending.is_some() || prepared.commit.seq != next {
                    return Err(Error::Corrupt(format!("unexpected prepare at {offset} in {}", path.display())));
                }
                pending = Some(prepared);
            }
            Record::Commit { seq, prepare_crc } => {
                let prepared = pending.take()
                    .ok_or_else(|| Error::Corrupt(format!("commit without prepare at {offset}")))?;
                if prepared.commit.seq != seq || prepared.digest != prepare_crc {
                    return Err(Error::Corrupt(format!("mismatched commit at {offset}")));
                }
                commits.push(Arc::new(prepared.commit));
                next = next.checked_add(1).ok_or_else(|| Error::Corrupt("WAL sequence overflow".into()))?;
                safe_bytes = offset + FRAME_HEADER as u64 + body.len() as u64;
            }
        }
        offset += FRAME_HEADER as u64 + body.len() as u64;
    }
    if !is_tail && (safe_bytes != bytes || commits.is_empty()) {
        return Err(Error::Corrupt(format!("incomplete sealed segment {}", path.display())));
    }
    let end = commits.last().map(|commit| commit.seq);
    Ok(Scan { info: SegmentInfo { start, end, bytes, safe_bytes }, commits })
}

pub fn truncate(path: &Path, safe_bytes: u64) -> Result<u64> {
    let mut file = OpenOptions::new().write(true).open(path)?;
    let actual = file.seek(SeekFrom::End(0))?;
    if safe_bytes > actual {
        return Err(Error::Corrupt("WAL shrank before recovery repair".into()));
    }
    if safe_bytes < actual {
        file.set_len(safe_bytes)?;
        file.sync_all()?;
    }
    Ok(actual - safe_bytes)
}
