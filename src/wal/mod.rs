pub mod codec;
mod record;
mod segment;

use self::codec::checksum;
use self::segment::{HEADER, SegmentWriter};
use crate::batch::model::Commit;
use crate::recovery::control::{Control, Stage};
use crate::{Error, Result, Seq};
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub use segment::SegmentInfo;

pub const DEFAULT_SEGMENT_BYTES: u64 = 4 * 1024 * 1024;
pub const MIN_SEGMENT_BYTES: u64 = 512;
pub const MAX_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;

pub struct Inventory {
    pub commits: Vec<Arc<Commit>>,
    pub segments: Vec<SegmentInfo>,
    tail: Option<PathBuf>,
}

impl Inventory {
    pub fn scan(dir: &Path) -> Result<Self> {
        let paths = segment::files(dir)?;
        let mut commits = Vec::new();
        let mut segments = Vec::new();
        let mut next = 1;
        for (index, (start, path)) in paths.iter().enumerate() {
            if *start != next {
                return Err(Error::Corrupt(format!("WAL segment begins at {start}, expected {next}")));
            }
            let scan = segment::scan(path, *start, index + 1 == paths.len())?;
            if let Some(end) = scan.info.end {
                next = end.checked_add(1).ok_or_else(|| Error::Corrupt("WAL sequence overflow".into()))?;
            }
            commits.extend(scan.commits);
            segments.push(scan.info);
        }
        let tail = paths.into_iter().last().map(|(_, path)| path);
        Ok(Self { commits, segments, tail })
    }

    pub fn open_writer(&self, dir: &Path, budget: u64) -> Result<(Wal, u64)> {
        let (writer, trimmed) = match (&self.tail, self.segments.last()) {
            (Some(path), Some(info)) => {
                let trimmed = segment::truncate(path, info.safe_bytes)?;
                (SegmentWriter::open(path, info.start)?, trimmed)
            }
            _ => (SegmentWriter::create(dir, 1)?, 0),
        };
        let next = self.commits.last().map_or(1, |commit| commit.seq + 1);
        let mut wal = Wal { dir: dir.to_owned(), budget, writer, next, segments: self.segments.clone() };
        wal.record_open();
        Ok((wal, trimmed))
    }
}

pub struct Wal {
    dir: PathBuf,
    budget: u64,
    writer: SegmentWriter,
    next: Seq,
    segments: Vec<SegmentInfo>,
}

impl Wal {
    fn record_open(&mut self) {
        let info = SegmentInfo {
            start: self.writer.start,
            end: (self.next > self.writer.start).then(|| self.next - 1),
            bytes: self.writer.bytes,
            safe_bytes: self.writer.bytes,
        };
        if let Some(previous) = self.segments.last_mut().filter(|s| s.start == info.start) {
            *previous = info;
        } else {
            self.segments.push(info);
        }
    }

    pub fn segments(&self) -> &[SegmentInfo] {
        &self.segments
    }

    pub fn append(&mut self, commit: &Commit, control: &Control) -> Result<()> {
        if commit.seq != self.next {
            return Err(Error::Invalid("commit sequence is not next".into()));
        }
        let next = commit.seq.checked_add(1)
            .ok_or_else(|| Error::Limit("commit sequence exhausted".into()))?;
        let body = record::encode_prepare(commit);
        if body.len() > record::MAX_FRAME {
            return Err(Error::Limit("encoded transaction is too large".into()));
        }
        let prepare = segment::frame(&body);
        let close = segment::frame(&record::encode_commit(commit.seq, checksum(&body)));
        let length = (prepare.len() + close.len()) as u64;
        if self.writer.bytes > HEADER && self.writer.bytes + length > self.budget {
            self.writer = SegmentWriter::create(&self.dir, self.next)?;
            self.record_open();
        }
        if control.partial_write_requested() {
            self.writer.append(&prepare[..prepare.len() / 2])?;
            self.writer.sync()?;
            Control::crash_now(Stage::WalPartial);
        }
        self.writer.append(&prepare)?;
        if control.must_sync_prepare() {
            self.writer.sync()?;
        }
        control.at(Stage::WalPrepare);
        self.writer.append(&close)?;
        self.writer.sync()?;
        control.at(Stage::WalSync);
        self.next = next;
        self.record_open();
        Ok(())
    }
}
