use super::Owner;
use crate::version::{Manifest, disk, validate_name};
use crate::wal::SegmentInfo;
use crate::{Error, Result, Seq};
use std::ffi::{CString, c_char, c_int, c_uint};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read};
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};

const AT_FDCWD: c_int = -100;
const RENAME_NOREPLACE: c_uint = 1;

unsafe extern "C" {
    fn renameat2(
        source_dir: c_int,
        source: *const c_char,
        dest_dir: c_int,
        dest: *const c_char,
        flags: c_uint,
    ) -> c_int;
}

fn install(staging: &Path, destination: &Path) -> Result<()> {
    let source = CString::new(staging.as_os_str().as_bytes())
        .map_err(|_| Error::Invalid("invalid checkpoint staging path".into()))?;
    let dest = CString::new(destination.as_os_str().as_bytes())
        .map_err(|_| Error::Invalid("invalid checkpoint destination path".into()))?;
    if unsafe { renameat2(AT_FDCWD, source.as_ptr(), AT_FDCWD, dest.as_ptr(), RENAME_NOREPLACE) } != 0 {
        let error = io::Error::last_os_error();
        if error.kind() == io::ErrorKind::AlreadyExists {
            return Err(Error::Conflict("checkpoint already exists".into()));
        }
        return Err(error.into());
    }
    Ok(())
}

#[derive(Clone, Copy, Debug)]
pub struct Checkpoint {
    pub seq: Seq,
    pub files: usize,
    pub bytes: u64,
}

struct CapturedFile {
    relative: PathBuf,
    source: File,
    length: u64,
}

impl CapturedFile {
    fn open(root: &Path, relative: impl Into<PathBuf>) -> Result<Self> {
        let relative = relative.into();
        let source = File::open(root.join(&relative))?;
        let metadata = source.metadata()?;
        if !metadata.is_file() {
            return Err(Error::Corrupt("checkpoint source is not a regular file".into()));
        }
        Ok(Self { relative, source, length: metadata.len() })
    }

    fn copy_into(self, root: &Path) -> Result<u64> {
        let path = root.join(self.relative);
        let mut out = OpenOptions::new().write(true).create_new(true).open(path)?;
        let count = io::copy(&mut self.source.take(self.length), &mut out)?;
        if count != self.length {
            return Err(Error::Corrupt("checkpoint source changed during copy".into()));
        }
        out.sync_all()?;
        Ok(count)
    }
}

pub struct Capture {
    seq: Seq,
    files: Vec<CapturedFile>,
}

impl Capture {
    pub fn new(
        root: &Path,
        manifest: &Manifest,
        segments: &[SegmentInfo],
        seq: Seq,
        quarantine: &crate::recovery::quarantine::Quarantine,
    ) -> Result<Self> {
        let mut files = Vec::new();
        files.push(CapturedFile::open(root, "MANIFEST")?);
        match CapturedFile::open(root, "SUBSCRIPTIONS") {
            Ok(file) => files.push(file),
            Err(Error::Io(error)) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let quarantined = quarantine.ids();
        for descriptor_file in manifest.files() {
            // Tables belonging to quarantined families may be missing or
            // invalid; never block a checkpoint of the healthy families.
            let family = descriptor_file
                .strip_prefix('f')
                .and_then(|core| core.split_once('-'))
                .and_then(|(family, _)| u32::from_str_radix(family, 16).ok());
            if family.is_some_and(|id| quarantined.contains(&id)) {
                continue;
            }
            files.push(CapturedFile::open(root, Path::new("tables").join(descriptor_file))?);
        }
        if !quarantined.is_empty() {
            files.push(CapturedFile::open(root, crate::recovery::quarantine::FILE_NAME)?);
        }
        for segment in segments {
            let file = CapturedFile::open(root, Path::new("wal").join(format!("{:020}.wal", segment.start)))?;
            if file.length != segment.safe_bytes {
                return Err(Error::Corrupt("checkpoint WAL bytes differ from durable boundary".into()));
            }
            files.push(file);
        }
        Ok(Self { seq, files })
    }

    pub fn write(self, source: &Path, archive_root: &Path, name: &str) -> Result<Checkpoint> {
        if !validate_name(name) {
            return Err(Error::Invalid("invalid checkpoint name".into()));
        }
        let archive_root = fs::canonicalize(archive_root)?;
        let final_path = archive_root.join(name);
        if final_path.starts_with(source) {
            return Err(Error::Invalid("checkpoint cannot be written inside the live store".into()));
        }
        if final_path.try_exists()? {
            return Err(Error::Conflict("checkpoint destination already exists".into()));
        }
        let stage = archive_root.join(format!(".{name}.staging"));
        let mut work = Staging::create(stage)?;
        fs::create_dir(work.path.join("wal"))?;
        fs::create_dir(work.path.join("tables"))?;
        let files = self.files.len();
        let mut bytes = 0;
        for file in self.files {
            bytes += file.copy_into(&work.path)?;
        }
        let _owner = Owner::acquire(&work.path, true)?;
        for dir in [work.path.join("wal"), work.path.join("tables"), work.path.clone()] {
            disk::sync_dir(&dir)?;
        }
        install(&work.path, &final_path)?;
        work.installed = true;
        disk::sync_dir(&archive_root)?;
        Ok(Checkpoint { seq: self.seq, files, bytes })
    }
}

struct Staging {
    path: PathBuf,
    installed: bool,
}

impl Staging {
    fn create(path: PathBuf) -> Result<Self> {
        match fs::create_dir(&path) {
            Ok(()) => Ok(Self { path, installed: false }),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                Err(Error::Busy("checkpoint staging directory already exists".into()))
            }
            Err(error) => Err(error.into()),
        }
    }
}

impl Drop for Staging {
    fn drop(&mut self) {
        if !self.installed {
            let _ = fs::remove_dir_all(&self.path);
        }
    }
}
