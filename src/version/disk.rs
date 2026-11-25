use crate::{Error, Result};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::Path;

pub fn sync_dir(path: &Path) -> Result<()> {
    File::open(path)?.sync_all()?;
    Ok(())
}

pub fn ensure_dir(path: &Path) -> Result<()> {
    if path.is_dir() {
        return Ok(());
    }
    fs::create_dir_all(path)?;
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        sync_dir(parent)?;
    }
    Ok(())
}

pub fn read_file(path: &Path, maximum: usize) -> Result<Vec<u8>> {
    read_handle(File::open(path)?, maximum, &path.display().to_string())
}

pub fn read_handle(file: File, maximum: usize, label: &str) -> Result<Vec<u8>> {
    let length = file.metadata()?.len();
    if length > maximum as u64 {
        return Err(Error::Corrupt(format!("{label} exceeds {maximum} bytes")));
    }
    let mut bytes = Vec::with_capacity(length as usize);
    file.take(maximum as u64 + 1).read_to_end(&mut bytes)?;
    if bytes.len() != length as usize {
        return Err(Error::Corrupt(format!("{label} changed during read")));
    }
    Ok(bytes)
}

pub fn replace(path: &Path, bytes: &[u8]) -> Result<()> {
    let parent = path.parent().ok_or_else(|| Error::Invalid("missing parent directory".into()))?;
    let name = path.file_name().ok_or_else(|| Error::Invalid("missing file name".into()))?;
    let mut temporary = name.to_os_string();
    temporary.push(".pending");
    let temporary = parent.join(temporary);
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&temporary)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    fs::rename(&temporary, path)?;
    sync_dir(parent)
}

pub fn retire(parent: &Path, names: impl IntoIterator<Item = String>) -> Result<usize> {
    let mut removed = 0;
    for name in names {
        fs::remove_file(parent.join(name))?;
        removed += 1;
    }
    if removed > 0 {
        sync_dir(parent)?;
    }
    Ok(removed)
}
