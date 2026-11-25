use crate::{Error, Result};

pub fn checksum(bytes: &[u8]) -> u32 {
    let mut crc = !0_u32;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xedb8_8320 & mask);
        }
    }
    !crc
}

#[derive(Default)]
pub struct Encoder {
    bytes: Vec<u8>,
}

impl Encoder {
    pub fn u8(&mut self, n: u8) {
        self.bytes.push(n);
    }

    pub fn u32(&mut self, n: u32) {
        self.raw(&n.to_le_bytes());
    }

    pub fn u64(&mut self, n: u64) {
        self.raw(&n.to_le_bytes());
    }

    pub fn raw(&mut self, bytes: &[u8]) {
        self.bytes.extend_from_slice(bytes);
    }

    pub fn bytes(&mut self, bytes: &[u8]) {
        self.u32(bytes.len().try_into().expect("bounded encoded field"));
        self.raw(bytes);
    }

    pub fn string(&mut self, s: &str) {
        self.bytes(s.as_bytes());
    }

    pub fn finish(self) -> Vec<u8> {
        self.bytes
    }
}

pub struct Decoder<'a> {
    data: &'a [u8],
}

impl<'a> Decoder<'a> {
    pub fn new(data: &'a [u8]) -> Self {
        Self { data }
    }

    pub fn take(&mut self, length: usize) -> Result<&'a [u8]> {
        let (field, rest) = self.data.split_at_checked(length)
            .ok_or_else(|| Error::Corrupt("truncated encoded field".into()))?;
        self.data = rest;
        Ok(field)
    }

    pub fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    pub fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    pub fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    pub fn count(&mut self, limit: usize) -> Result<usize> {
        let count = self.u32()? as usize;
        if count > limit {
            return Err(Error::Corrupt(format!("field count {count} exceeds {limit}")));
        }
        Ok(count)
    }

    pub fn bytes(&mut self, limit: usize) -> Result<&'a [u8]> {
        let length = self.count(limit)?;
        self.take(length)
    }

    pub fn string(&mut self, limit: usize) -> Result<String> {
        let s = self.bytes(limit)?;
        String::from_utf8(s.to_vec()).map_err(|_| Error::Corrupt("invalid UTF-8 identifier".into()))
    }

    pub fn end(self) -> Result<()> {
        if self.data.is_empty() {
            Ok(())
        } else {
            Err(Error::Corrupt("trailing encoded bytes".into()))
        }
    }
}

pub fn envelope(magic: [u8; 8], body: Vec<u8>) -> Vec<u8> {
    let mut out = Encoder::default();
    out.raw(&magic);
    out.u64(body.len() as u64);
    out.raw(&body);
    out.u32(checksum(&body));
    out.finish()
}

pub fn open_envelope(data: &[u8], magic: [u8; 8]) -> Result<Decoder<'_>> {
    let mut input = Decoder::new(data);
    if input.take(8)? != magic {
        return Err(Error::Corrupt("unexpected file signature".into()));
    }
    let size = usize::try_from(input.u64()?)
        .map_err(|_| Error::Corrupt("encoded size out of range".into()))?;
    let body = input.take(size)?;
    if checksum(body) != input.u32()? {
        return Err(Error::Corrupt("file checksum mismatch".into()));
    }
    input.end()?;
    Ok(Decoder::new(body))
}
