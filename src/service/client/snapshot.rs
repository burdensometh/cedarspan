use super::Client;
use crate::family::range::{Direction, MAX_PAGE, Range};
use crate::service::wire;
use crate::version::validate_name;
use crate::{Error, Result, Seq};
use std::collections::BTreeSet;
use std::io::Write;

pub struct DumpOptions {
    pub families: Vec<String>,
    pub range: Range,
    pub page: usize,
}

struct DumpRow {
    key: Vec<u8>,
    value: Vec<u8>,
    revision: Seq,
}

impl DumpRow {
    fn decode(field: &str, cutoff: Seq) -> Result<Self> {
        let mut fields = field.split(':');
        let key = fields.next().ok_or_else(|| wire::remote_format("scan row"))?;
        let revision = fields.next().ok_or_else(|| wire::remote_format("scan row revision"))?;
        let value = fields.next().ok_or_else(|| wire::remote_format("scan row value"))?;
        let revision = revision.parse::<Seq>().map_err(|_| wire::remote_format("scan row revision"))?;
        if revision == 0 || revision > cutoff || fields.next().is_some() {
            return Err(wire::remote_format("scan row revision"));
        }
        Ok(Self { key: wire::key(key)?, value: wire::value(value)?, revision })
    }
}

fn optional(value: Option<&[u8]>) -> String {
    value.map_or_else(|| "*".into(), wire::hex)
}

fn check_key(range: &Range, key: &[u8], last: Option<&[u8]>) -> Result<()> {
    if range.lower.as_ref().is_some_and(|lower| key < lower.as_slice())
        || range.upper.as_ref().is_some_and(|upper| key >= upper.as_slice())
    {
        return Err(wire::remote_format("scan row bounds"));
    }
    if let Some(last) = last {
        let increasing = range.direction == Direction::Forward;
        if (increasing && key <= last) || (!increasing && key >= last) {
            return Err(wire::remote_format("scan cursor order"));
        }
    }
    Ok(())
}

fn dump_family(
    client: &mut Client,
    family: &str,
    range: &Range,
    page: usize,
    seq: Seq,
    output: &mut impl Write,
) -> Result<usize> {
    let mut cursor = range.after.clone();
    let lower = optional(range.lower.as_deref());
    let upper = optional(range.upper.as_deref());
    let direction = if range.direction == Direction::Forward { "F" } else { "R" };
    let mut count = 0;
    loop {
        let after = optional(cursor.as_deref());
        let request = format!("SCAN {family} {lower} {upper} {direction} {after} {page}");
        let response = client.expect(&request, "SCAN")?;
        let [seen, more, examined, rows @ ..] = response.as_slice() else {
            return Err(wire::remote_format("scan"));
        };
        if seen.parse::<Seq>().ok() != Some(seq) || examined.parse::<usize>().is_err() {
            return Err(wire::remote_format("scan view"));
        }
        if rows.len() > page || (*more == "1" && rows.is_empty()) || !matches!(more.as_str(), "0" | "1") {
            return Err(wire::remote_format("scan pagination"));
        }
        for item in rows {
            let row = DumpRow::decode(item, seq)?;
            check_key(range, &row.key, cursor.as_deref())?;
            writeln!(output, "ROW {family} {} {} {}", wire::hex(&row.key), row.revision, wire::hex(&row.value))?;
            cursor = Some(row.key);
            count += 1;
        }
        if *more == "0" {
            return Ok(count);
        }
    }
}

pub fn dump(client: &mut Client, options: DumpOptions, mut output: impl Write) -> Result<()> {
    options.range.validate()?;
    if !(1..=MAX_PAGE).contains(&options.page) {
        return Err(Error::Invalid("dump page size out of range".into()));
    }
    let [cut]: [String; 1] = client.expect("PIN", "PIN")?.try_into()
        .map_err(|_| wire::remote_format("pin"))?;
    let seq = cut.parse::<Seq>().map_err(|_| wire::remote_format("pin sequence"))?;
    let known = client.expect("FAMILIES", "FAMILIES")?;
    let [at, names @ ..] = known.as_slice() else {
        return Err(wire::remote_format("families"));
    };
    if at != &cut || names.iter().any(|name| !validate_name(name)) {
        return Err(wire::remote_format("family view"));
    }
    let available: BTreeSet<_> = names.iter().cloned().collect();
    let families = if options.families.is_empty() {
        available
    } else {
        let specified: BTreeSet<_> = options.families.into_iter().collect();
        if !specified.is_subset(&available) {
            return Err(Error::Missing("dump contains a column family outside the view".into()));
        }
        specified
    };
    writeln!(output, "VIEW {seq}")?;
    let mut total = 0;
    for family in families {
        writeln!(output, "FAMILY {family}")?;
        total += dump_family(client, &family, &options.range, options.page, seq, &mut output)?;
    }
    let response = client.expect("UNPIN", "UNPIN")?;
    if response.as_slice() != [cut] {
        return Err(wire::remote_format("unpin sequence"));
    }
    writeln!(output, "END {seq} {total}")?;
    output.flush()?;
    Ok(())
}
