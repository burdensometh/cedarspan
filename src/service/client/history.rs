use super::Client;
use crate::batch::model::{Commit, Condition, Mutation, Request, Test};
use crate::batch::{MAX_HISTORY_PAGE, model};
use crate::recovery::audit::LogWindow;
use crate::service::operator::print_log;
use crate::service::wire;
use crate::version::validate_name;
use crate::{Error, Result, Seq};
use std::io::Write;
use std::sync::Arc;

pub struct HistoryOptions {
    pub after: Seq,
    pub through: Option<Seq>,
    pub families: Vec<String>,
    pub page: usize,
}

fn number(field: &str, what: &str) -> Result<u64> {
    field.parse().map_err(|_| wire::remote_format(what))
}

fn operation(field: &str) -> Result<Mutation> {
    let mut columns = field.split(':');
    let kind = columns.next().unwrap_or_default();
    let family = columns.next().ok_or_else(|| wire::remote_format("history operation"))?;
    let key = columns.next().ok_or_else(|| wire::remote_format("history operation"))?;
    if !validate_name(family) {
        return Err(wire::remote_format("history family"));
    }
    let key = wire::key(key)?;
    let value = match (kind, columns.next(), columns.next()) {
        ("P", Some(value), None) => Some(wire::value(value)?),
        ("D", None, None) => None,
        _ => return Err(wire::remote_format("history operation tag")),
    };
    Ok(Mutation { family: family.to_owned(), key, value })
}

fn transaction(field: &str, previous: Seq, through: Seq) -> Result<Commit> {
    let mut fields = field.split(',');
    let seq = number(fields.next().ok_or_else(|| wire::remote_format("history transaction"))?, "history transaction")?;
    let token = fields.next().ok_or_else(|| wire::remote_format("history request identity"))?;
    let conditions = number(fields.next().ok_or_else(|| wire::remote_format("history condition count"))?, "history condition count")?;
    if seq <= previous || seq > through || conditions > model::MAX_CHECKS as u64
        || (token != "-" && !model::valid_token(token))
    {
        return Err(wire::remote_format("history transaction order"));
    }
    let token = (token != "-").then(|| token.to_owned());
    let mut writes = Vec::new();
    for field in fields {
        writes.push(operation(field)?);
    }
    if writes.is_empty() || writes.len() > model::MAX_OPERATIONS {
        return Err(wire::remote_format("history transaction size"));
    }
    // Only the condition count travels on the wire; placeholders carry it for printing.
    let checks = vec![Condition { family: String::new(), key: Vec::new(), test: Test::Missing }; conditions as usize];
    Ok(Commit { seq, request: Request { token, checks, writes }, changes: Vec::new() })
}

/// Pages one committed-history window against a running service. The cutoff
/// reported by the first page is pinned for the rest of the run, so commits,
/// segment rolls and flushes that happen during the walk cannot move it.
pub fn history(client: &mut Client, options: HistoryOptions, mut output: impl Write) -> Result<()> {
    if !(1..=MAX_HISTORY_PAGE).contains(&options.page) {
        return Err(Error::Invalid("history page size out of range".into()));
    }
    if options.families.iter().any(|family| !validate_name(family)) {
        return Err(Error::Invalid("invalid history family name".into()));
    }
    let selection = if options.families.is_empty() { "*".to_owned() } else { options.families.join(",") };
    let mut after = options.after;
    let mut through = options.through;
    // The first reply adopts the server's effective cutoff (it may clamp an
    // explicit --through to the published head); later pages must echo it.
    let mut pinned = false;
    loop {
        let cutoff = through.map_or_else(|| "*".to_owned(), |through| through.to_string());
        let response = client.expect(&format!("HISTORY {after} {cutoff} {selection} {}", options.page), "HISTORY")?;
        let [scanned, pinned_now, observed, more, count, transactions @ ..] = response.as_slice() else {
            return Err(wire::remote_format("history"));
        };
        let scanned = number(scanned, "history cursor")?;
        let pinned_now = number(pinned_now, "history cutoff")?;
        let observed = number(observed, "history observed")?;
        let more = match more.as_str() {
            "0" => false,
            "1" => true,
            _ => return Err(wire::remote_format("history pagination")),
        };
        if number(count, "history count")? != transactions.len() as u64
            || transactions.len() > options.page || pinned_now > observed || scanned > pinned_now
            || (scanned < pinned_now) != more
        {
            return Err(wire::remote_format("history pagination"));
        }
        if pinned && Some(pinned_now) != through {
            return Err(wire::remote_format("history cutoff drift"));
        }
        let mut commits = Vec::with_capacity(transactions.len());
        for field in transactions {
            commits.push(Arc::new(transaction(field, after, pinned_now)?));
        }
        print_log(LogWindow { latest: observed, scanned_through: scanned, more, commits }, &mut output)?;
        if !more {
            output.flush()?;
            return Ok(());
        }
        if scanned <= after {
            return Err(wire::remote_format("history progress"));
        }
        after = scanned;
        through = Some(pinned_now);
        pinned = true;
    }
}
