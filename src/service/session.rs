use super::automation;
use super::command::{self, Command, HandoffCommand, Target};
use super::wire::{self, flag, hex};
use super::{Permit, ViewQuota};
use crate::batch::Engine;
use crate::batch::View;
use crate::batch::worker::Supervisor;
use crate::family::Cell;
use crate::feed::Delivery;
use crate::handoff::HandoffPage;
use crate::{Error, Result, Seq};
use std::fmt::Write;
use std::path::Path;
use std::time::Duration;

#[derive(Default)]
pub struct Session {
    pinned: Option<Pinned>,
}

struct Pinned {
    view: View,
    _permit: Permit,
}

pub struct Reply {
    pub line: String,
    pub close: bool,
}

fn result_cell(cell: Option<Cell>) -> String {
    match cell {
        None => "*".to_owned(),
        Some(cell) => match cell.value {
            None => format!("{}:!", cell.seq),
            Some(value) => format!("{}:{}", cell.seq, hex(&value)),
        },
    }
}

fn append_cell(out: &mut String, view: &View, (family, key): Target) -> Result<()> {
    let cell = view.get(&family, &key)?;
    write!(out, " {}", result_cell(cell)).unwrap();
    Ok(())
}

fn format_delivery(tag: &str, delivery: Delivery) -> String {
    let mut out = format!(
        "{tag} {} {} {} {}",
        delivery.id.unwrap_or(0), delivery.through, delivery.observed, delivery.commits.len()
    );
    for commit in delivery.commits {
        write!(out, " {},{}", commit.seq, commit.request.token.as_deref().unwrap_or("-")).unwrap();
        for write in &commit.request.writes {
            match &write.value {
                Some(value) => {
                    write!(out, ",P:{}:{}:{}", write.family, hex(&write.key), hex(value)).unwrap();
                }
                None => {
                    write!(out, ",D:{}:{}", write.family, hex(&write.key)).unwrap();
                }
            }
        }
    }
    out
}

fn change_page(delivery: Delivery) -> String {
    format_delivery("POLL", delivery)
}

fn handoff_row_token(key: &[u8], seq: Seq, value: &Option<Vec<u8>>) -> String {
    let cell = match value {
        None => "!".to_owned(),
        Some(value) => hex(value),
    };
    format!("{}:{seq}:{cell}", hex(key))
}

fn handoff_page_line(page: HandoffPage) -> String {
    let mut out = format!(
        "HANDOFF PAGE {} {} {} {} {}",
        page.id, page.base, page.family, flag(page.more), page.examined
    );
    for row in &page.rows {
        write!(out, " {}", handoff_row_token(&row.key, row.seq, &row.value)).unwrap();
    }
    out
}

fn handoff_list(engine: &Engine) -> String {
    let infos = engine.handoff_list();
    let mut out = format!("HANDOFF LIST {}", infos.len());
    for handoff in infos {
        let pending = handoff.pending.map_or(0, |(id, _, _)| id);
        let (pending_through, pending_count) = handoff.pending.map_or((0, 0), |(_, through, count)| (through, count));
        write!(
            out,
            " H:{}:{}:{}:{}:{}:{}:{}:{}:{}",
            handoff.id, handoff.base, handoff.rows, flag(handoff.complete),
            handoff.cursor, pending, pending_through, pending_count,
            handoff.families.join(",")
        ).unwrap();
    }
    out
}

fn status(engine: &Engine) -> String {
    let status = engine.status();
    let mut out = format!(
        "STATUS latest={} generation={} writable={} replayed={} covered={} trimmed={} orphans={}",
        status.latest, status.generation, flag(status.writable), status.recovery.replayed,
        status.recovery.covered, status.recovery.tail_bytes, status.recovery.removed_files
    );
    for family in status.families {
        write!(out, " F:{}:{}:{}:{}:{}:{}:{}:{}:{}:{}",
            family.name, family.id, family.frontier, family.active_rows, family.active_bytes,
            family.frozen_rows, family.frozen_bytes, family.frozen_through.unwrap_or(0),
            family.tables, family.table_bytes
        ).unwrap();
    }
    out
}

fn subscriptions(engine: &Engine) -> String {
    let mut out = "SUBS".to_owned();
    for sub in engine.subscriptions() {
        let (pending, through, entries) = sub.pending.unwrap_or((0, 0, 0));
        let families = if sub.families.is_empty() { "*".into() } else { sub.families.join(",") };
        write!(out, " S:{}:{}:{}:{}:{}:{}:{}",
            sub.name, sub.cursor, sub.last_ack, pending, through, entries, families
        ).unwrap();
    }
    out
}

fn segment_page(engine: &Engine, after: Seq, limit: usize) -> Result<String> {
    if !(1..=256).contains(&limit) {
        return Err(Error::Invalid("WAL listing limit out of range".into()));
    }
    let segments = engine.status().segments;
    let offset = segments.partition_point(|segment| segment.start <= after);
    let end = (offset + limit).min(segments.len());
    let mut out = format!("WAL {}", flag(end < segments.len()));
    for segment in &segments[offset..end] {
        write!(out, " W:{}:{}:{}", segment.start, segment.end.unwrap_or(0), segment.bytes).unwrap();
    }
    Ok(out)
}

fn run_page(engine: &Engine, family: &str, after: u64, limit: usize, verify: bool) -> Result<String> {
    let page = engine.runs(family, after, limit, verify)?;
    let mut out = format!(
        "RUNS {} {} {} {} {}",
        page.family,
        page.generation,
        page.frontier,
        flag(page.more),
        page.examined_bytes,
    );
    for run in page.runs {
        let table = run.descriptor;
        write!(
            out,
            " T:{}:{}:{}:{}:{}:{}:{}",
            table.number,
            table.min_seq,
            table.max_seq,
            table.rows,
            table.bytes,
            hex(&run.first_key),
            hex(&run.last_key),
        ).unwrap();
    }
    Ok(out)
}

impl Session {
    fn at_view<T>(&self, engine: &Engine, action: impl FnOnce(&View) -> Result<T>) -> Result<T> {
        if let Some(pinned) = &self.pinned {
            action(&pinned.view)
        } else {
            action(&engine.view())
        }
    }

    fn execute(
        &mut self,
        engine: &Engine,
        checkpoints: Option<&Path>,
        maintenance: Option<&Supervisor>,
        quota: &ViewQuota,
        command: Command,
    ) -> Result<(String, bool)> {
        let output = match command {
            Command::Quit => return Ok(("BYE".into(), true)),
            Command::Ping => format!("PONG {}", std::process::id()),
            Command::Help => format!("HELP {}", command::COMMANDS),
            Command::Create(name) => format!("CREATE {}", engine.create_family(&name)?),
            Command::Batch(request) => {
                let receipt = engine.commit(request)?;
                format!("BATCH {} {} {}", receipt.seq, flag(receipt.duplicate), receipt.mutations)
            }
            Command::Pin => {
                if self.pinned.is_some() {
                    return Err(Error::Conflict("a view is already pinned on this connection".into()));
                }
                let permit = quota.pin()?;
                let view = engine.view();
                let result = format!("PIN {}", view.seq);
                self.pinned = Some(Pinned { view, _permit: permit });
                result
            }
            Command::Unpin => {
                let pinned = self.pinned.take().ok_or_else(|| Error::Missing("no pinned view".into()))?;
                format!("UNPIN {}", pinned.view.seq)
            }
            Command::Families => self.at_view(engine, |view| {
                Ok(format!("FAMILIES {} {}", view.seq, view.families().collect::<Vec<_>>().join(" ")))
            })?,
            Command::Get((family, key)) => self.at_view(engine, |view| {
                let cell = view.get(&family, &key)?;
                Ok(format!("GET {} {}", view.seq, result_cell(cell)))
            })?,
            Command::MultiGet(targets) => self.at_view(engine, |view| {
                let mut out = format!("MULTIGET {}", view.seq);
                for target in targets {
                    append_cell(&mut out, view, target)?;
                }
                Ok(out)
            })?,
            Command::Scan { family, range, limit } => self.at_view(engine, |view| {
                let page = view.scan(&family, &range, limit)?;
                let mut out = format!("SCAN {} {} {}", view.seq, flag(page.more), page.examined);
                for row in page.rows {
                    write!(out, " {}:{}:{}", hex(&row.key), row.seq, hex(&row.value)).unwrap();
                }
                Ok(out)
            })?,
            Command::Flush(family) => {
                let report = engine.flush(&family)?;
                format!("FLUSH {} {} {} {} {}", report.family, report.through,
                    report.table.unwrap_or(0), report.rows, report.bytes)
            }
            Command::Compact(family) => {
                let report = engine.compact(&family)?;
                format!("COMPACT {} {} {} {} {}", report.family, report.through,
                    report.table.unwrap_or(0), report.retired, report.bytes)
            }
            Command::Status => status(engine),
            Command::Wal { after, limit } => segment_page(engine, after, limit)?,
            Command::Runs { family, after, limit, verify } => run_page(engine, &family, after, limit, verify)?,
            Command::Wait { after, milliseconds } => {
                format!("WAIT {}", engine.wait_after(after, Duration::from_millis(milliseconds))?)
            }
            Command::Subscribe { name, start, families } => {
                format!("SUBSCRIBE {}", engine.subscribe(&name, &families, start)?)
            }
            Command::Unsubscribe(name) => {
                engine.unsubscribe(&name)?;
                "UNSUBSCRIBE".into()
            }
            Command::Poll { name, limit } => change_page(engine.poll(&name, limit)?),
            Command::Confirm { name, id } => {
                let confirmed = engine.confirm(&name, id)?;
                format!("ACK {} {}", confirmed.cursor, flag(confirmed.duplicate))
            }
            Command::Subs => subscriptions(engine),
            Command::Control => {
                let paused = engine.control.paused_at().map_or_else(|| "running".into(), |stage| stage.to_string());
                format!("CONTROL {} {paused}", std::process::id())
            }
            Command::Resume => format!("RESUME {}", flag(engine.control.resume())),
            Command::Checkpoint(destination) => {
                let root = checkpoints.ok_or_else(|| Error::Invalid("online checkpoints are disabled".into()))?;
                let report = engine.checkpoint(root, &destination)?;
                format!("CHECKPOINT {} {} {}", report.seq, report.files, report.bytes)
            }
            Command::Handoff(command) => match command {
                HandoffCommand::Begin { id, selection } => {
                    let begin = engine.handoff_begin(&id, &selection)?;
                    format!(
                        "HANDOFF BEGIN {} {} {} {} {}",
                        begin.id, begin.base, flag(begin.duplicate), begin.rows,
                        begin.families.join(",")
                    )
                }
                HandoffCommand::Page { id, family, after, limit } => {
                    handoff_page_line(engine.handoff_page(&id, &family, after, limit)?)
                }
                HandoffCommand::Done { id } => {
                    let receipt = engine.handoff_complete(&id)?;
                    format!(
                        "HANDOFF DONE {} {} {} {}",
                        id, receipt.base, receipt.rows, flag(receipt.duplicate)
                    )
                }
                HandoffCommand::Poll { id, limit } => {
                    format_delivery("HANDOFF POLL", engine.handoff_poll(&id, limit)?)
                }
                HandoffCommand::Ack { id, delivery } => {
                    let confirmation = engine.handoff_ack(&id, delivery)?;
                    format!("HANDOFF ACK {} {}", confirmation.cursor, flag(confirmation.duplicate))
                }
                HandoffCommand::List => handoff_list(engine),
            },
            Command::Auto(command) => automation::execute(maintenance, command)?,
        };
        Ok((output, false))
    }

    pub fn handle(
        &mut self,
        engine: &Engine,
        checkpoints: Option<&Path>,
        maintenance: Option<&Supervisor>,
        quota: &ViewQuota,
        line: &str,
    ) -> Reply {
        let result = command::parse(line)
            .and_then(|command| self.execute(engine, checkpoints, maintenance, quota, command));
        match result {
            Ok((line, close)) if line.len() + 4 < wire::MAX_LINE => Reply { line: format!("OK {line}"), close },
            Ok(_) => Reply { line: "ERR LIMIT response exceeds protocol limit".into(), close: false },
            Err(error) => Reply { line: wire::error_message(&error), close: false },
        }
    }
}
