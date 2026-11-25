use crate::batch::worker::{Policy, Supervisor};
use crate::service::wire::flag;
use crate::{Error, Result};
use std::fmt::Write;

pub enum Command {
    Status,
    Pause,
    Resume,
    Run,
    Configure(Policy),
}

fn number<T: std::str::FromStr>(field: &str) -> Result<T> {
    field.parse().map_err(|_| Error::Invalid("invalid maintenance policy value".into()))
}

pub fn parse(words: &[&str]) -> Result<Command> {
    match words {
        ["STATUS"] => Ok(Command::Status),
        ["PAUSE"] => Ok(Command::Pause),
        ["RESUME"] => Ok(Command::Resume),
        ["RUN"] => Ok(Command::Run),
        ["CONFIG", period, flush, compact, budget] => {
            let policy = Policy {
                period_ms: number(period)?,
                flush_above: number(flush)?,
                compact_above: number(compact)?,
                max_work: number(budget)?,
            }.validate()?;
            Ok(Command::Configure(policy))
        }
        _ => Err(Error::Invalid("expected AUTO STATUS, PAUSE, RESUME, RUN or CONFIG".into())),
    }
}

fn report(supervisor: &Supervisor) -> String {
    let status = supervisor.status();
    let mut line = format!(
        "AUTO paused={} sweeping={} scheduled={} turns={} successful={} rejected={} policy={}:{}:{}:{}",
        flag(status.paused), flag(status.sweeping), flag(status.requested), status.turns,
        status.successful, status.rejected, status.policy.period_ms, status.policy.flush_above,
        status.policy.compact_above, status.policy.max_work
    );
    for item in status.recent {
        write!(line, " E:{}:{}:{}:{}:{}", item.turn, item.family, item.action.name(),
            item.through.unwrap_or(0), item.error.unwrap_or("-")
        ).unwrap();
    }
    line
}

pub fn execute(supervisor: Option<&Supervisor>, command: Command) -> Result<String> {
    let Some(supervisor) = supervisor else {
        if matches!(command, Command::Status) {
            return Ok("AUTO disabled".into());
        }
        return Err(Error::Invalid("background maintenance is disabled".into()));
    };
    match command {
        Command::Status => {}
        Command::Pause => supervisor.pause(true),
        Command::Resume => supervisor.pause(false),
        Command::Run => supervisor.schedule(),
        Command::Configure(policy) => supervisor.update(policy)?,
    }
    Ok(report(supervisor))
}
