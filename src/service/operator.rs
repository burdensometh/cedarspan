use crate::recovery::audit::{Comparison, FamilyDelta, LogWindow};
use crate::{Result, Seq};
use std::io::Write;

fn optional(value: Option<impl std::fmt::Display>) -> String {
    value.map_or_else(|| "-".into(), |value| value.to_string())
}

fn print_family(output: &mut impl Write, family: FamilyDelta) -> Result<()> {
    let first = optional(family.first_difference.as_deref().map(super::wire::hex));
    writeln!(
        output,
        "FAMILY {} left_id={} right_id={} left_frontier={} right_frontier={} left_only={} right_only={} unequal={} first={}",
        family.name,
        optional(family.left_id),
        optional(family.right_id),
        optional(family.left_frontier),
        optional(family.right_frontier),
        family.only_left,
        family.only_right,
        family.different,
        first,
    )?;
    Ok(())
}

pub fn print_comparison(report: Comparison, mut output: impl Write) -> Result<()> {
    writeln!(
        output,
        "HISTORY left={} right={} common={} divergent={} prefix={}",
        report.left_latest,
        report.right_latest,
        report.common_through,
        optional(report.divergent),
        super::wire::flag(report.left_is_prefix()),
    )?;
    for family in report.families {
        print_family(&mut output, family)?;
    }
    for sub in report.subscriptions {
        writeln!(
            output,
            "SUB {} left={} right={} left_pending={} right_pending={} same={}",
            sub.name,
            optional(sub.left_cursor),
            optional(sub.right_cursor),
            optional(sub.left_pending),
            optional(sub.right_pending),
            super::wire::flag(sub.same),
        )?;
    }
    Ok(())
}

fn row_prefix(out: &mut impl Write, seq: Seq, index: usize, family: &str, key: &[u8]) -> Result<()> {
    write!(out, "OP {seq} {index} {family} {}", super::wire::hex(key))?;
    Ok(())
}

fn print_prior(prior: &crate::batch::model::Prior) -> String {
    use crate::batch::model::Prior;
    match prior {
        Prior::Absent => "*".into(),
        Prior::Value(None) => "!".into(),
        Prior::Value(Some(value)) => super::wire::hex(value),
    }
}

pub fn print_log(report: LogWindow, mut output: impl Write) -> Result<()> {
    writeln!(
        output,
        "WINDOW latest={} scanned_through={} more={} commits={}",
        report.latest,
        report.scanned_through,
        super::wire::flag(report.more),
        report.commits.len(),
    )?;
    for commit in report.commits {
        writeln!(
            output,
            "COMMIT {} {} {} {}",
            commit.seq,
            commit.request.token.as_deref().unwrap_or("-"),
            commit.request.checks.len(),
            commit.request.writes.len(),
        )?;
        for (index, (write, change)) in commit.request.writes.iter().zip(&commit.changes).enumerate() {
            row_prefix(&mut output, commit.seq, index, &write.family, &write.key)?;
            match &write.value {
                Some(value) => writeln!(output, " PUT {} PRIOR {}", super::wire::hex(value),
                    print_prior(&change.prior))?,
                None => writeln!(output, " DELETE PRIOR {}", print_prior(&change.prior))?,
            }
        }
    }
    Ok(())
}
