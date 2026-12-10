use cedarspan::batch::{Engine, Options};
use cedarspan::batch::worker::Policy;
use cedarspan::family::range::{Direction, Range};
use cedarspan::recovery::control::Control;
use cedarspan::service::client::{self, Client, ConsumeOptions, DumpOptions, HandoffOptions};
use cedarspan::service::{self, Settings, wire};
use cedarspan::{Error, Result, recovery};
use std::collections::BTreeMap;
use std::env;
use std::fs::File;
use std::io::{self, BufReader, Write};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

const HELP: &str = "\
Cedarspan storage service
  serve --dir DIR [--listen IP:PORT] [--segment-bytes N] [--active-bytes N]
        [--connections N] [--pinned-views N] [--idle-seconds N] [--checkpoints DIR]
        [--maintain] [--maintenance-ms N] [--flush-above N] [--compact-above N] [--maintenance-work N]
        [--crash-at STAGE[:COUNT]] [--pause-at STAGE[:COUNT]]
  inspect --dir DIR [--deep]
  compare --left DIR --right DIR [--require-prefix]
  log --dir DIR [--after SEQ] [--through SEQ] [--families LIST] [--limit N]
  request [--address IP:PORT] [--timeout-ms N] -- COMMAND [ARGS...]
  script [--address IP:PORT] [--timeout-ms N] [--file FILE] [--keep-going]
  dump [--address IP:PORT] [--timeout-ms N] [--families LIST]
       [--lower HEX] [--upper HEX] [--reverse] [--page N]
  consume [--address IP:PORT] [--timeout-ms N] --sub NAME --source NAME --out DIR
          [--pages N] [--limit N] [--wait-ms N]
  handoff [--address IP:PORT] [--timeout-ms N] --id NAME [--out DIR] [--families LIST]
          [--page N] [--tail N] [--wait-ms N] [--cycles N] [--verify]";

struct Arguments {
    flags: BTreeMap<String, Option<String>>,
    tail: Vec<String>,
}

impl Arguments {
    fn parse(args: impl IntoIterator<Item = String>, switches: &[&str]) -> Result<Self> {
        let mut args = args.into_iter();
        let mut flags = BTreeMap::new();
        let mut tail = Vec::new();
        while let Some(argument) = args.next() {
            if argument == "--" {
                tail.extend(args);
                break;
            }
            let Some(flag) = argument.strip_prefix("--") else {
                return Err(Error::Invalid(format!("expected an option, found {argument}")));
            };
            if flags.contains_key(flag) {
                return Err(Error::Invalid(format!("repeated option --{flag}")));
            }
            let value = if switches.contains(&flag) {
                None
            } else {
                let value = args.next().filter(|value| !value.starts_with("--"))
                    .ok_or_else(|| Error::Invalid(format!("option --{flag} requires a value")))?;
                Some(value)
            };
            flags.insert(flag.to_owned(), value);
        }
        Ok(Self { flags, tail })
    }

    fn switch(&mut self, name: &str) -> bool {
        self.flags.remove(name).is_some()
    }

    fn value(&mut self, name: &str) -> Option<String> {
        self.flags.remove(name).flatten()
    }

    fn required(&mut self, name: &str) -> Result<String> {
        self.value(name).ok_or_else(|| Error::Invalid(format!("missing --{name}")))
    }

    fn optional<T: FromStr>(&mut self, name: &str) -> Result<Option<T>> {
        self.value(name).map(|text| text.parse().map_err(|_| Error::Invalid(format!("invalid --{name}"))))
            .transpose()
    }

    fn default<T: FromStr>(&mut self, name: &str, default: T) -> Result<T> {
        Ok(self.optional(name)?.unwrap_or(default))
    }

    fn finish(&self) -> Result<()> {
        if let Some(name) = self.flags.keys().next() {
            return Err(Error::Invalid(format!("unrecognized option --{name}")));
        }
        if !self.tail.is_empty() {
            return Err(Error::Invalid("unexpected arguments after --".into()));
        }
        Ok(())
    }
}

fn address(text: &str) -> Result<SocketAddr> {
    text.parse().map_err(|_| Error::Invalid("expected numeric IP:port".into()))
}

struct Connection {
    address: SocketAddr,
    timeout: Duration,
}

impl Connection {
    fn read(args: &mut Arguments) -> Result<Self> {
        let address = args.value("address").unwrap_or_else(|| service::DEFAULT_ADDRESS.to_owned());
        let timeout = args.default("timeout-ms", 35_000)?;
        if !(1..=600_000).contains(&timeout) {
            return Err(Error::Invalid("client timeout out of range".into()));
        }
        Ok(Self { address: self::address(&address)?, timeout: Duration::from_millis(timeout) })
    }

    fn open(self) -> Result<Client> {
        Client::connect(self.address, self.timeout)
    }
}

fn serve(mut args: Arguments) -> Result<()> {
    let directory = args.required("dir")?;
    let listen = args.value("listen").unwrap_or_else(|| service::DEFAULT_ADDRESS.to_owned());
    let address = address(&listen)?;
    let mut options = Options::default();
    options.segment_bytes = args.default("segment-bytes", options.segment_bytes)?;
    options.active_bytes = args.default("active-bytes", options.active_bytes)?;
    options.control = Control::new(args.optional("crash-at")?, args.optional("pause-at")?)?;
    let maintenance = if args.switch("maintain") {
        let default = Policy::default();
        Some(Policy {
            period_ms: args.default("maintenance-ms", default.period_ms)?,
            flush_above: args.default("flush-above", default.flush_above)?,
            compact_above: args.default("compact-above", default.compact_above)?,
            max_work: args.default("maintenance-work", default.max_work)?,
        })
    } else {
        None
    };
    let settings = Settings {
        connections: args.default("connections", service::DEFAULT_CONNECTIONS)?,
        pinned_views: args.default("pinned-views", service::DEFAULT_PINNED_VIEWS)?,
        idle: Duration::from_secs(args.default("idle-seconds", service::DEFAULT_SECONDS)?),
        checkpoints: args.value("checkpoints").map(PathBuf::from),
        maintenance,
    };
    args.finish()?;
    settings.validate()?;
    let engine = Arc::new(Engine::open(directory, options)?);
    service::serve(engine, address, settings)
}

fn inspect(mut args: Arguments) -> Result<()> {
    let root = PathBuf::from(args.required("dir")?);
    let deep = args.switch("deep");
    args.finish()?;
    let info = recovery::inspect(&root, deep)?;
    let stdout = io::stdout();
    let mut out = stdout.lock();
    writeln!(out, "STORE {} {} {} {} {}",
        info.generation, info.report.latest, info.report.tail_bytes, info.subscriptions, wire::flag(deep)
    )?;
    for family in info.families {
        writeln!(out, "FAMILY {} {} {} {} {}", family.name, family.id, family.frontier, family.tables, family.table_bytes)?;
    }
    for segment in info.report.segments {
        writeln!(out, "WAL {} {} {} {}", segment.start, segment.end.unwrap_or(0), segment.bytes, segment.safe_bytes)?;
    }
    for file in info.unreferenced_tables {
        writeln!(out, "ORPHAN {file}")?;
    }
    if let Some(replay) = info.replay {
        writeln!(
            out,
            "REPLAY commits={} writes={} conditions={} deletions={} live={} tombstones={}",
            replay.commits, replay.writes, replay.conditions, replay.deletions, replay.live, replay.tombstones,
        )?;
    }
    Ok(())
}

fn compare(mut args: Arguments) -> Result<()> {
    let left = PathBuf::from(args.required("left")?);
    let right = PathBuf::from(args.required("right")?);
    let require_prefix = args.switch("require-prefix");
    args.finish()?;
    let report = recovery::audit::compare(&left, &right)?;
    let good = report.left_is_prefix();
    service::operator::print_comparison(report, io::stdout().lock())?;
    if require_prefix && !good {
        return Err(Error::Conflict("left store is not a prefix of right".into()));
    }
    Ok(())
}

fn family_list(text: Option<String>) -> Vec<String> {
    text.map(|text| text.split(',').map(str::to_owned).collect()).unwrap_or_default()
}

fn log(mut args: Arguments) -> Result<()> {
    let root = PathBuf::from(args.required("dir")?);
    let after = args.default("after", 0)?;
    let through = args.optional("through")?;
    let families = family_list(args.value("families"));
    let limit = args.default("limit", 64)?;
    args.finish()?;
    let report = recovery::audit::log_window(&root, after, through, &families, limit)?;
    service::operator::print_log(report, io::stdout().lock())
}

fn request(mut args: Arguments) -> Result<()> {
    let connection = Connection::read(&mut args)?;
    let words = std::mem::take(&mut args.tail);
    if words.is_empty() {
        return Err(Error::Invalid("supply the command after --".into()));
    }
    args.finish()?;
    let response = connection.open()?.request(&words.join(" "))?;
    if response.starts_with("ERR ") {
        return Err(Error::Conflict(response));
    }
    println!("{response}");
    Ok(())
}

fn script(mut args: Arguments) -> Result<()> {
    let connection = Connection::read(&mut args)?;
    let file = args.value("file");
    let keep_going = args.switch("keep-going");
    args.finish()?;
    let mut client = connection.open()?;
    let stdout = io::stdout();
    if let Some(file) = file {
        client::script(&mut client, BufReader::new(File::open(file)?), stdout.lock(), keep_going)
    } else {
        client::script(&mut client, io::stdin().lock(), stdout.lock(), keep_going)
    }
}

fn read_bound(args: &mut Arguments, option: &str) -> Result<Option<Vec<u8>>> {
    args.value(option).map(|text| wire::bound(&text)).transpose().map(Option::flatten)
}

fn dump(mut args: Arguments) -> Result<()> {
    let connection = Connection::read(&mut args)?;
    let families = family_list(args.value("families"));
    let range = Range {
        lower: read_bound(&mut args, "lower")?,
        upper: read_bound(&mut args, "upper")?,
        after: None,
        direction: if args.switch("reverse") { Direction::Reverse } else { Direction::Forward },
    };
    let page = args.default("page", 256)?;
    args.finish()?;
    client::dump(&mut connection.open()?, DumpOptions { families, range, page }, io::stdout().lock())
}

fn consume(mut args: Arguments) -> Result<()> {
    let connection = Connection::read(&mut args)?;
    let options = ConsumeOptions {
        subscription: args.required("sub")?,
        source: args.required("source")?,
        out: PathBuf::from(args.required("out")?),
        page: args.default("limit", 16)?,
        attempts: args.default("pages", 100)?,
        wait_ms: args.default("wait-ms", 0)?,
    };
    if options.wait_ms > 0 && connection.timeout <= Duration::from_millis(options.wait_ms) {
        return Err(Error::Invalid("client timeout must exceed subscription wait".into()));
    }
    args.finish()?;
    client::consume(&mut connection.open()?, options, io::stdout().lock())
}

fn handoff(mut args: Arguments) -> Result<()> {
    let connection = Connection::read(&mut args)?;
    let options = HandoffOptions {
        id: args.required("id")?,
        out: args.value("out").map(PathBuf::from),
        families: family_list(args.value("families")),
        page: args.default("page", 256)?,
        tail_limit: args.default("tail", 16)?,
        wait_ms: args.default("wait-ms", 0)?,
        attempts: args.default("cycles", 10_000)?,
        verify: args.switch("verify"),
    };
    if options.wait_ms > 0 && connection.timeout <= Duration::from_millis(options.wait_ms) {
        return Err(Error::Invalid("client timeout must exceed handoff wait".into()));
    }
    args.finish()?;
    client::handoff(&mut connection.open()?, options, io::stdout().lock())
}

fn run() -> Result<()> {
    let mut args = env::args().skip(1);
    let mode = args.next();
    match mode.as_deref() {
        None | Some("help" | "--help") => {
            println!("{HELP}");
            Ok(())
        }
        Some("serve") => serve(Arguments::parse(args, &["maintain"])?),
        Some("inspect") => inspect(Arguments::parse(args, &["deep"])?),
        Some("compare") => compare(Arguments::parse(args, &["require-prefix"])?),
        Some("log") => log(Arguments::parse(args, &[])?),
        Some("request") => request(Arguments::parse(args, &[])?),
        Some("script") => script(Arguments::parse(args, &["keep-going"])?),
        Some("dump") => dump(Arguments::parse(args, &["reverse"])?),
        Some("consume") => consume(Arguments::parse(args, &[])?),
        Some("handoff") => handoff(Arguments::parse(args, &["verify"])?),
        Some(mode) => Err(Error::Invalid(format!("unknown mode {mode}"))),
    }
}

fn main() {
    if let Err(error) = run() {
        eprintln!("cedarspan {}: {error}", error.code());
        std::process::exit(1);
    }
}
