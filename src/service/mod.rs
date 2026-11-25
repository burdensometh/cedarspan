mod automation;
mod command;
mod session;
pub mod client;
pub mod operator;
pub mod wire;

use crate::batch::Engine;
use crate::batch::worker::{Policy, Supervisor, Worker};
use crate::version::disk;
use crate::{Error, Result};
use std::io::{self, BufReader, BufWriter, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::Duration;

pub const DEFAULT_ADDRESS: &str = "127.0.0.1:7460";
pub const DEFAULT_CONNECTIONS: usize = 64;
pub const DEFAULT_PINNED_VIEWS: usize = 16;
pub const DEFAULT_SECONDS: u64 = 45;

pub struct Settings {
    pub connections: usize,
    pub pinned_views: usize,
    pub idle: Duration,
    pub checkpoints: Option<PathBuf>,
    pub maintenance: Option<Policy>,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            connections: DEFAULT_CONNECTIONS,
            pinned_views: DEFAULT_PINNED_VIEWS,
            idle: Duration::from_secs(DEFAULT_SECONDS),
            checkpoints: None,
            maintenance: None,
        }
    }
}

impl Settings {
    pub fn validate(&self) -> Result<()> {
        if !(1..=256).contains(&self.connections) {
            return Err(Error::Invalid("connection limit out of range".into()));
        }
        if !(1..=256).contains(&self.pinned_views) {
            return Err(Error::Invalid("pinned view limit out of range".into()));
        }
        if !(Duration::from_secs(1)..=Duration::from_secs(600)).contains(&self.idle) {
            return Err(Error::Invalid("idle timeout out of range".into()));
        }
        if let Some(policy) = self.maintenance {
            policy.validate()?;
        }
        Ok(())
    }
}

struct Permit {
    shared: Arc<AtomicUsize>,
}

impl Permit {
    fn acquire(shared: Arc<AtomicUsize>, maximum: usize) -> Option<Self> {
        shared.fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
            (current < maximum).then_some(current + 1)
        }).ok()?;
        Some(Self { shared })
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        self.shared.fetch_sub(1, Ordering::AcqRel);
    }
}

struct ViewQuota {
    count: Arc<AtomicUsize>,
    maximum: usize,
}

impl ViewQuota {
    fn new(maximum: usize) -> Self {
        Self { count: Arc::new(AtomicUsize::new(0)), maximum }
    }

    fn pin(&self) -> Result<Permit> {
        Permit::acquire(self.count.clone(), self.maximum)
            .ok_or_else(|| Error::Busy("all pinned view slots are occupied".into()))
    }
}

fn connection(
    stream: TcpStream,
    engine: &Engine,
    settings: &Settings,
    maintenance: Option<&Supervisor>,
    quota: &ViewQuota,
) -> io::Result<()> {
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(settings.idle))?;
    stream.set_write_timeout(Some(settings.idle))?;
    let mut reader = BufReader::new(&stream);
    let mut writer = BufWriter::new(&stream);
    let mut session = session::Session::default();
    loop {
        match wire::read_line(&mut reader)? {
            wire::Line::Eof => return Ok(()),
            wire::Line::Oversized => return wire::write_line(&mut writer, "ERR LIMIT request too long"),
            wire::Line::NonText => return wire::write_line(&mut writer, "ERR INVALID expected a complete ASCII line"),
            wire::Line::Complete(line) => {
                let reply = session.handle(engine, settings.checkpoints.as_deref(), maintenance, quota, &line);
                wire::write_line(&mut writer, &reply.line)?;
                if reply.close {
                    return Ok(());
                }
            }
        }
    }
}

fn disconnect(mut stream: TcpStream) {
    let _ = stream.set_write_timeout(Some(Duration::from_millis(100)));
    let _ = wire::write_line(&mut stream, "ERR BUSY connection limit reached");
}

fn validate_checkpoints(root: &Path) -> Result<PathBuf> {
    disk::ensure_dir(root)?;
    Ok(std::fs::canonicalize(root)?)
}

pub fn serve(engine: Arc<Engine>, address: SocketAddr, mut settings: Settings) -> Result<()> {
    settings.validate()?;
    if let Some(root) = settings.checkpoints.take() {
        settings.checkpoints = Some(validate_checkpoints(&root)?);
    }
    let listener = TcpListener::bind(address)?;
    let worker = settings.maintenance.map(|policy| Worker::start(&engine, policy)).transpose()?;
    let control = worker.as_ref().map(Worker::control);
    println!("READY {} {}", listener.local_addr()?, std::process::id());
    io::stdout().flush()?;
    let active = Arc::new(AtomicUsize::new(0));
    let quota = Arc::new(ViewQuota::new(settings.pinned_views));
    let settings = Arc::new(settings);
    for incoming in listener.incoming() {
        let stream = match incoming {
            Ok(stream) => stream,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error.into()),
        };
        let Some(permit) = Permit::acquire(active.clone(), settings.connections) else {
            disconnect(stream);
            continue;
        };
        let engine = engine.clone();
        let settings = settings.clone();
        let control = control.clone();
        let quota = quota.clone();
        if let Err(error) = thread::Builder::new().name("cedar-connection".to_owned()).spawn(move || {
            let _permit = permit;
            if let Err(error) = connection(stream, &engine, &settings, control.as_deref(), &quota) {
                match error.kind() {
                    io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock | io::ErrorKind::BrokenPipe
                    | io::ErrorKind::ConnectionReset | io::ErrorKind::UnexpectedEof => {}
                    _ => eprintln!("cedarspan: connection: {error}"),
                }
            }
        }) {
            eprintln!("cedarspan: cannot allocate connection thread: {error}");
        }
    }
    Ok(())
}
