#[cfg(windows)]
mod win32;

#[cfg(windows)]
use crossbeam_channel::Sender;
use crossbeam_channel::{Receiver, bounded, unbounded};
use std::io::IsTerminal;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    Play,
    Pause,
    Next,
    Previous,
    Stop,
    #[cfg_attr(not(windows), allow(dead_code))]
    SetPosition {
        track_id: String,
        position_ms: u64,
    },
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum PlaybackStatus {
    Playing,
    Paused,
    #[default]
    Stopped,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Snapshot {
    pub track_id: Option<String>,
    pub title: String,
    pub artist: String,
    pub album: String,
    pub art_file: Option<PathBuf>,
    pub duration_ms: Option<u64>,
    pub position_ms: u64,
    pub status: PlaybackStatus,
    pub can_seek: bool,
    pub can_next: bool,
    pub can_previous: bool,
    pub can_play: bool,
    pub can_pause: bool,
    pub seek_serial: u64,
}

impl Snapshot {
    pub fn accepts_position(&self, track_id: &str, position_ms: u64) -> bool {
        self.can_seek
            && self.track_id.as_deref() == Some(track_id)
            && self
                .duration_ms
                .is_none_or(|duration| position_ms <= duration)
    }

    #[cfg(windows)]
    fn metadata_changed(&self, old: &Self) -> bool {
        self.track_id != old.track_id
            || self.title != old.title
            || self.artist != old.artist
            || self.album != old.album
            || self.art_file != old.art_file
            || self.duration_ms != old.duration_ms
    }
}

#[derive(Clone)]
#[cfg(windows)]
struct Events {
    commands: Sender<Command>,
    diagnostics: Sender<String>,
}

#[cfg(windows)]
impl Events {
    fn send(&self, command: Command) -> bool {
        self.commands.try_send(command).is_ok()
    }

    fn diagnostic(&self, message: impl Into<String>) {
        let _ = self.diagnostics.send(message.into());
    }
}

#[derive(Default)]
struct Shared {
    state: Mutex<Snapshot>,
    stopping: AtomicBool,
}

impl Shared {
    #[cfg(any(windows, test))]
    fn snapshot(&self) -> Snapshot {
        self.state.lock().unwrap().clone()
    }

    #[cfg(windows)]
    fn stopping(&self) -> bool {
        self.stopping.load(Ordering::Acquire)
    }
}

pub struct Background {
    shared: Arc<Shared>,
    pub commands: Receiver<Command>,
    pub diagnostics: Receiver<String>,
    worker: Option<JoinHandle<()>>,
}

impl Background {
    pub fn start() -> Self {
        Self::start_if_interactive(
            std::io::stdin().is_terminal() && std::io::stdout().is_terminal(),
        )
    }

    fn start_if_interactive(interactive: bool) -> Self {
        let (commands_tx, commands) = bounded(64);
        let (diagnostics_tx, diagnostics) = unbounded();
        let background = Self {
            shared: Arc::new(Shared::default()),
            commands,
            diagnostics,
            worker: None,
        };
        #[cfg(windows)]
        let mut background = background;
        #[cfg(windows)]
        if interactive {
            let events = Events {
                commands: commands_tx,
                diagnostics: diagnostics_tx,
            };
            let shared = Arc::clone(&background.shared);
            match win32::start(shared, events.clone()) {
                Ok(worker) => background.worker = Some(worker),
                Err(error) => events.diagnostic(format!("SMTC: {error}")),
            }
        }
        #[cfg(not(windows))]
        let _ = (interactive, commands_tx, diagnostics_tx);
        background
    }

    pub fn publish(&self, snapshot: Snapshot) {
        if self.worker.is_some() {
            let mut state = self.shared.state.lock().unwrap();
            if *state != snapshot {
                *state = snapshot;
            }
        }
    }
}

impl Drop for Background {
    fn drop(&mut self) {
        self.shared.stopping.store(true, Ordering::Release);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn headless_runtime_skips_native_services() {
        let background = Background::start_if_interactive(false);
        assert!(background.worker.is_none());
        background.publish(Snapshot {
            status: PlaybackStatus::Playing,
            ..Snapshot::default()
        });
        assert_eq!(background.shared.snapshot(), Snapshot::default());
        assert!(background.commands.is_empty());
        assert!(background.diagnostics.is_empty());
    }

    #[test]
    fn snapshot_accepts_position_and_detects_metadata_changes() {
        let mut snap = Snapshot {
            track_id: Some("track-1".into()),
            title: "Song".into(),
            artist: "Artist".into(),
            duration_ms: Some(120_000),
            can_seek: true,
            ..Snapshot::default()
        };
        assert!(snap.accepts_position("track-1", 60_000));
        assert!(!snap.accepts_position("track-2", 60_000));
        assert!(!snap.accepts_position("track-1", 120_001));
        snap.can_seek = false;
        assert!(!snap.accepts_position("track-1", 60_000));

        #[cfg(windows)]
        {
            let mut next = snap.clone();
            next.position_ms = 5_000;
            assert!(!next.metadata_changed(&snap));
            next.title = "Other Song".into();
            assert!(next.metadata_changed(&snap));
        }
    }
}
