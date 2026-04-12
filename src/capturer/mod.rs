pub mod engine;

use std::{
    error::Error,
    sync::mpsc::{self, TryRecvError},
    time::Duration,
};

use engine::ChannelItem;

use crate::{
    frame::{Frame, FrameType, VideoFrame},
    has_permission, is_supported,
    targets::Target,
};

pub use engine::get_output_frame_size;

#[derive(Debug, Clone, Copy, Default)]
pub enum Resolution {
    _480p,
    _720p,
    _1080p,
    _1440p,
    _2160p,
    _4320p,

    #[default]
    Captured,
}

impl Resolution {
    fn value(&self, aspect_ratio: f32) -> [u32; 2] {
        match *self {
            Resolution::_480p => [640, (640_f32 / aspect_ratio).floor() as u32],
            Resolution::_720p => [1280, (1280_f32 / aspect_ratio).floor() as u32],
            Resolution::_1080p => [1920, (1920_f32 / aspect_ratio).floor() as u32],
            Resolution::_1440p => [2560, (2560_f32 / aspect_ratio).floor() as u32],
            Resolution::_2160p => [3840, (3840_f32 / aspect_ratio).floor() as u32],
            Resolution::_4320p => [7680, (7680_f32 / aspect_ratio).floor() as u32],
            Resolution::Captured => {
                panic!(".value should not be called when Resolution type is Captured")
            }
        }
    }
}

#[derive(Debug, Default, Clone)]
pub struct Point {
    pub x: f64,
    pub y: f64,
}

#[derive(Debug, Default, Clone)]
pub struct Size {
    pub width: f64,
    pub height: f64,
}
#[derive(Debug, Default, Clone)]
pub struct Area {
    pub origin: Point,
    pub size: Size,
}

/// Options passed to the screen capturer
#[derive(Debug, Default, Clone)]
pub struct Options {
    pub fps: u32,
    pub show_cursor: bool,
    pub show_highlight: bool,
    pub target: Option<Target>,
    pub crop_area: Option<Area>,
    pub output_type: FrameType,
    pub output_resolution: Resolution,
    // excluded targets will only work on macOS
    pub excluded_targets: Option<Vec<Target>>,
    /// Only implemented for Windows and macOS currently
    pub captures_audio: bool,
    pub exclude_current_process_audio: bool,
    /// Portal restore token from a previous session.  When set, the
    /// XDG Desktop Portal skips the interactive screen-selection dialog
    /// on Linux.  Ignored on other platforms.
    pub restore_token: Option<String>,
}

/// Screen capturer class
pub struct Capturer {
    engine: engine::Engine,
    rx: mpsc::Receiver<ChannelItem>,
}

#[derive(Debug)]
pub enum CapturerBuildError {
    NotSupported,
    PermissionNotGranted,
    /// The platform capture engine failed to initialize (e.g. portal timeout,
    /// PipeWire error, dbus failure).
    EngineError(String),
}

impl std::fmt::Display for CapturerBuildError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CapturerBuildError::NotSupported => write!(f, "Screen capturing is not supported"),
            CapturerBuildError::PermissionNotGranted => {
                write!(f, "Permission to capture the screen is not granted")
            }
            CapturerBuildError::EngineError(msg) => {
                write!(f, "Capture engine initialization failed: {msg}")
            }
        }
    }
}

impl Error for CapturerBuildError {}

impl Capturer {
    /// Build a new [Capturer] instance with the provided options
    pub fn build(options: Options) -> Result<Capturer, CapturerBuildError> {
        if !is_supported() {
            return Err(CapturerBuildError::NotSupported);
        }

        if !has_permission() {
            return Err(CapturerBuildError::PermissionNotGranted);
        }

        let (tx, rx) = mpsc::sync_channel(2);
        let engine = engine::Engine::new(&options, tx)
            .map_err(CapturerBuildError::EngineError)?;

        Ok(Capturer { engine, rx })
    }

    // TODO
    // Prevent starting capture if already started
    /// Start capturing the frames
    pub fn start_capture(&mut self) {
        self.engine.start();
    }

    /// Stop the capturer
    pub fn stop_capture(&mut self) {
        self.engine.stop();
    }

    /// Get the next captured frame, blocking up to `timeout`.
    ///
    /// Returns `Err(RecvError)` if the channel disconnects (capture engine
    /// died) or if no frame arrives within the timeout (stream likely dead).
    pub fn get_next_frame(&self, timeout: Duration) -> Result<Frame, mpsc::RecvError> {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                return Err(mpsc::RecvError);
            }
            match self.rx.recv_timeout(remaining) {
                Ok(item) => {
                    if let Some(frame) = self.engine.process_channel_item(item) {
                        return Ok(frame);
                    }
                    // Non-frame channel item (e.g. metadata), loop for next.
                }
                Err(mpsc::RecvTimeoutError::Timeout) => return Err(mpsc::RecvError),
                Err(mpsc::RecvTimeoutError::Disconnected) => return Err(mpsc::RecvError),
            }
        }
    }

    /// Drain all pending frames and return the most recent one.
    ///
    /// If multiple frames have queued up between calls, this skips the
    /// older ones and returns only the newest.  Falls back to a bounded
    /// `recv_timeout()` when the channel is empty.  Returns `Err(RecvError)`
    /// if the channel disconnects or no frame arrives within `timeout`
    /// (indicating the PipeWire stream is likely dead).
    pub fn get_latest_frame(&self, timeout: Duration) -> Result<Frame, mpsc::RecvError> {
        let mut latest: Option<Frame> = None;

        loop {
            match self.rx.try_recv() {
                Ok(item) => {
                    if let Some(frame) = self.engine.process_channel_item(item) {
                        latest = Some(frame);
                    }
                }
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => {
                    return latest.ok_or(mpsc::RecvError);
                }
            }
        }

        match latest {
            Some(frame) => Ok(frame),
            None => self.get_next_frame(timeout),
        }
    }

    /// Get the dimensions the frames will be captured in
    pub fn get_output_frame_size(&mut self) -> [u32; 2] {
        self.engine.get_output_frame_size()
    }

    /// Get the portal restore token from the current session.
    ///
    /// On Linux, this returns the token issued by the XDG Desktop Portal
    /// after the user selects a screen.  Pass it via `Options::restore_token`
    /// on subsequent `Capturer::build()` calls to skip the dialog.
    /// Returns `None` on non-Linux platforms or if the portal didn't
    /// issue a token.
    pub fn restore_token(&self) -> Option<String> {
        self.engine.restore_token()
    }

    pub fn raw(&self) -> RawCapturer {
        RawCapturer { capturer: self }
    }
}

pub struct RawCapturer<'a> {
    capturer: &'a Capturer,
}
