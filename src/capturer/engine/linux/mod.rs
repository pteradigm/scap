use std::{
    mem::size_of,
    sync::{
        atomic::{AtomicBool, AtomicU8},
        mpsc::{self, sync_channel, SyncSender},
    },
    thread::JoinHandle,
    time::{Duration, SystemTime},
};

use pipewire as pw;
use pw::{
    context::ContextBox,
    main_loop::MainLoopBox,
    properties::PropertiesBox,
    spa::{
        self,
        param::{
            format::{FormatProperties, MediaSubtype, MediaType},
            video::VideoFormat,
            ParamType,
        },
        pod::{Pod, Property},
        sys::{
            spa_buffer, spa_meta_header, SPA_META_Header, SPA_PARAM_META_size, SPA_PARAM_META_type,
        },
        utils::{Direction, SpaTypes},
    },
    stream::{Stream, StreamState},
};

use crate::{
    capturer::Options,
    frame::{BGRxFrame, Frame, RGBFrame, RGBxFrame, VideoFrame, XBGRFrame},
};

use self::{error::LinCapError, portal::ScreenCastPortal};

mod error;
mod portal;

static CAPTURER_STATE: AtomicU8 = AtomicU8::new(0);
static STREAM_STATE_CHANGED_TO_ERROR: AtomicBool = AtomicBool::new(false);

#[derive(Clone)]
struct ListenerUserData {
    pub tx: mpsc::SyncSender<Frame>,
    pub format: spa::param::video::VideoInfoRaw,
}

fn param_changed_callback(
    _stream: &Stream,
    user_data: &mut ListenerUserData,
    id: u32,
    param: Option<&Pod>,
) {
    let Some(param) = param else {
        return;
    };
    if id != pw::spa::param::ParamType::Format.as_raw() {
        return;
    }
    let (media_type, media_subtype) = match pw::spa::param::format_utils::parse_format(param) {
        Ok(v) => v,
        Err(_) => return,
    };

    if media_type != MediaType::Video || media_subtype != MediaSubtype::Raw {
        return;
    }

    user_data
        .format
        .parse(param)
        // TODO: Tell library user of the error
        .expect("Failed to parse format parameter");
}

fn state_changed_callback(
    _stream: &Stream,
    _user_data: &mut ListenerUserData,
    _old: StreamState,
    new: StreamState,
) {
    match new {
        StreamState::Error(e) => {
            eprintln!("pipewire: State changed to error({e})");
            STREAM_STATE_CHANGED_TO_ERROR.store(true, std::sync::atomic::Ordering::Relaxed);
        }
        _ => {}
    }
}

unsafe fn get_timestamp(buffer: *mut spa_buffer) -> i64 {
    let n_metas = (*buffer).n_metas;
    if n_metas > 0 {
        let mut meta_ptr = (*buffer).metas;
        let metas_end = (*buffer).metas.wrapping_add(n_metas as usize);
        while meta_ptr != metas_end {
            if (*meta_ptr).type_ == SPA_META_Header {
                let meta_header: &mut spa_meta_header =
                    &mut *((*meta_ptr).data as *mut spa_meta_header);
                return meta_header.pts;
            }
            meta_ptr = meta_ptr.wrapping_add(1);
        }
        0
    } else {
        0
    }
}

fn try_send_frame(tx: &mpsc::SyncSender<Frame>, frame: Frame) {
    use std::sync::mpsc::TrySendError;
    match tx.try_send(frame) {
        Ok(()) => {}
        Err(TrySendError::Full(_)) => {
            // Back-pressure: consumer is slower than producer.
            // Drop this frame silently — the consumer will get the
            // next one via get_latest_frame().
        }
        Err(TrySendError::Disconnected(_)) => {
            eprintln!("scap: frame channel disconnected");
        }
    }
}

/// SPA buffer data types (from spa/buffer/buffer.h).
const SPA_DATA_MEM_PTR: u32 = 1;
const SPA_DATA_MEM_FD: u32 = 2;
const SPA_DATA_DMA_BUF: u32 = 3;

/// Read frame data from a spa_data, handling DMA-BUF, MemFd, and MemPtr
/// buffer types.  Returns `None` if the buffer can't be read.
unsafe fn read_spa_data(spa_data: &pw::spa::sys::spa_data) -> Option<(Vec<u8>, usize, usize)> {
    let chunk = spa_data.chunk;
    if chunk.is_null() {
        return None;
    }
    let chunk = &*chunk;
    if chunk.size == 0 {
        return None;
    }
    let offset = chunk.offset as usize;
    let size = chunk.size as usize;

    match spa_data.type_ {
        SPA_DATA_MEM_PTR => {
            // Direct memory pointer — data is CPU-accessible.
            let data_ptr = spa_data.data as *const u8;
            if data_ptr.is_null() {
                return None;
            }
            let maxsize = spa_data.maxsize as usize;
            if offset >= maxsize {
                return None;
            }
            let clamped = size.min(maxsize - offset);
            let data = std::slice::from_raw_parts(data_ptr.add(offset), clamped).to_vec();
            Some((data, offset, clamped))
        }
        SPA_DATA_MEM_FD | SPA_DATA_DMA_BUF => {
            // File-descriptor-backed buffer (memfd or DMA-BUF).
            // MAP_BUFFERS may have set spa_data.data to a valid mmap, but
            // on NVIDIA the DMA-BUF mmap can be invalid (SIGSEGV).
            // Try the mmap'd pointer first; if null, mmap the fd ourselves.
            let data_ptr = spa_data.data as *const u8;
            if !data_ptr.is_null() {
                let maxsize = spa_data.maxsize as usize;
                if offset < maxsize {
                    let clamped = size.min(maxsize - offset);
                    let data = std::slice::from_raw_parts(data_ptr.add(offset), clamped).to_vec();
                    return Some((data, offset, clamped));
                }
            }
            // Fallback: mmap the fd directly.
            let fd = spa_data.fd as i64;
            if fd < 0 {
                return None;
            }
            let map_size = offset + size;
            let mapped = libc::mmap(
                std::ptr::null_mut(),
                map_size,
                libc::PROT_READ,
                libc::MAP_SHARED,
                fd as libc::c_int,
                0,
            );
            if mapped == libc::MAP_FAILED {
                return None;
            }
            let data = std::slice::from_raw_parts(
                (mapped as *const u8).add(offset),
                size,
            )
            .to_vec();
            libc::munmap(mapped, map_size);
            Some((data, offset, size))
        }
        _ => None,
    }
}

fn process_callback(stream: &Stream, user_data: &mut ListenerUserData) {
    let buffer = unsafe { stream.dequeue_raw_buffer() };
    if !buffer.is_null() {
        'outside: {
            let buffer = unsafe { (*buffer).buffer };
            if buffer.is_null() {
                break 'outside;
            }
            let _timestamp = unsafe { get_timestamp(buffer) };

            let n_datas = unsafe { (*buffer).n_datas };
            if n_datas < 1 {
                break 'outside;
            }
            let datas = unsafe { (*buffer).datas };
            if datas.is_null() {
                break 'outside;
            }

            let spa_data = unsafe { &*datas };

            let (frame_data, _data_offset, _data_len) = match unsafe { read_spa_data(spa_data) } {
                Some(result) => result,
                None => break 'outside,
            };

            let frame_size = user_data.format.size();

            let display_time = SystemTime::now();
            let width = frame_size.width as i32;
            let height = frame_size.height as i32;

            let video_frame = match user_data.format.format() {
                VideoFormat::RGBx => VideoFrame::RGBx(RGBxFrame {
                    display_time, width, height, data: frame_data,
                }),
                VideoFormat::RGB => VideoFrame::RGB(RGBFrame {
                    display_time, width, height, data: frame_data,
                }),
                VideoFormat::xBGR => VideoFrame::XBGR(XBGRFrame {
                    display_time, width, height, data: frame_data,
                }),
                VideoFormat::BGRx => VideoFrame::BGRx(BGRxFrame {
                    display_time, width, height, data: frame_data,
                }),
                // RGBA has the same 4-byte-per-pixel [R,G,B,A] layout as RGBx
                // [R,G,B,pad]. For screen capture the alpha is always 0xFF.
                // Hyprland commonly negotiates RGBA with PipeWire.
                VideoFormat::RGBA => VideoFrame::RGBx(RGBxFrame {
                    display_time, width, height, data: frame_data,
                }),
                other => {
                    eprintln!("scap: unsupported frame format {:?}, skipping", other);
                    return;
                }
            };
            try_send_frame(&user_data.tx, Frame::Video(video_frame));
        }
    } else {
        eprintln!("Out of buffers");
    }

    unsafe { stream.queue_raw_buffer(buffer) };
}

// TODO: Format negotiation
fn pipewire_capturer(
    options: Options,
    tx: mpsc::SyncSender<Frame>,
    ready_sender: &SyncSender<bool>,
    stream_id: u32,
) -> Result<(), LinCapError> {
    let mainloop = MainLoopBox::new(None)?;
    let context = ContextBox::new(mainloop.loop_(), None)?;
    let core = context.connect(None)?;

    let user_data = ListenerUserData {
        tx,
        format: Default::default(),
    };

    let mut props = PropertiesBox::new();
    props.insert(*pw::keys::MEDIA_TYPE, "Video");
    props.insert(*pw::keys::MEDIA_CATEGORY, "Capture");
    props.insert(*pw::keys::MEDIA_ROLE, "Screen");
    let stream = pw::stream::StreamBox::new(
        &core,
        "scap",
        props,
    )?;

    let _listener = stream
        .add_local_listener_with_user_data(user_data.clone())
        .state_changed(state_changed_callback)
        .param_changed(param_changed_callback)
        .process(process_callback)
        .register()?;

    let obj = pw::spa::pod::object!(
        pw::spa::utils::SpaTypes::ObjectParamFormat,
        pw::spa::param::ParamType::EnumFormat,
        pw::spa::pod::property!(FormatProperties::MediaType, Id, MediaType::Video),
        pw::spa::pod::property!(FormatProperties::MediaSubtype, Id, MediaSubtype::Raw),
        pw::spa::pod::property!(
            FormatProperties::VideoFormat,
            Choice,
            Enum,
            Id,
            pw::spa::param::video::VideoFormat::RGB,
            pw::spa::param::video::VideoFormat::RGBA,
            pw::spa::param::video::VideoFormat::RGBx,
            pw::spa::param::video::VideoFormat::BGRx,
        ),
        pw::spa::pod::property!(
            FormatProperties::VideoSize,
            Choice,
            Range,
            Rectangle,
            pw::spa::utils::Rectangle {
                // Default
                width: 128,
                height: 128,
            },
            pw::spa::utils::Rectangle {
                // Min
                width: 1,
                height: 1,
            },
            pw::spa::utils::Rectangle {
                // Max
                width: 4096,
                height: 4096,
            }
        ),
        pw::spa::pod::property!(
            FormatProperties::VideoMaxFramerate,
            Fraction,
            pw::spa::utils::Fraction {
                num: options.fps,
                denom: 1
            }
        ),
    );

    let metas_obj = pw::spa::pod::object!(
        SpaTypes::ObjectParamMeta,
        ParamType::Meta,
        Property::new(
            SPA_PARAM_META_type,
            pw::spa::pod::Value::Id(pw::spa::utils::Id(SPA_META_Header))
        ),
        Property::new(
            SPA_PARAM_META_size,
            pw::spa::pod::Value::Int(size_of::<pw::spa::sys::spa_meta_header>() as i32)
        ),
    );

    let values: Vec<u8> = pw::spa::pod::serialize::PodSerializer::serialize(
        std::io::Cursor::new(Vec::new()),
        &pw::spa::pod::Value::Object(obj),
    )?
    .0
    .into_inner();
    let metas_values: Vec<u8> = pw::spa::pod::serialize::PodSerializer::serialize(
        std::io::Cursor::new(Vec::new()),
        &pw::spa::pod::Value::Object(metas_obj),
    )?
    .0
    .into_inner();

    let mut params = [
        pw::spa::pod::Pod::from_bytes(&values).unwrap(),
        pw::spa::pod::Pod::from_bytes(&metas_values).unwrap(),
    ];

    // AUTOCONNECT only — no MAP_BUFFERS.  MAP_BUFFERS asks PipeWire to
    // mmap DMA-BUF into the consumer address space, but on NVIDIA the
    // resulting pointer is invalid (SIGSEGV).  Without MAP_BUFFERS,
    // DMA-BUF spa_data has data=null and fd set; read_spa_data() handles
    // this by mmap'ing the fd directly.
    stream.connect(
        Direction::Input,
        Some(stream_id),
        pw::stream::StreamFlags::AUTOCONNECT,
        &mut params,
    )?;

    ready_sender.send(true)?;

    while CAPTURER_STATE.load(std::sync::atomic::Ordering::Relaxed) == 0 {
        std::thread::sleep(Duration::from_millis(10));
    }

    let pw_loop = mainloop.loop_();

    // User has called Capturer::start() and we start the main loop
    while CAPTURER_STATE.load(std::sync::atomic::Ordering::Relaxed) == 1
        && /* If the stream state got changed to `Error`, we exit. TODO: tell user that we exited */
          !STREAM_STATE_CHANGED_TO_ERROR.load(std::sync::atomic::Ordering::Relaxed)
    {
        pw_loop.iterate(Duration::from_millis(100));
    }

    Ok(())
}

pub struct LinuxCapturer {
    capturer_join_handle: Option<JoinHandle<Result<(), LinCapError>>>,
    /// The D-Bus connection keeps the portal session alive.  Dropping it
    /// invalidates the PipeWire stream.
    connection: dbus::blocking::Connection,
    /// Portal session handle — closed on stop/drop to prevent orphaned
    /// sessions that cause compositor artefacts.
    session_handle: Option<dbus::Path<'static>>,
    /// Restore token from the portal for dialog-free reconnection.
    pub restore_token: Option<String>,
}

impl LinuxCapturer {
    pub fn new(options: &Options, tx: mpsc::SyncSender<Frame>) -> Result<Self, LinCapError> {
        let connection = dbus::blocking::Connection::new_session()
            .map_err(|e| LinCapError::new(format!("Failed to create dbus connection: {e}")))?;
        let result = ScreenCastPortal::new(&connection)
            .show_cursor(options.show_cursor)?
            .with_restore_token(options.restore_token.clone())
            .create_stream()?;
        let stream_id = result.stream.pw_node_id();
        let session_handle = result.session_handle;
        let restore_token = result.restore_token;

        let options = options.clone();
        let (ready_sender, ready_recv) = sync_channel(1);
        let capturer_join_handle = std::thread::spawn(move || {
            let res = pipewire_capturer(options, tx, &ready_sender, stream_id);
            if res.is_err() {
                ready_sender.send(false)?;
            }
            res
        });

        let ready = ready_recv
            .recv()
            .map_err(|e| LinCapError::new(format!("PipeWire capturer setup channel closed: {e}")))?;
        if !ready {
            return Err(LinCapError::new(
                "PipeWire capturer failed to initialize".to_string(),
            ));
        }

        Ok(Self {
            capturer_join_handle: Some(capturer_join_handle),
            connection,
            session_handle: Some(session_handle),
            restore_token,
        })
    }

    pub fn start_capture(&self) {
        CAPTURER_STATE.store(1, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn stop_capture(&mut self) {
        // Signal PipeWire thread to exit.
        CAPTURER_STATE.store(2, std::sync::atomic::Ordering::Relaxed);

        // Join with a timeout — the thread may be blocked in pw_loop.iterate().
        if let Some(handle) = self.capturer_join_handle.take() {
            // Give the PipeWire thread up to 2s to notice the state change
            // and exit its iterate() loop.
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            loop {
                if handle.is_finished() {
                    if let Err(e) = handle.join().expect("Failed to join capturer thread") {
                        eprintln!("Error occurred capturing: {e}");
                    }
                    break;
                }
                if std::time::Instant::now() >= deadline {
                    eprintln!("scap: PipeWire thread did not exit within 2s, detaching");
                    // Let the thread run to completion in the background.
                    // It will exit when the D-Bus connection is dropped
                    // (invalidating the PipeWire stream).
                    break;
                }
                std::thread::sleep(Duration::from_millis(50));
            }
        }

        // Close the portal session to prevent orphaned sessions that
        // cause compositor artefacts (e.g. Hyprland screen-share flicker).
        if let Some(ref session_handle) = self.session_handle.take() {
            let proxy = self.connection.with_proxy(
                "org.freedesktop.portal.Desktop",
                session_handle.clone(),
                Duration::from_secs(1),
            );
            let _ = proxy.method_call::<(), _, _, _>(
                "org.freedesktop.portal.Session",
                "Close",
                (),
            );
        }

        // Reset global statics so subsequent capturers in this process
        // don't inherit stale state.
        CAPTURER_STATE.store(0, std::sync::atomic::Ordering::Relaxed);
        STREAM_STATE_CHANGED_TO_ERROR.store(false, std::sync::atomic::Ordering::Relaxed);
    }
}

impl Drop for LinuxCapturer {
    fn drop(&mut self) {
        self.stop_capture();
    }
}

pub fn create_capturer(options: &Options, tx: mpsc::SyncSender<Frame>) -> Result<LinuxCapturer, LinCapError> {
    LinuxCapturer::new(options, tx)
}
