//! Local Unix socket bridge for sending native WhatsApp sound stickers.
//!
//! Started only by the single-instance owner (`App::set_remote_control`), so
//! unit tests and demo sessions never touch the live user socket.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::backend::Command;

const SOCKET_NAME: &str = "sticker.sock";
const MAX_FRAME_BYTES: usize = 16 * 1024;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const REPLY_WAIT_TIMEOUT: Duration = Duration::from_secs(90);
const CLIENT_READ_TIMEOUT: Duration = Duration::from_secs(95);
const MAX_IN_FLIGHT_REQUESTS: usize = 8;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct StickerBridgeRequest {
    pub chat: String,
    pub webp_path: PathBuf,
    pub audio_path: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seconds: Option<u32>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct StickerSentInfo {
    pub chat_id: String,
    pub message_id: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct StickerBridgeResponse {
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chat_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl StickerBridgeResponse {
    pub fn success(info: StickerSentInfo) -> Self {
        Self {
            ok: true,
            chat_id: Some(info.chat_id),
            message_id: Some(info.message_id),
            error: None,
        }
    }

    pub fn failure(message: impl Into<String>) -> Self {
        Self {
            ok: false,
            chat_id: None,
            message_id: None,
            error: Some(message.into()),
        }
    }
}

pub type SoundStickerReply = std::sync::mpsc::SyncSender<Result<StickerSentInfo, String>>;

pub fn socket_path(runtime_dir: &Path) -> PathBuf {
    runtime_dir.join(SOCKET_NAME)
}

#[cfg(unix)]
pub fn start(runtime_dir: &Path, target: Arc<Mutex<mpsc::UnboundedSender<Command>>>) {
    use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
    use std::os::unix::net::UnixListener;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let _ = std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(runtime_dir);
    if let Err(error) =
        std::fs::set_permissions(runtime_dir, std::fs::Permissions::from_mode(0o700))
    {
        log::warn!(
            "sticker bridge: refusing to start; could not secure {}: {error}",
            runtime_dir.display()
        );
        return;
    }
    let Ok(dir_meta) = std::fs::symlink_metadata(runtime_dir) else {
        log::warn!("sticker bridge: could not stat {}", runtime_dir.display());
        return;
    };
    let euid = unsafe { libc::geteuid() };
    if !dir_meta.is_dir() || dir_meta.uid() != euid || (dir_meta.permissions().mode() & 0o077) != 0
    {
        log::warn!(
            "sticker bridge: refusing to bind inside unsafe runtime directory {}",
            runtime_dir.display()
        );
        return;
    }

    let path = socket_path(runtime_dir);
    let _ = std::fs::remove_file(&path);

    let listener = match UnixListener::bind(&path) {
        Ok(listener) => listener,
        Err(error) => {
            log::warn!("sticker bridge: could not bind {}: {error}", path.display());
            return;
        }
    };
    if let Err(error) = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)) {
        log::warn!(
            "sticker bridge: aborting; could not set 0600 permissions on {}: {error}",
            path.display()
        );
        drop(listener);
        let _ = std::fs::remove_file(&path);
        return;
    }

    let in_flight = Arc::new(AtomicUsize::new(0));
    let _ = std::thread::Builder::new()
        .name("zapfast-sticker-bridge".to_owned())
        .spawn(move || {
            for accepted in listener.incoming() {
                let mut stream = match accepted {
                    Ok(stream) => stream,
                    Err(error) => {
                        log::warn!("sticker bridge: accept failed: {error}");
                        break;
                    }
                };
                let prev = in_flight.fetch_add(1, Ordering::AcqRel);
                if prev >= MAX_IN_FLIGHT_REQUESTS {
                    in_flight.fetch_sub(1, Ordering::AcqRel);
                    let _ = write_response(
                        &mut stream,
                        &StickerBridgeResponse::failure("Too many concurrent sticker requests"),
                    );
                    continue;
                }
                let target = Arc::clone(&target);
                let counter = Arc::clone(&in_flight);
                if std::thread::Builder::new()
                    .name("zapfast-sticker-req".to_owned())
                    .spawn(move || {
                        struct Release(Arc<AtomicUsize>);
                        impl Drop for Release {
                            fn drop(&mut self) {
                                self.0.fetch_sub(1, Ordering::AcqRel);
                            }
                        }
                        let _guard = Release(counter);
                        handle_connection(stream, &target);
                    })
                    .is_err()
                {
                    in_flight.fetch_sub(1, Ordering::AcqRel);
                }
            }
        });
}

#[cfg(not(unix))]
pub fn start(_runtime_dir: &Path, _target: Arc<Mutex<mpsc::UnboundedSender<Command>>>) {}

#[cfg(unix)]
fn handle_connection(
    mut stream: std::os::unix::net::UnixStream,
    target: &Arc<Mutex<mpsc::UnboundedSender<Command>>>,
) {
    use std::io::{BufRead, BufReader, Read};

    let _ = stream.set_read_timeout(Some(REQUEST_TIMEOUT));
    let _ = stream.set_write_timeout(Some(REQUEST_TIMEOUT));

    let reader_stream = match stream.try_clone() {
        Ok(cloned) => cloned,
        Err(error) => {
            let _ = write_response(
                &mut stream,
                &StickerBridgeResponse::failure(error.to_string()),
            );
            return;
        }
    };

    let mut line = String::new();
    let mut reader = BufReader::new(reader_stream.take((MAX_FRAME_BYTES + 1) as u64));
    match reader.read_line(&mut line) {
        Ok(0) => return,
        Ok(n) if n > MAX_FRAME_BYTES => {
            let _ = write_response(
                &mut stream,
                &StickerBridgeResponse::failure("Request frame exceeds size limit"),
            );
            return;
        }
        Ok(_) => {}
        Err(error) => {
            let _ = write_response(
                &mut stream,
                &StickerBridgeResponse::failure(format!("Failed reading request: {error}")),
            );
            return;
        }
    }

    let req: StickerBridgeRequest = match serde_json::from_str(line.trim()) {
        Ok(parsed) => parsed,
        Err(error) => {
            let _ = write_response(
                &mut stream,
                &StickerBridgeResponse::failure(format!("Invalid request JSON: {error}")),
            );
            return;
        }
    };

    let chat = req.chat.trim().to_owned();
    if chat.is_empty() {
        let _ = write_response(
            &mut stream,
            &StickerBridgeResponse::failure("Target chat cannot be empty"),
        );
        return;
    }
    if !req.webp_path.is_absolute() || !req.audio_path.is_absolute() {
        let _ = write_response(
            &mut stream,
            &StickerBridgeResponse::failure("webp_path and audio_path must be absolute paths"),
        );
        return;
    }
    if !std::fs::metadata(&req.webp_path).is_ok_and(|m| m.is_file()) {
        let _ = write_response(
            &mut stream,
            &StickerBridgeResponse::failure("webp_path is not a readable regular file"),
        );
        return;
    }
    if !std::fs::metadata(&req.audio_path).is_ok_and(|m| m.is_file()) {
        let _ = write_response(
            &mut stream,
            &StickerBridgeResponse::failure("audio_path is not a readable regular file"),
        );
        return;
    }

    let (reply_tx, reply_rx) = std::sync::mpsc::sync_channel(1);
    let sender = target.lock().unwrap_or_else(|p| p.into_inner()).clone();
    if sender
        .send(Command::SendSoundSticker {
            chat,
            webp_path: req.webp_path,
            audio_path: req.audio_path,
            seconds: req.seconds,
            reply: reply_tx,
        })
        .is_err()
    {
        let _ = write_response(
            &mut stream,
            &StickerBridgeResponse::failure("ZapFast backend worker is unavailable"),
        );
        return;
    }

    let response = match reply_rx.recv_timeout(REPLY_WAIT_TIMEOUT) {
        Ok(Ok(info)) => StickerBridgeResponse::success(info),
        Ok(Err(error)) => StickerBridgeResponse::failure(error),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
            StickerBridgeResponse::failure("Timed out waiting for WhatsApp delivery")
        }
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
            StickerBridgeResponse::failure("Sticker send task terminated unexpectedly")
        }
    };
    let _ = write_response(&mut stream, &response);
}

#[cfg(unix)]
fn write_response(
    stream: &mut std::os::unix::net::UnixStream,
    response: &StickerBridgeResponse,
) -> std::io::Result<()> {
    use std::io::Write;
    let mut payload = serde_json::to_vec(response)
        .unwrap_or_else(|_| b"{\"ok\":false,\"error\":\"response serialization error\"}".to_vec());
    payload.push(b'\n');
    stream.write_all(&payload)?;
    stream.flush()
}

#[cfg(unix)]
pub fn send_request(
    runtime_dir: &Path,
    req: &StickerBridgeRequest,
) -> Result<StickerSentInfo, String> {
    use std::io::{BufRead, BufReader, Read, Write};
    use std::os::unix::net::UnixStream;

    let chat = req.chat.trim();
    if chat.is_empty() {
        return Err("Target chat cannot be empty".to_owned());
    }
    let webp_path = std::fs::canonicalize(&req.webp_path).map_err(|error| {
        format!(
            "Cannot resolve WebP path {}: {error}",
            req.webp_path.display()
        )
    })?;
    if !std::fs::metadata(&webp_path).is_ok_and(|m| m.is_file()) {
        return Err(format!(
            "WebP path is not a regular file: {}",
            webp_path.display()
        ));
    }
    let audio_path = std::fs::canonicalize(&req.audio_path).map_err(|error| {
        format!(
            "Cannot resolve audio path {}: {error}",
            req.audio_path.display()
        )
    })?;
    if !std::fs::metadata(&audio_path).is_ok_and(|m| m.is_file()) {
        return Err(format!(
            "Audio path is not a regular file: {}",
            audio_path.display()
        ));
    }

    let resolved = StickerBridgeRequest {
        chat: chat.to_owned(),
        webp_path,
        audio_path,
        seconds: req.seconds,
    };

    let sock_path = socket_path(runtime_dir);
    let mut stream = UnixStream::connect(&sock_path).map_err(|error| match error.kind() {
        std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused => {
            format!(
                "ZapFast is not running or sticker bridge is unavailable ({})",
                sock_path.display()
            )
        }
        _ => format!("Could not connect to {}: {error}", sock_path.display()),
    })?;

    stream
        .set_write_timeout(Some(REQUEST_TIMEOUT))
        .map_err(|error| error.to_string())?;
    stream
        .set_read_timeout(Some(CLIENT_READ_TIMEOUT))
        .map_err(|error| error.to_string())?;

    let mut frame = serde_json::to_vec(&resolved).map_err(|error| error.to_string())?;
    frame.push(b'\n');
    if frame.len() > MAX_FRAME_BYTES {
        return Err("Sticker bridge request exceeds frame limit".to_owned());
    }
    stream
        .write_all(&frame)
        .map_err(|error| error.to_string())?;
    stream.flush().map_err(|error| error.to_string())?;

    let mut line = String::new();
    let mut reader = BufReader::new(stream.take((MAX_FRAME_BYTES + 1) as u64));
    let read_bytes = reader
        .read_line(&mut line)
        .map_err(|error| format!("Error waiting for ZapFast sticker reply: {error}"))?;
    if read_bytes == 0 {
        return Err("ZapFast closed sticker bridge socket without replying".to_owned());
    }
    if read_bytes > MAX_FRAME_BYTES {
        return Err("ZapFast sticker bridge reply exceeded frame limit".to_owned());
    }

    let parsed: StickerBridgeResponse = serde_json::from_str(line.trim())
        .map_err(|error| format!("Malformed reply from ZapFast: {error}"))?;
    if parsed.ok {
        Ok(StickerSentInfo {
            chat_id: parsed.chat_id.unwrap_or(resolved.chat),
            message_id: parsed.message_id.unwrap_or_else(|| "ok".to_owned()),
        })
    } else {
        Err(parsed
            .error
            .unwrap_or_else(|| "Unknown ZapFast sticker send error".to_owned()))
    }
}

#[cfg(not(unix))]
pub fn send_request(
    _runtime_dir: &Path,
    _req: &StickerBridgeRequest,
) -> Result<StickerSentInfo, String> {
    Err("Sound sticker CLI bridge is only supported on Unix platforms".to_owned())
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn roundtrip_delivers_command_and_returns_sent_info() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = dir.path().join("run");
        let webp = dir.path().join("s.webp");
        let ogg = dir.path().join("a.ogg");
        std::fs::write(&webp, b"RIFF0000WEBP").unwrap();
        std::fs::write(&ogg, b"OggS0000").unwrap();

        let (tx, mut rx) = mpsc::unbounded_channel();
        start(&runtime, Arc::new(Mutex::new(tx)));

        let mode = std::fs::metadata(socket_path(&runtime))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);

        let handle = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                if let Some(Command::SendSoundSticker {
                    chat,
                    webp_path,
                    audio_path,
                    seconds,
                    reply,
                }) = rx.recv().await
                {
                    assert_eq!(chat, "py");
                    assert!(webp_path.is_file());
                    assert!(audio_path.is_file());
                    assert_eq!(seconds, Some(4));
                    reply
                        .send(Ok(StickerSentInfo {
                            chat_id: "120363000000000000@g.us".to_owned(),
                            message_id: "3EB0SOUND1".to_owned(),
                        }))
                        .unwrap();
                } else {
                    panic!("expected SendSoundSticker");
                }
            });
        });

        let sent = send_request(
            &runtime,
            &StickerBridgeRequest {
                chat: "py".to_owned(),
                webp_path: webp,
                audio_path: ogg,
                seconds: Some(4),
            },
        )
        .expect("roundtrip succeeds");
        assert_eq!(sent.chat_id, "120363000000000000@g.us");
        assert_eq!(sent.message_id, "3EB0SOUND1");
        handle.join().unwrap();
    }

    #[test]
    fn propagates_worker_error_and_missing_files() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = dir.path().join("run");
        let missing = send_request(
            &runtime,
            &StickerBridgeRequest {
                chat: "py".to_owned(),
                webp_path: dir.path().join("missing.webp"),
                audio_path: dir.path().join("missing.ogg"),
                seconds: None,
            },
        );
        assert!(missing.is_err());

        let webp = dir.path().join("s.webp");
        let ogg = dir.path().join("a.ogg");
        std::fs::write(&webp, b"RIFF0000WEBP").unwrap();
        std::fs::write(&ogg, b"OggS0000").unwrap();

        let (tx, mut rx) = mpsc::unbounded_channel();
        start(&runtime, Arc::new(Mutex::new(tx)));

        let handle = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                if let Some(Command::SendSoundSticker { reply, .. }) = rx.recv().await {
                    reply
                        .send(Err("No chat found with exact name 'nope'".to_owned()))
                        .unwrap();
                }
            });
        });

        let err = send_request(
            &runtime,
            &StickerBridgeRequest {
                chat: "nope".to_owned(),
                webp_path: webp,
                audio_path: ogg,
                seconds: None,
            },
        )
        .unwrap_err();
        assert!(err.contains("No chat found"));
        handle.join().unwrap();
    }
}
