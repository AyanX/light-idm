use std::{fs::File, io, os::fd::BorrowedFd, sync::OnceLock};

use filetransfer_core::http_download::{
    self, Certificate, Client, Command, Error, Progress, Request,
};
use jni::{
    JNIEnv,
    objects::{JByteArray, JClass, JObject, JObjectArray, JString, JValue},
    sys::{jint, jlong},
};
use thiserror::Error;
use tokio::runtime::{Builder, Runtime};

static RUNTIME: OnceLock<io::Result<Runtime>> = OnceLock::new();
static CLIENT: OnceLock<Client> = OnceLock::new();

#[derive(Debug, Error)]
enum BridgeError {
    #[error("native download bridge could not access Android")]
    Java(#[from] jni::errors::Error),
    #[error("native download engine is unavailable")]
    Unavailable,
    #[error("invalid download bridge arguments")]
    Arguments,
    #[error(transparent)]
    Storage(#[from] io::Error),
    #[error(transparent)]
    Download(#[from] Error),
}

type Result<T> = std::result::Result<T, BridgeError>;

fn report<T>(env: &mut JNIEnv<'_>, result: Result<T>, fallback: T) -> T {
    match result {
        Ok(value) => value,
        Err(error) => {
            if !env.exception_check().unwrap_or(true) {
                let _ = env.throw_new("java/io/IOException", error.to_string());
            }
            fallback
        }
    }
}

fn runtime() -> Result<&'static Runtime> {
    RUNTIME
        .get_or_init(|| Builder::new_multi_thread().enable_all().build())
        .as_ref()
        .map_err(|_| BridgeError::Unavailable)
}

fn request_headers(
    env: &mut JNIEnv<'_>,
    input: &JObjectArray<'_>,
) -> Result<Vec<(String, String)>> {
    let count = env.get_array_length(input)?;
    if count % 2 != 0 {
        return Err(BridgeError::Arguments);
    }
    let mut result = Vec::with_capacity(count as usize / 2);
    for index in (0..count).step_by(2) {
        let name = env.get_object_array_element(input, index)?;
        let name = env.auto_local(JString::from(name));
        let value = env.get_object_array_element(input, index + 1)?;
        let value = env.auto_local(JString::from(value));
        result.push((
            env.get_string(&name)?.into(),
            env.get_string(&value)?.into(),
        ));
    }
    Ok(result)
}

fn progress(env: &mut JNIEnv<'_>, listener: &JObject<'_>, progress: Progress) -> Result<Command> {
    let downloaded = jlong::try_from(progress.downloaded).map_err(|_| BridgeError::Arguments)?;
    let total = progress
        .total
        .and_then(|total| jlong::try_from(total).ok())
        .unwrap_or(-1);
    let value = env
        .call_method(
            listener,
            "update",
            "(JJ)J",
            &[JValue::Long(downloaded), JValue::Long(total)],
        )?
        .j()?;
    Ok(match value {
        -2 => Command::Cancel,
        -1 => Command::Pause,
        rate => Command::Continue {
            bytes_per_second: rate.max(0) as u64,
        },
    })
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_idm_internet_download_manager_engine_NativeDownload_configureTrust(
    mut env: JNIEnv<'_>,
    _class: JClass<'_>,
    roots: JObjectArray<'_>,
) {
    let result = (|| {
        let count = env.get_array_length(&roots)?;
        if count == 0 {
            return Err(BridgeError::Arguments);
        }
        let mut certificates = Vec::with_capacity(count as usize);
        for index in 0..count {
            let root = env.get_object_array_element(&roots, index)?;
            let root = env.auto_local(JByteArray::from(root));
            let encoded = env.convert_byte_array(&*root)?;
            certificates.push(Certificate::from_der(&encoded).map_err(Error::from)?);
        }
        #[cfg(feature = "http3")]
        let _runtime_guard = runtime()?.enter();
        let _ = CLIENT.set(http_download::client(certificates)?);
        Ok(())
    })();
    report(&mut env, result, ());
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_idm_internet_download_manager_engine_NativeDownload_download(
    mut env: JNIEnv<'_>,
    class: JClass<'_>,
    fd: jint,
    url: JString<'_>,
    headers: JObjectArray<'_>,
    checkpoint: JString<'_>,
    parts: jint,
    listener: JObject<'_>,
) -> jlong {
    let result = (|| {
        if fd < 0 || parts < 0 || listener.is_null() {
            return Err(BridgeError::Arguments);
        }
        // Java retains this descriptor until the call returns. The job owns a duplicate.
        let file = File::from(unsafe { BorrowedFd::borrow_raw(fd) }.try_clone_to_owned()?);
        let url: String = env.get_string(&url)?.into();
        let checkpoint: String = env.get_string(&checkpoint)?.into();
        let request = Request {
            url,
            headers: request_headers(&mut env, &headers)?,
            parts: parts as usize,
            checkpoint: checkpoint.into(),
        };
        let client = CLIENT.get().ok_or(BridgeError::Unavailable)?.clone();
        let mut callback_error = None;
        let mut last_mode = http_download::TransferMode::Probing;
        let result = runtime()?.block_on(http_download::download(client, request, file, |value| {
            if callback_error.is_some() {
                return Command::Pause;
            }
            let command = (|| {
                if value.mode != last_mode {
                    use http_download::TransferMode;
                    last_mode = value.mode;
                    let (ranged, quic, streams) = match value.mode {
                        TransferMode::Ranges(count) => (true, false, i32::from(count)),
                        TransferMode::Sequential => (false, false, 1),
                        TransferMode::Quic => (false, true, 1),
                        TransferMode::Probing => (false, false, 0),
                    };
                    if cfg!(target_os = "android") {
                        env.call_static_method(
                            &class,
                            "traceTransfer",
                            "(ZZI)V",
                            &[
                                JValue::Bool(ranged.into()),
                                JValue::Bool(quic.into()),
                                JValue::Int(streams),
                            ],
                        )?;
                    }
                }
                progress(&mut env, &listener, value)
            })();
            match command {
                Ok(command) => command,
                Err(error) => {
                    callback_error = Some(error);
                    Command::Pause
                }
            }
        }));
        if let Some(error) = callback_error {
            return Err(error);
        }
        match result {
            Ok(length) => jlong::try_from(length).map_err(|_| BridgeError::Arguments),
            Err(Error::Stopped) => Ok(-1),
            Err(error) => Err(error.into()),
        }
    })();
    report(&mut env, result, -1)
}
