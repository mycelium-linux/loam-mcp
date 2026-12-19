//! Loam IPC provider Spore: image lifecycle WIT behind loam:plugin/ipc.
#![allow(unsafe_code)]

wit_bindgen::generate!({
    path: "wit",
    world: "provider",
    generate_all,
});

use loam::plugin::ipc;

struct Component;

fn forward(method: &str, request: String) -> Result<String, String> {
    let payload = if request.trim().is_empty() { "{}".to_string() } else { request };
    let reply = ipc::request(method, payload.as_bytes()).map_err(|error| match error {
        ipc::Error::Denied => "denied".to_string(),
        ipc::Error::Unavailable => "unavailable".to_string(),
        ipc::Error::Invalid => "invalid".to_string(),
        ipc::Error::Io => "io".to_string(),
    })?;
    String::from_utf8(reply).map_err(|_| "invalid".to_string())
}

impl exports::loam::ipc::loam::Guest for Component {
    fn images_list(request: String) -> Result<String, String> {
        forward("images-list", request)
    }
    fn image_plan(request: String) -> Result<String, String> {
        forward("image-plan", request)
    }
    fn image_start(request: String) -> Result<String, String> {
        forward("image-start", request)
    }
    fn image_stop(request: String) -> Result<String, String> {
        forward("image-stop", request)
    }
    fn image_attach(request: String) -> Result<String, String> {
        forward("image-attach", request)
    }
    fn image_read(request: String) -> Result<String, String> {
        forward("image-read", request)
    }
    fn image_edit(request: String) -> Result<String, String> {
        forward("image-edit", request)
    }
    fn image_eval(request: String) -> Result<String, String> {
        forward("image-eval", request)
    }
}

export!(Component);
