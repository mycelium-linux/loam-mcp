//! VFS capability Spore: exports vfs_* WIT functions over granted soil:vfs.
#![allow(unsafe_code)]

wit_bindgen::generate!({
    path: "wit",
    world: "provider",
    generate_all,
});

use serde_json::{json, Value};
use soil::vfs::vfs::{self, Entry, Error as ReadError, Kind, Hydration};
use soil::vfs_mut::vfs_mut::{self, Error as WriteError};

struct Component;

fn arg_str(args: &Value, key: &str) -> Option<String> {
    args.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

fn path(args: &Value) -> Result<String, String> {
    arg_str(args, "path")
        .or_else(|| arg_str(args, "parent"))
        .or_else(|| arg_str(args, "prefix"))
        .ok_or_else(|| "path is required".to_string())
}

fn read_error(error: ReadError) -> String {
    format!("{error:?}").to_ascii_lowercase().replace('_', "-")
}

fn write_error(error: WriteError) -> String {
    format!("{error:?}").to_ascii_lowercase().replace('_', "-")
}

fn entry_json(entry: Entry) -> Value {
    json!({
        "path": entry.path,
        "name": entry.name,
        "kind": match entry.kind { Kind::File => "file", Kind::Directory => "directory" },
        "size": entry.size,
        "content_id": entry.content_id,
        "media_type": entry.media_type,
        "version": entry.version,
        "hydration": match entry.hydration { Hydration::Present => "present", Hydration::Placeholder => "placeholder" },
        "pinned": entry.pinned,
        "updated_at_ms": entry.updated_at_ms,
        "mode": entry.mode,
        "child_count": entry.child_count,
    })
}

fn parse(request: &str) -> Result<Value, String> {
    serde_json::from_str(request).map_err(|error| format!("invalid request JSON: {error}"))
}

fn list(args: &Value) -> Result<Value, String> {
    let parent = arg_str(args, "parent")
        .or_else(|| arg_str(args, "path"))
        .unwrap_or_default();
    let offset = args.get("offset").and_then(Value::as_i64).unwrap_or(0).max(0) as u64;
    let limit = args.get("limit").and_then(Value::as_i64).unwrap_or(100).clamp(1, 500) as u32;
    let page = vfs::ls(&parent, offset, limit).map_err(read_error)?;
    let entries: Vec<Value> = page.entries.into_iter().map(entry_json).collect();
    Ok(json!({"parent": parent, "entries": entries, "next": page.next}))
}

fn stat(args: &Value) -> Result<Value, String> {
    let path = path(args)?;
    let entry = vfs::stat(&path).map_err(read_error)?;
    Ok(entry_json(entry))
}

fn read(args: &Value) -> Result<Value, String> {
    let path = path(args)?;
    let offset = args.get("offset").and_then(Value::as_i64).unwrap_or(0).max(0) as u64;
    let length = args
        .get("length")
        .or_else(|| args.get("limit"))
        .and_then(Value::as_i64)
        .unwrap_or(4096)
        .clamp(1, 1_048_576) as u32;
    let chunk = vfs::read(&path, offset, length).map_err(read_error)?;
    let text = std::str::from_utf8(&chunk.data).ok().map(str::to_string);
    Ok(json!({
        "path": path,
        "offset": chunk.offset,
        "eof": chunk.eof,
        "content_id": chunk.content_id,
        "length": chunk.data.len(),
        "text": text,
        "bytes": chunk.data,
    }))
}

fn write(args: &Value) -> Result<Value, String> {
    let path = path(args)?;
    let data = if let Some(text) = args.get("content").and_then(Value::as_str) {
        text.as_bytes().to_vec()
    } else if let Some(text) = args.get("text").and_then(Value::as_str) {
        text.as_bytes().to_vec()
    } else if let Some(items) = args.get("bytes").and_then(Value::as_array) {
        items
            .iter()
            .filter_map(Value::as_u64)
            .map(|value| value as u8)
            .collect()
    } else {
        return Err("content or bytes is required".into());
    };
    let media_type = arg_str(args, "media_type").unwrap_or_else(|| "text/plain".into());
    let mode = args.get("mode").and_then(Value::as_u64).map(|value| value as u32);
    let result = vfs_mut::write(&path, &data, &media_type, None, mode).map_err(write_error)?;
    Ok(json!({
        "path": result.path,
        "version": result.version,
        "content_id": result.content_id,
        "size": result.size,
        "mode": result.mode,
    }))
}

fn mkdir(args: &Value) -> Result<Value, String> {
    let path = path(args)?;
    vfs_mut::mkdir(&path).map_err(write_error)?;
    Ok(json!({"path": path, "ok": true}))
}

impl exports::vfs::vfs::vfs::Guest for Component {
    fn vfs_list(request: String) -> Result<String, String> {
        let value = list(&parse(&request)?)?;
        serde_json::to_string(&value).map_err(|error| error.to_string())
    }
    fn vfs_stat(request: String) -> Result<String, String> {
        let value = stat(&parse(&request)?)?;
        serde_json::to_string(&value).map_err(|error| error.to_string())
    }
    fn vfs_read(request: String) -> Result<String, String> {
        let value = read(&parse(&request)?)?;
        serde_json::to_string(&value).map_err(|error| error.to_string())
    }
    fn vfs_write(request: String) -> Result<String, String> {
        let value = write(&parse(&request)?)?;
        serde_json::to_string(&value).map_err(|error| error.to_string())
    }
    fn vfs_mkdir(request: String) -> Result<String, String> {
        let value = mkdir(&parse(&request)?)?;
        serde_json::to_string(&value).map_err(|error| error.to_string())
    }
}

export!(Component);
