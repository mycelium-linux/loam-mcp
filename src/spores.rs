//! Automatic WIT -> MCP projection for installed Spores.
//!
//! Every installed Spore component embeds its exported WIT. This module scans
//! installed package roots without a restart, decodes each component's world,
//! and derives MCP tools from the exported interfaces. The WIT export is the
//! contract: there is no parallel manifest and callers never reach a sidecar
//! directly. Calls go through `loam-provider-call`, which instantiates the
//! provider under Loam's normal host grants and gives it its declared sidecar
//! through `loam:plugin/ipc`.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use serde_json::{json, Value};
use wit_parser::{Resolve, Type, TypeDefKind, WorldItem, WorldKey};

#[derive(Debug, Clone)]
pub struct InstalledTool {
    pub name: String,
    pub description: String,
    pub input_schema: Value,
    pub interface: String,
    pub function: String,
    pub spore_id: String,
    pub package: String,
    pub effect: String,
    pub scope: String,
    pub consent: Value,
    pub needs_records: bool,
    pub needs_vfs: bool,
}

#[derive(Debug, Clone, Default)]
pub struct InstalledCatalog {
    pub scanned_at: Option<Instant>,
    pub tools: BTreeMap<String, InstalledTool>,
    pub order: Vec<String>,
    pub errors: Vec<String>,
    pub packages: Vec<String>,
}

pub struct InstalledRoots {
    pub roots: Vec<PathBuf>,
    pub cache: Duration,
}

impl InstalledCatalog {
    pub fn tool(&self, name: &str) -> Option<&InstalledTool> {
        self.tools.get(name)
    }

    pub fn tools(&self) -> impl Iterator<Item = &InstalledTool> {
        self.order.iter().filter_map(|name| self.tools.get(name))
    }

    pub fn is_stale(&self, cache: Duration) -> bool {
        self.scanned_at
            .map(|at| at.elapsed() >= cache)
            .unwrap_or(true)
    }
}

/// Scan every root and return the current catalog. A broken package is
/// reported in `errors` and never hides healthy providers.
pub fn scan(roots: &[PathBuf]) -> InstalledCatalog {
    let mut catalog = InstalledCatalog {
        scanned_at: Some(Instant::now()),
        ..InstalledCatalog::default()
    };
    for root in roots {
        let entries = match fs::read_dir(root) {
            Ok(entries) => entries,
            Err(error) => {
                catalog
                    .errors
                    .push(format!("read {}: {error}", root.display()));
                continue;
            }
        };
        let mut packages: Vec<PathBuf> = entries
            .filter_map(|entry| entry.ok().map(|entry| entry.path()))
            .filter(|path| {
                path.file_name()
                    .and_then(|name| name.to_str())
                    .map(|name| !name.starts_with('.'))
                    .unwrap_or(false)
            })
            .filter(|path| path.is_dir())
            .collect();
        packages.sort();
        for package in packages {
            match project_package(&package) {
                Ok((spore_id, tools)) => {
                    if tools.is_empty() {
                        continue;
                    }
                    catalog.packages.push(spore_id.clone());
                    for tool in tools {
                        if catalog.tools.contains_key(&tool.name) {
                            // First root / lexicographically first provider wins.
                            continue;
                        }
                        catalog.order.push(tool.name.clone());
                        catalog.tools.insert(tool.name.clone(), tool);
                    }
                }
                Err(error) => {
                    // Ordinary command/image Spores that do not export plugin
                    // interfaces are silently skipped; only a broken plugin is
                    // worth recording.
                    let message = format!("{}: {error:#}", package.display());
                    if message.contains("plugin") || message.contains("WIT") {
                        catalog.errors.push(message);
                    }
                }
            }
        }
    }
    catalog
}

fn project_package(package: &Path) -> Result<(String, Vec<InstalledTool>)> {
    let manifest_path = package.join("spore.toml");
    if !manifest_path.is_file() {
        return Ok((package.display().to_string(), Vec::new()));
    }
    let manifest = fs::read_to_string(&manifest_path)
        .with_context(|| format!("read {}", manifest_path.display()))?;
    let spore_id = toml_string(&manifest, "id")
        .or_else(|| toml_string(&manifest, "name"))
        .unwrap_or_else(|| package.display().to_string());
    let module = toml_string(&manifest, "path").unwrap_or_else(|| "module.wasm".into());
    let module_path = package.join(&module);
    let bytes = match fs::read(&module_path) {
        Ok(bytes) => bytes,
        Err(error) => {
            return Err(anyhow::anyhow!(
                "read plugin module {}: {error}",
                module_path.display()
            ))
        }
    };
    if bytes.len() < 8 || &bytes[..4] != b"\0asm" || bytes[4] != 0x0d || bytes[5] != 0x00 {
        return Ok((spore_id, Vec::new()));
    }
    let (resolve, world) = match wit_component::decode(&bytes) {
        Ok(wit_component::DecodedWasm::Component(resolve, world)) => (resolve, world),
        Ok(wit_component::DecodedWasm::WitPackage(..)) => {
            return Err(anyhow::anyhow!("WIT package is not a component"));
        }
        Err(error) => return Err(anyhow::anyhow!("decode component WIT: {error}")),
    };
    let mut imports = BTreeSet::new();
    for key in resolve.worlds[world].imports.keys() {
        imports.insert(resolve.name_world_key(key));
    }
    let needs_records = imports.iter().any(|name| name.starts_with("soil:records"));
    let needs_vfs = imports
        .iter()
        .any(|name| name.starts_with("soil:vfs") || name.starts_with("soil:index"));
    let mut tools = Vec::new();
    for (key, item) in &resolve.worlds[world].exports {
        let WorldItem::Interface { id, .. } = item else {
            continue;
        };
        let interface = &resolve.interfaces[*id];
        let canonical = resolve.name_world_key(key);
        if canonical.starts_with("wasi:") || canonical.starts_with("loam:plugin/ipc") {
            continue;
        }
        let short_iface = interface
            .name
            .clone()
            .or_else(|| match key {
                WorldKey::Name(name) => Some(name.clone()),
                WorldKey::Interface(_) => None,
            })
            .unwrap_or_else(|| canonical.clone());
        let short_iface = short_iface
            .split('/')
            .next_back()
            .unwrap_or(&short_iface)
            .to_string();
        for function in interface.functions.values() {
            match project_function(
                &resolve,
                &spore_id,
                &package.display().to_string(),
                &canonical,
                &short_iface,
                function,
                needs_records,
                needs_vfs,
            ) {
                Ok(Some(tool)) => tools.push(tool),
                Ok(None) => {}
                Err(error) => {
                    // One unsupported signature must not hide the rest of the
                    // provider's interface.
                    let _ = error;
                }
            }
        }
    }
    Ok((spore_id, tools))
}

/// Extract a TOML string for one of the keys we need without adding a TOML
/// dependency to the gateway. Installed manifests are produced by `loam pack`
/// and use one `key = "value"` per line.
fn toml_string(text: &str, key: &str) -> Option<String> {
    for line in text.lines() {
        let line = line.trim();
        if line.starts_with('#') {
            continue;
        }
        let Some((name, value)) = line.split_once('=') else {
            continue;
        };
        if name.trim() == key {
            let value = value.trim();
            if let Some(value) = value.strip_prefix('"').and_then(|value| value.strip_suffix('"')) {
                return Some(value.replace("\\\"", "\"").replace("\\\\", "\\"));
            }
        }
    }
    None
}

fn docs_meta(docs: &str) -> (String, BTreeMap<String, String>) {
    let mut description = String::new();
    let mut meta = BTreeMap::new();
    for line in docs.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("@mcp.") {
            if let Some((key, value)) = rest.split_once(' ') {
                meta.insert(key.trim().to_string(), value.trim().to_string());
            }
        } else if !trimmed.is_empty() {
            if !description.is_empty() {
                description.push('\n');
            }
            description.push_str(trimmed);
        }
    }
    (description, meta)
}

fn snake(text: &str) -> String {
    text.chars()
        .map(|ch| if ch == '-' || ch == '/' || ch == ':' { '_' } else { ch })
        .collect()
}

fn infer_effect(function: &str) -> &'static str {
    let lower = function.to_ascii_lowercase();
    let tokens: Vec<&str> = lower.split(['_', '-', '/']).collect();
    for token in &tokens {
        if matches!(
            *token,
            "create"
                | "update"
                | "delete"
                | "remove"
                | "edit"
                | "write"
                | "upload"
                | "mkdir"
                | "move"
                | "claim"
                | "touch"
                | "release"
                | "close"
                | "bulk"
                | "propose"
                | "dependency"
                | "exec"
                | "run"
                | "start"
                | "stop"
                | "attach"
                | "commit"
                | "push"
                | "open"
                | "select"
                | "invoke"
                | "send"
                | "interrupt"
                | "dispatch"
        ) {
            return "write";
        }
    }
    if lower.contains("close") {
        return "sensitive";
    }
    "read"
}

fn infer_scope(effect: &str, tool: &str, function: &str) -> String {
    if tool == "tasks_close" || function.contains("close") {
        return "mcp:tasks:sensitive".into();
    }
    if tool.starts_with("tasks_") && effect != "read" {
        return "mcp:tasks:write".into();
    }
    if tool.starts_with("agents_") && effect != "read" {
        return "mcp:dispatch".into();
    }
    if effect == "read" {
        "mcp:read".into()
    } else {
        "mcp:write".into()
    }
}

fn schema_for_type(resolve: &Resolve, ty: Type) -> Value {
    match ty {
        Type::Bool => json!({"type": "boolean"}),
        Type::S8 | Type::U8 | Type::S16 | Type::U16 | Type::S32 | Type::U32 | Type::S64
        | Type::U64 => json!({"type": "integer"}),
        Type::F32 | Type::F64 => json!({"type": "number"}),
        Type::Char | Type::String => json!({"type": "string"}),
        Type::Id(id) => match &resolve.types[id].kind {
            TypeDefKind::List(inner) => {
                json!({"type": "array", "items": schema_for_type(resolve, *inner)})
            }
            TypeDefKind::Option(inner) => {
                json!({"anyOf": [schema_for_type(resolve, *inner), {"type": "null"}]})
            }
            TypeDefKind::Result(result) => {
                let mut properties = serde_json::Map::new();
                if let Some(ok) = result.ok {
                    properties.insert("ok".into(), schema_for_type(resolve, ok));
                }
                if let Some(err) = result.err {
                    properties.insert("err".into(), schema_for_type(resolve, err));
                }
                json!({"type": "object", "properties": properties})
            }
            TypeDefKind::Record(record) => {
                let mut properties = serde_json::Map::new();
                let mut required = Vec::new();
                for field in &record.fields {
                    properties.insert(
                        field.name.clone(),
                        schema_for_type(resolve, field.ty),
                    );
                    if !matches!(
                        field.ty,
                        Type::Id(id)
                            if matches!(resolve.types[id].kind, TypeDefKind::Option(_))
                    ) {
                        required.push(json!(field.name));
                    }
                }
                let mut schema = json!({
                    "type": "object",
                    "properties": properties,
                    "additionalProperties": false
                });
                if !required.is_empty() {
                    schema["required"] = json!(required);
                }
                schema
            }
            TypeDefKind::Tuple(tuple) => json!({
                "type": "array",
                "prefixItems": tuple.types.iter().map(|ty| schema_for_type(resolve, *ty)).collect::<Vec<_>>()
            }),
            TypeDefKind::Enum(en) => json!({
                "type": "string",
                "enum": en.cases.iter().map(|case| case.name.clone()).collect::<Vec<_>>()
            }),
            TypeDefKind::Variant(variant) => json!({
                "oneOf": variant.cases.iter().map(|case| {
                    match case.ty {
                        Some(ty) => json!({"type": "object", "properties": {
                            "case": {"const": case.name},
                            "value": schema_for_type(resolve, ty)
                        }, "required": ["case", "value"]}),
                        None => json!({"const": case.name}),
                    }
                }).collect::<Vec<_>>()
            }),
            TypeDefKind::Type(inner) => schema_for_type(resolve, *inner),
            _ => json!({}),
        },
        _ => json!({}),
    }
}

fn project_function(
    resolve: &Resolve,
    spore_id: &str,
    package: &str,
    interface: &str,
    short_iface: &str,
    function: &wit_parser::Function,
    needs_records: bool,
    needs_vfs: bool,
) -> Result<Option<InstalledTool>> {
    let docs = function.docs.contents.clone().unwrap_or_default();
    let (description, meta) = docs_meta(&docs);
    let iface_snake = snake(short_iface).to_ascii_lowercase();
    let function_snake = snake(&function.name);
    let derived_name = if function_snake.starts_with(&format!("{iface_snake}_")) {
        function_snake
    } else {
        format!("{iface_snake}_{function_snake}")
    };
    let name = meta.get("tool").cloned().unwrap_or(derived_name);
    let input_schema: Value = match meta.get("input") {
        Some(raw) => serde_json::from_str(raw)
            .with_context(|| format!("parse @mcp.input for {name}"))?,
        None => {
            if function.params.len() == 1
                && matches!(function.params[0].ty, Type::String)
                && matches!(
                    function.params[0].name.as_str(),
                    "request" | "payload" | "input" | "args" | "json"
                )
            {
                json!({"type": "object", "additionalProperties": true})
            } else {
                let mut properties = serde_json::Map::new();
                let mut required = Vec::new();
                for param in &function.params {
                    properties.insert(
                        param.name.clone(),
                        schema_for_type(resolve, param.ty),
                    );
                    required.push(json!(param.name));
                }
                let mut schema = json!({
                    "type": "object",
                    "properties": properties,
                    "additionalProperties": false
                });
                if !required.is_empty() {
                    schema["required"] = json!(required);
                }
                schema
            }
        }
    };
    let effect = meta
        .get("effect")
        .cloned()
        .unwrap_or_else(|| infer_effect(&name).to_string());
    let scope = meta
        .get("scope")
        .cloned()
        .unwrap_or_else(|| infer_scope(&effect, &name, &function.name));
    let consent = meta
        .get("consent")
        .map(|raw| serde_json::from_str(raw))
        .transpose()
        .with_context(|| format!("parse @mcp.consent for {name}"))?
        .unwrap_or(Value::Null);
    let description = if description.is_empty() {
        format!("Call {} via installed Spore {} ({}).", function.name, spore_id, interface)
    } else {
        description
    };
    Ok(Some(InstalledTool {
        name,
        description,
        input_schema,
        interface: interface.to_string(),
        function: function.name.clone(),
        spore_id: spore_id.to_string(),
        package: package.to_string(),
        effect,
        scope,
        consent,
        needs_records,
        needs_vfs,
    }))
}
