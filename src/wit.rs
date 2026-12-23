//! WIT family contract loader and MCP catalog projection.
//!
//! The checked-in WIT package under `wit/mcp-tools` is the catalog source for
//! migrated tool families. The gateway decodes it at startup with wit-parser;
//! there is no hand-written duplicate tool table for these families.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use anyhow::{bail, Context, Result};
use serde_json::{json, Value};
use wit_parser::{Resolve, TypeDefKind, WorldItem};

#[derive(Debug, Clone)]
pub struct WitTool {
    pub name: String,
    pub family: String,
    pub interface: String,
    pub function: String,
    pub description: String,
    pub input_schema: Value,
    pub effect: String,
    pub scope: String,
    pub sensitive: bool,
    pub idempotent: bool,
    pub consent: Value,
}

#[derive(Debug, Default)]
pub struct WitCatalog {
    tools: BTreeMap<String, WitTool>,
    order: Vec<String>,
}

impl WitCatalog {
    pub fn load(dir: &Path) -> Result<Self> {
        let mut resolve = Resolve::new();
        let (package, _) = resolve
            .push_dir(dir)
            .with_context(|| format!("parse WIT package {}", dir.display()))?;
        let world_id = resolve
            .select_world(&[package], Some("mcp-tools"))
            .context("select WIT world mcp-tools")?;
        let mut tools = BTreeMap::new();
        let mut order = Vec::new();
        let world = &resolve.worlds[world_id];
        for (key, item) in &world.exports {
            let WorldItem::Interface { id, .. } = item else {
                continue;
            };
            let interface = &resolve.interfaces[*id];
            let iface_name = interface
                .name
                .clone()
                .unwrap_or_else(|| resolve.name_world_key(key));
            for function in interface.functions.values() {
                let Some(tool) = parse_function(&resolve, &iface_name, function)? else {
                    continue;
                };
                if !tools.contains_key(&tool.name) {
                    order.push(tool.name.clone());
                }
                tools.insert(tool.name.clone(), tool);
            }
        }
        if tools.is_empty() {
            bail!("WIT package {} exports no MCP tools", dir.display());
        }
        Ok(Self { tools, order })
    }

    pub fn tool(&self, name: &str) -> Option<&WitTool> {
        self.tools.get(name)
    }

    pub fn tools(&self) -> impl Iterator<Item = &WitTool> {
        self.order.iter().filter_map(|name| self.tools.get(name))
    }

    pub fn len(&self) -> usize {
        self.tools.len()
    }

    pub fn input_schema_for(&self, name: &str) -> Option<&Value> {
        self.tools.get(name).map(|tool| &tool.input_schema)
    }
}

fn parse_function(
    resolve: &Resolve,
    iface_name: &str,
    function: &wit_parser::Function,
) -> Result<Option<WitTool>> {
    let docs = function.docs.contents.clone().unwrap_or_default();
    let mut description = String::new();
    let mut meta = BTreeMap::<String, String>::new();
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
    let Some(name) = meta.get("tool").cloned() else {
        return Ok(None);
    };
    let input_schema: Value = serde_json::from_str(
        meta.get("input")
            .context("WIT function missing @mcp.input")?,
    )
    .with_context(|| format!("parse @mcp.input for {name}"))?;
    let consent: Value = meta
        .get("consent")
        .map(|raw| serde_json::from_str(raw))
        .transpose()
        .with_context(|| format!("parse @mcp.consent for {name}"))?
        .unwrap_or(Value::Null);

    // Validate that the typed WIT signature is present and resolvable. The
    // exact JSON schema remains in WIT metadata because JSON Schema constraints
    // (pattern/maximum/additionalProperties) are not expressible in WIT types.
    for param in &function.params {
        validate_type(resolve, param.ty, 0).with_context(|| {
            format!(
                "WIT function {iface_name}.{} parameter {}",
                function.name, param.name
            )
        })?;
    }
    if let Some(result) = function.result {
        validate_type(resolve, result, 0)
            .with_context(|| format!("WIT function {iface_name}.{} result", function.name))?;
    }

    Ok(Some(WitTool {
        name,
        family: meta
            .get("family")
            .cloned()
            .unwrap_or_else(|| iface_name.to_string()),
        interface: meta
            .get("interface")
            .cloned()
            .unwrap_or_else(|| iface_name.to_string()),
        function: meta
            .get("function")
            .cloned()
            .unwrap_or_else(|| function.name.replace('-', "_")),
        description,
        input_schema,
        effect: meta.get("effect").cloned().unwrap_or_else(|| "read".into()),
        scope: meta
            .get("scope")
            .cloned()
            .unwrap_or_else(|| "mcp:read".into()),
        sensitive: meta.get("sensitive").map(String::as_str) == Some("true"),
        idempotent: meta.get("idempotent").map(String::as_str) == Some("true"),
        consent,
    }))
}

fn validate_type(resolve: &Resolve, ty: wit_parser::Type, depth: usize) -> Result<()> {
    if depth > 24 {
        bail!("WIT type nesting exceeds bound");
    }
    match ty {
        wit_parser::Type::Id(id) => {
            let def = &resolve.types[id];
            match &def.kind {
                TypeDefKind::Record(record) => {
                    for field in &record.fields {
                        validate_type(resolve, field.ty, depth + 1)?;
                    }
                }
                TypeDefKind::List(inner) | TypeDefKind::Option(inner) => {
                    validate_type(resolve, *inner, depth + 1)?
                }
                TypeDefKind::Result(result) => {
                    if let Some(ok) = result.ok {
                        validate_type(resolve, ok, depth + 1)?;
                    }
                    if let Some(err) = result.err {
                        validate_type(resolve, err, depth + 1)?;
                    }
                }
                TypeDefKind::Tuple(tuple) => {
                    for item in &tuple.types {
                        validate_type(resolve, *item, depth + 1)?;
                    }
                }
                TypeDefKind::Type(inner) => validate_type(resolve, *inner, depth + 1)?,
                TypeDefKind::Enum(_) | TypeDefKind::Variant(_) | TypeDefKind::Flags(_) => {}
                _ => bail!("unsupported WIT type kind at projection boundary"),
            }
        }
        _ => {}
    }
    Ok(())
}

/// Soil adapter tools implemented in runtime/wit-projection.soil. Families
/// outside this list stay proxied even when their WIT catalog is enabled.
pub fn soil_supports(tool: &str) -> bool {
    matches!(
        tool,
        "desktops_list"
            | "desktops_select"
            | "tasks_create"
            | "tasks_update"
            | "tasks_dependency"
            | "tasks_claim"
            | "tasks_bulk"
            | "tasks_propose"
            | "tasks_close"
            | "docs_create_sample"
            | "docs_edit_blocks"
            | "sheets_edit_cells"
            | "providers_list"
            | "providers_inspect"
            | "providers_invoke"
            | "journals_list"
            | "journals_read"
            | "journals_open"
            | "journals_create"
            | "journals_edit"
            | "journals_callables"
            | "journals_schema"
            | "journals_run"
            | "journals_result"
            | "journals_cancel"
            | "agents_dispatch"
            | "agents_list"
            | "agents_get"
            | "agents_create"
            | "agents_create_native"
            | "agents_status"
            | "agents_batch"
            | "agents_send"
            | "agents_transcript"
            | "agents_interrupt"
            | "agents_events"
            | "vfs_list"
            | "vfs_stat"
            | "vfs_read"
            | "vfs_get"
            | "vfs_search"
            | "vfs_mkdir"
            | "vfs_write"
            | "vfs_upload"
            | "vfs_upload_begin"
            | "vfs_upload_chunk"
            | "vfs_upload_status"
            | "vfs_upload_finalize"
            | "vfs_upload_abort"
            | "vfs_history"
            | "vfs_restore"
            | "vfs_diff"
            | "media_recent"
            | "media_stage"
            | "media_pin"
            | "media_view"
            | "docs_list"
            | "docs_read"
            | "sheets_read"
            | "tasks_list"
            | "tasks_get"
            | "tasks_objective"
            | "tasks_manifest"
            | "tasks_stats"
            | "tasks_move"
    )
}

pub fn enabled_families(raw: &str) -> BTreeSet<String> {
    raw.split(',')
        .map(|value| value.trim().to_ascii_lowercase())
        .filter(|value| !value.is_empty())
        .collect()
}

pub fn tool_entry(tool: &WitTool) -> Value {
    json!({
        "name": tool.name,
        "description": tool.description,
        "inputSchema": tool.input_schema,
    })
}
