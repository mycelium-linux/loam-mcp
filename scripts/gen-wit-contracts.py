#!/usr/bin/env python3
"""Generate WIT family contracts from an MCP tools/list catalog snapshot.

This is a build-time source generator, not a runtime dependency. It writes the
checked-in WIT contracts under wit/mcp-tools/families.wit; the gateway reads
those WIT files at startup with wit-parser to generate its MCP catalog.
"""
import json, re, sys

FAMILIES = {
    "tasks": "tasks",
    "agents": "agents",
    "vfs": "vfs",
    "media": "vfs",
    "docs": "docs",
    "sheets": "docs",
    "providers": "providers",
    "desktops": "desktops",
    "journals": "journals",
}
INTERFACES = ["tasks", "agents", "vfs", "media", "docs", "sheets", "providers", "desktops", "journals"]
WRITE_TOOLS = {
    "agents_dispatch", "agents_create", "agents_create_native", "agents_send",
    "agents_interrupt", "spores_invoke", "tasks_create", "tasks_update",
    "tasks_dependency", "tasks_claim", "tasks_propose", "tasks_bulk",
    "tasks_close", "directors_assign", "directors_pause", "directors_resume",
    "directors_capacity", "directors_scale", "directors_send",
    "directors_provision", "directors_inference_apply",
    "directors_inference_rollback", "directors_inference_probe",
    "vfs_mkdir", "vfs_write", "vfs_upload", "vfs_upload_begin",
    "vfs_upload_chunk", "vfs_upload_status", "vfs_upload_finalize",
    "vfs_upload_abort", "vfs_restore", "media_stage", "media_pin", "docs_create_sample",
    "docs_edit_blocks", "sheets_edit_cells", "providers_invoke",
    "journals_create", "journals_edit", "journals_run", "journals_cancel",
}
SENSITIVE = {"tasks_close", "journals_cancel"}
IDEMPOTENT = {
    "vfs_write", "vfs_upload_finalize", "vfs_upload_abort", "docs_edit_blocks",
    "sheets_edit_cells", "agents_create", "agents_create_native", "agents_send",
    "tasks_create", "tasks_update", "tasks_close", "journals_create", "journals_edit",
}
CONSENT = {
    "tasks": {"resource": "tasks", "operation": "*", "access": "read"},
    "agents": {"resource": "agents", "operation": "*", "access": "read"},
    "vfs": {"resource": "vfs", "operation": "*", "access": "read"},
    "media": {"resource": "vfs", "operation": "*", "access": "read"},
    "docs": {"resource": "docs", "operation": "*", "access": "read"},
    "sheets": {"resource": "sheets", "operation": "*", "access": "read"},
    "providers": {"resource": "providers", "operation": "*", "access": "read"},
    "desktops": {"resource": "desktops", "operation": "*", "access": "read"},
    "journals": {"resource": "journals", "operation": "*", "access": "read"},
}

KEYWORDS = {
    "as","async","bool","borrow","case","char","const","constructor","enum","error-context",
    "export","f32","f64","flags","from","func","future","import","include","interface","list",
    "option","own","package","record","resource","result","s8","s16","s32","s64","static",
    "stream","string","tuple","type","u8","u16","u32","u64","use","variant","with","world",
}

def wname(value, suffix=""):
    value = re.sub(r"[^A-Za-z0-9]+", "-", value).strip("-").lower()
    if not value or value[0].isdigit():
        value = "v-" + value
    if value in KEYWORDS:
        value = value + suffix
    return value

def schema_type(schema):
    if not isinstance(schema, dict):
        return "string"
    t = schema.get("type")
    if isinstance(t, list):
        t = next((x for x in t if x != "null"), "string")
    if t == "integer" or t == "number":
        return "s64"
    if t == "boolean":
        return "bool"
    if t == "array":
        return "list<string>"
    if t == "object":
        return "string"
    if t == "null":
        return "option<string>"
    return "string"

def doc_lines(lines):
    return "\n".join("  /// " + line if line else "  ///" for line in lines)

def main():
    catalog = json.load(sys.stdin)
    tools = catalog.get("tools", catalog if isinstance(catalog, list) else [])
    by_iface = {name: [] for name in INTERFACES}
    for tool in tools:
        name = tool["name"]
        prefix = name.split("_", 1)[0]
        if prefix not in FAMILIES or prefix not in by_iface:
            continue
        by_iface[prefix].append(tool)
    out = []
    out.append("// Generated from an MCP tools/list snapshot by scripts/gen-wit-contracts.py.")
    out.append("// WIT is the contract source; the gateway derives the MCP catalog from this file.")
    out.append("package loam:mcp@0.1.0;")
    out.append("")
    out.append("interface types {")
    out.append("  type json-string = string;")
    out.append("  enum tool-error { denied, unauthorized, not-found, invalid, conflict, busy, unavailable, io }")
    out.append("  enum effect { read, write, sensitive }")
    out.append("}")
    out.append("")
    for iface in INTERFACES:
        out.append(f"interface {iface} {{")
        out.append("  use types.{json-string, tool-error};")
        if not by_iface[iface]:
            out.append("  // Reserved: no live connector tools are currently projected in this family.")
        for tool in by_iface[iface]:
            name = tool["name"]
            prefix, rest = name.split("_", 1)
            fn = wname(rest, "-op")
            schema = tool.get("inputSchema") or {"type": "object", "properties": {}}
            props = schema.get("properties") or {}
            required = set(schema.get("required") or [])
            rec = wname(name) + "-args"
            if props:
                out.append(f"  record {rec} {{")
                for prop, ps in props.items():
                    ty = schema_type(ps)
                    if prop not in required:
                        ty = f"option<{ty}>"
                    desc = (ps.get("description") or "").replace("\n", " ")
                    if desc:
                        out.append(f"    /// {desc}")
                    out.append(f"    {wname(prop, "-arg")}: {ty},")
                out.append("  }")
            else:
                rec = None
            effect = "sensitive" if name in SENSITIVE else ("write" if name in WRITE_TOOLS else "read")
            scope = "mcp:tasks:sensitive" if name in SENSITIVE else ("mcp:tasks:write" if effect == "write" and prefix in ("tasks", "vfs", "docs", "sheets") else ("mcp:read" if effect == "read" else "mcp:dispatch"))
            desc_lines = [tool.get("description", "")]
            desc_lines += [
                f"@mcp.tool {name}",
                f"@mcp.family {FAMILIES[prefix]}",
                f"@mcp.interface {iface}",
                f"@mcp.function {fn}",
                f"@mcp.effect {effect}",
                f"@mcp.scope {scope}",
                f"@mcp.sensitive {'true' if name in SENSITIVE else 'false'}",
                f"@mcp.idempotent {'true' if name in IDEMPOTENT else ('false' if effect != 'read' else 'true')}",
                "@mcp.consent " + json.dumps(CONSENT[prefix], separators=(",", ":")),
                "@mcp.input " + json.dumps(schema, separators=(",", ":")),
            ]
            out.append(doc_lines(desc_lines))
            if rec:
                out.append(f"  {fn}: func(args: {rec}) -> result<json-string, tool-error>;")
            else:
                out.append(f"  {fn}: func() -> result<json-string, tool-error>;")
        out.append("}")
        out.append("")
    out.append("world mcp-tools {")
    out.append("  export types;")
    for iface in INTERFACES:
        out.append(f"  export {iface};")
    out.append("}")
    sys.stdout.write("\n".join(out) + "\n")

if __name__ == "__main__":
    main()
