#!/usr/bin/env python3
"""Fail with a diff if any MSP method, notification, or request used by muse-acp
changed in the installed `muse` binary compared to tests/schema/msp.schema.json."""

import difflib
import json
import os
import pathlib
import subprocess
import sys
import tempfile

USED_METHODS = [
    "initialize",
    "model/list",
    "usage/read",
    "account/read",
    "session/list",
    "session/start",
    "session/resume",
    "session/read",
    "session/setApprovalMode",
    "session/setPermissionProfile",
    "session/setModel",
    "session/setReasoningEffort",
    "turn/start",
    "turn/steer",
    "turn/interrupt",
    "approval/decide",
    "userInput/cancel",
]

USED_NOTIFICATIONS = [
    "initialized",
    "turn/started",
    "turn/completed",
    "item/started",
    "item/updated",
    "item/completed",
    "item/delta",
    "session/tokenUsage",
    "session/contextUsage",
    "session/todoListChanged",
    "session/modelChanged",
    "session/reasoningEffortChanged",
    "session/approvalModeChanged",
    "session/permissionProfileChanged",
    "approval/updated",
    "approval/resolved",
    "session/closed",
    "usage/changed",
    "session/started",
    "session/statusChanged",
    "turn/foregroundCompleted",
    "session/branchChanged",
]

USED_REQUESTS = [
    "approval/request",
    "userInput/request",
]


def collect_refs(obj, out):
    if isinstance(obj, dict):
        ref = obj.get("$ref")
        if isinstance(ref, str) and ref.startswith("#/$defs/"):
            out.add(ref.removeprefix("#/$defs/"))
        for v in obj.values():
            collect_refs(v, out)
    elif isinstance(obj, list):
        for v in obj:
            collect_refs(v, out)


def extract_surface(schema):
    surface = {
        "compatibilityEpoch": schema.get("compatibilityEpoch"),
        "methods": {m: schema.get("methods", {}).get(m) for m in USED_METHODS},
        "notifications": {
            n: schema.get("notifications", {}).get(n) for n in USED_NOTIFICATIONS
        },
        "requests": {r: schema.get("requests", {}).get(r) for r in USED_REQUESTS},
    }
    defs = schema.get("$defs", {})
    needed = set()
    collect_refs(surface, needed)
    resolved = {}
    queue = sorted(needed)
    while queue:
        name = queue.pop(0)
        if name in resolved or name not in defs:
            continue
        resolved[name] = defs[name]
        more = set()
        collect_refs(defs[name], more)
        for dep in sorted(more):
            if dep not in resolved:
                queue.append(dep)
    surface["$defs"] = {k: resolved[k] for k in sorted(resolved)}
    return surface


def main():
    schema_dir = pathlib.Path(__file__).resolve().parent
    baseline_path = schema_dir / "msp.schema.json"
    baseline = json.loads(baseline_path.read_text())

    with tempfile.TemporaryDirectory() as tmp:
        env = dict(os.environ)
        env["MUSE_NO_AUTO_UPDATE"] = "1"
        subprocess.run(
            ["muse", "schema", "generate-json-schema", "--experimental", "--out", tmp],
            check=True,
            env=env,
        )
        live = json.loads((pathlib.Path(tmp) / "msp.schema.json").read_text())

    base_text = json.dumps(extract_surface(baseline), indent=2, sort_keys=True) + "\n"
    live_text = json.dumps(extract_surface(live), indent=2, sort_keys=True) + "\n"

    if base_text != live_text:
        diff = difflib.unified_diff(
            base_text.splitlines(keepends=True),
            live_text.splitlines(keepends=True),
            fromfile="tests/schema/msp.schema.json (used surface)",
            tofile="live muse schema (used surface)",
        )
        sys.stderr.writelines(diff)
        print(
            "MSP schema drift detected in methods used by muse-acp. "
            "Review changes and refresh tests/schema/.",
            file=sys.stderr,
        )
        return 1

    print("MSP schema matches tests/schema/ on all used methods.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
