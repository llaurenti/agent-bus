# `agent-bus`

A standalone, zero-dependency (Python 3.12+ standard library only) decentralized **Communication, Discovery & Concurrency Plane** for the Harness Mesh.

## Responsibilities

- **Three-mode addressing (`Envelope`):**
  - `cell:<node>/<id>` — **Unicast** to a specific cell instance.
  - `role:<capability>` — **Anycast / Competing Consumers** claimed atomically by any cell advertising that capability.
  - `topic:<name>` — **Pub/Sub Broadcast** replayed non-destructively via monotonic `seq_id` cursors (supports trailing prefix wildcards like `topic:repo.*`).
- **At-least-once delivery & Dead-Letter Queue (`DLQ`):** Atomic `BEGIN IMMEDIATE` consumer leases, automatic timeout reclamation, `nack` requeue, and `max_attempts` promotion to `dead_letter`.
- **Causal Physics & Audit DAG (`trace_id` / `parent_id`):** Automatic `trace_id` inheritance, strict `ttl_hops` decrement (cannot inflate; `0` dead-letters fail-closed), root `max_cost_usd` trace budget enforcement, Claim-Check `4,000`-char summary cap + `memory://` URI references, and regex secret scrubbing before persistence.
- **Unified `READ | WRITE | SLOT` Resource Leases:** Heartbeat-backed TTL locks supporting both `in_place` and `git_worktree` workflows, monotonic Kleppmann `fencing_epoch` verification on `publish`, and writer-preference anti-starvation queuing.
- **Vendor-Agnostic Stdio MCP Server (`agent-bus mcp`):** Supports both newline-delimited JSON-RPC 2.0 and `Content-Length` framing so **Cursor**, **Antigravity**, and CLI scripts share the exact same bus.

## Quick CLI Usage

```bash
BUS=bin/agent-bus

# 1. Register cells
$BUS register --cell cell:workstation/cursor-planner --driver cursor --role planner
$BUS register --cell cell:workstation/agy-executor --driver agy --role executor.ts
$BUS discover

# 2. Publish a Claim-Check task with hop TTL and USD budget cap
$BUS publish \
  --from cell:workstation/cursor-planner \
  --to role:executor.ts \
  --kind task \
  --summary "Implement retry backoff and run unit tests." \
  --uri memory://notes/spec-123 \
  --ttl-hops 4 \
  --max-cost 0.50

# 3. Claim, renew on long turns, acquire a fenced WRITE lease, emit approval request, release, and ack
$BUS claim --actor cell:workstation/agy-executor --json
$BUS claim-renew <envelope_id> --actor cell:workstation/agy-executor --lease-seconds 300 --json
$BUS lease acquire --resource tree:demo-repo --holder cell:workstation/agy-executor --mode WRITE --ttl 900 --json
$BUS trace <trace_id>
```

## Mounting in Cursor / Antigravity (`.mcp.json`)

Add `agent-bus` as a local stdio MCP server so interactive IDE sessions join the mesh as peer cells:

```json
{
  "mcpServers": {
    "agent-bus": {
      "command": "/path/to/agent-bus/bin/agent-bus",
      "args": ["mcp"]
    }
  }
}
```

## Running Tests

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -v
```

## Ecosystem

- [`agent-harness`](https://github.com/llaurenti/agent-harness) — Declarative agent control plane with 0-token `tick` detectors, two-level kill switches, rolling-24h USD budget circuit breakers, and fenced `git_worktree` isolation.
- [`slm-eval-lab`](https://github.com/llaurenti/slm-eval-lab) — Calibrated 230-case evaluation harness and local SLM cascade benchmarks.

## License

Licensed under the GNU Affero General Public License v3.0 or later (`AGPL-3.0-or-later`). See [LICENSE](LICENSE).
