"""Zero-dependency stdio MCP JSON-RPC 2.0 server (supports newline & Content-Length framing)."""

from __future__ import annotations

import json
import sys
from typing import Any, BinaryIO

from agent_bus.domain import (
    BudgetSpec,
    BusError,
    CellRegistration,
    ContextUri,
    Envelope,
    LeaseOutcome,
    LeaseRecord,
    TelemetrySpec,
    TraceReport,
    ValidationError,
)
from agent_bus.services import BusService


def envelope_to_dict(env: Envelope) -> dict[str, Any]:
    return {
        "schema_version": env.schema_version,
        "seq_id": env.seq_id,
        "id": env.id,
        "trace_id": env.trace_id,
        "parent_id": env.parent_id,
        "timestamp_utc": env.timestamp_utc,
        "from_actor": env.from_actor,
        "to": env.to,
        "kind": env.kind,
        "ttl_hops": env.ttl_hops,
        "payload_summary": env.payload_summary,
        "context_uris": [{"uri": u.uri, "sha256": u.sha256} for u in env.context_uris],
        "budget": {
            "max_cost_usd": env.budget.max_cost_usd,
            "max_wall_seconds": env.budget.max_wall_seconds,
        },
        "telemetry": env.telemetry.to_dict(),
        "fencing_resource": env.fencing_resource,
        "fencing_epoch": env.fencing_epoch,
        "status": env.status,
        "attempt_count": env.attempt_count,
        "max_attempts": env.max_attempts,
        "claimed_by": env.claimed_by,
        "claim_expires_at": env.claim_expires_at,
        "acked_at": env.acked_at,
        "dead_letter_reason": env.dead_letter_reason,
    }


def cell_to_dict(cell: CellRegistration) -> dict[str, Any]:
    return {
        "cell_id": cell.cell_id,
        "node_id": cell.node_id,
        "driver": cell.driver,
        "capabilities": list(cell.capabilities),
        "registered_at": cell.registered_at,
        "heartbeat_at": cell.heartbeat_at,
        "expires_at": cell.expires_at,
        "metadata": dict(cell.metadata),
    }


def lease_to_dict(lease: LeaseRecord) -> dict[str, Any]:
    return {
        "lease_id": lease.lease_id,
        "resource": lease.resource,
        "holder": lease.holder,
        "mode": lease.mode,
        "capacity": lease.capacity,
        "fencing_epoch": lease.fencing_epoch,
        "acquired_at": lease.acquired_at,
        "expires_at": lease.expires_at,
    }


def outcome_to_dict(outcome: LeaseOutcome) -> dict[str, Any]:
    return {
        "acquired": outcome.acquired,
        "lease": lease_to_dict(outcome.lease) if outcome.lease else None,
        "reason": outcome.reason,
        "blocking_holders": list(outcome.blocking_holders),
        "queued_write": outcome.queued_write,
    }


def trace_to_dict(report: TraceReport) -> dict[str, Any]:
    return {
        "trace_id": report.trace_id,
        "total_tokens_in": report.total_tokens_in,
        "total_tokens_out": report.total_tokens_out,
        "total_tokens_thinking": report.total_tokens_thinking,
        "total_tokens_cache_read": report.total_tokens_cache_read,
        "total_duration_ms": report.total_duration_ms,
        "total_cost_usd": report.total_cost_usd,
        "max_cost_usd": report.max_cost_usd,
        "actors": list(report.actors),
        "dead_letters": report.dead_letters,
        "envelopes": [envelope_to_dict(e) for e in report.envelopes],
    }


MCP_TOOLS: list[dict[str, Any]] = [
    {
        "name": "bus_register",
        "description": "Register or refresh a Cell/Actor with its advertised capabilities in Service Discovery.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "cell_id": {"type": "string"},
                "driver": {"type": "string"},
                "node_id": {"type": "string"},
                "capabilities": {"type": "array", "items": {"type": "string"}},
                "ttl_seconds": {"type": "integer", "default": 300},
                "metadata": {"type": "object"},
            },
            "required": ["cell_id", "driver"],
        },
    },
    {
        "name": "bus_discover",
        "description": "List active cells in Service Discovery, optionally filtered by capability.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "capability": {"type": "string"},
                "active_only": {"type": "boolean", "default": True},
            },
        },
    },
    {
        "name": "bus_publish",
        "description": "Publish a causal Envelope (unicast cell:*, anycast role:*, or pub/sub topic:*) with Claim-Check URIs.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "from_actor": {"type": "string"},
                "to": {"type": "string"},
                "kind": {"type": "string"},
                "payload_summary": {"type": "string"},
                "parent_id": {"type": "string"},
                "trace_id": {"type": "string"},
                "ttl_hops": {"type": "integer"},
                "context_uris": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "uri": {"type": "string"},
                            "sha256": {"type": "string"},
                        },
                        "required": ["uri"],
                    },
                },
                "max_cost_usd": {"type": "number"},
                "max_wall_seconds": {"type": "integer"},
                "telemetry": {"type": "object"},
                "fencing_resource": {"type": "string"},
                "fencing_epoch": {"type": "integer"},
                "max_attempts": {"type": "integer", "default": 3},
            },
            "required": ["from_actor", "to", "kind", "payload_summary"],
        },
    },
    {
        "name": "bus_claim",
        "description": "Atomically claim the next ready Envelope matching this cell or its capabilities.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "claimant": {"type": "string"},
                "capabilities": {"type": "array", "items": {"type": "string"}},
                "lease_seconds": {"type": "integer", "default": 300},
            },
            "required": ["claimant"],
        },
    },
    {
        "name": "bus_ack",
        "description": "Acknowledge (ack), reject (nack), or renew (renew) a leased Envelope.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "envelope_id": {"type": "string"},
                "claimant": {"type": "string"},
                "status": {"type": "string", "enum": ["ack", "nack", "renew"], "default": "ack"},
                "lease_seconds": {"type": "integer", "default": 300},
                "requeue": {"type": "boolean", "default": True},
                "reason": {"type": "string"},
            },
            "required": ["envelope_id", "claimant"],
        },
    },
    {
        "name": "bus_claim_renew",
        "description": "Extend an active consumer claim lease (fail-closed if already expired) and refresh discovery heartbeat.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "envelope_id": {"type": "string"},
                "claimant": {"type": "string"},
                "lease_seconds": {"type": "integer", "default": 300},
            },
            "required": ["envelope_id", "claimant"],
        },
    },
    {
        "name": "bus_poll_topic",
        "description": "Non-destructively replay topic:* Envelopes after a monotonic seq_id cursor.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "topic": {"type": "string"},
                "after_seq": {"type": "integer", "default": 0},
                "limit": {"type": "integer", "default": 50},
            },
            "required": ["topic"],
        },
    },
    {
        "name": "bus_lease",
        "description": "Acquire, renew, release, or list unified READ | WRITE | SLOT resource leases with fencing tokens.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "action": {"type": "string", "enum": ["acquire", "renew", "release", "list"]},
                "resource": {"type": "string"},
                "holder": {"type": "string"},
                "mode": {"type": "string", "enum": ["READ", "WRITE", "SLOT"], "default": "WRITE"},
                "capacity": {"type": "integer", "default": 1},
                "ttl_seconds": {"type": "integer", "default": 300},
                "lease_id": {"type": "string"},
                "enqueue_on_block": {"type": "boolean", "default": True},
                "active_only": {"type": "boolean", "default": True},
            },
            "required": ["action"],
        },
    },
    {
        "name": "bus_trace",
        "description": "Reconstruct the full Causal Audit DAG and token/USD rollup for a trace_id.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "trace_id": {"type": "string"},
            },
            "required": ["trace_id"],
        },
    },
]


def _opt_str(args: dict[str, Any], key: str, default: str = "") -> str:
    val = args.get(key)
    return default if val is None else str(val)


def _opt_int(args: dict[str, Any], key: str, default: int) -> int:
    val = args.get(key)
    if val is None:
        return default
    if isinstance(val, bool):
        raise ValueError(f"{key} must be an integer, not bool")
    return int(val)


def _opt_float(args: dict[str, Any], key: str, default: float) -> float:
    val = args.get(key)
    if val is None:
        return default
    if isinstance(val, bool):
        raise ValueError(f"{key} must be a number, not bool")
    return float(val)


def _opt_bool(args: dict[str, Any], key: str, default: bool) -> bool:
    val = args.get(key)
    return default if val is None else bool(val)


class McpStdioServer:
    """Minimal JSON-RPC 2.0 MCP server over stdio."""

    def __init__(self, service: BusService) -> None:
        self._service = service

    def handle_request(self, request: dict[str, Any]) -> dict[str, Any] | None:
        req_id = request.get("id")
        method = request.get("method")
        params = request.get("params") or {}

        # Notifications have no id and require no response
        if req_id is None and isinstance(method, str) and method.startswith("notifications/"):
            return None

        if method == "initialize":
            client_proto = params.get("protocolVersion") if isinstance(params, dict) else None
            proto = str(client_proto) if client_proto else "2024-11-05"
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "protocolVersion": proto,
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "agent-bus", "version": "0.2.0"},
                },
            }

        if method == "ping":
            return {"jsonrpc": "2.0", "id": req_id, "result": {}}

        if method == "tools/list":
            return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": MCP_TOOLS}}

        if method == "tools/call":
            if not isinstance(params, dict):
                return self._jsonrpc_error(req_id, -32602, "params must be an object")
            tool_name = params.get("name")
            args = params.get("arguments") or {}
            if not isinstance(tool_name, str) or not isinstance(args, dict):
                return self._jsonrpc_error(req_id, -32602, "tools/call requires string 'name' and object 'arguments'")
            try:
                payload = self._dispatch_tool(tool_name, args)
            except (BusError, ValueError, TypeError) as exc:
                err_obj = {"error": type(exc).__name__, "message": str(exc)}
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "content": [{"type": "text", "text": json.dumps(err_obj)}],
                        "isError": True,
                    },
                }
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": json.dumps(payload)}],
                    "isError": False,
                },
            }

        return self._jsonrpc_error(req_id, -32601, f"Method not found: {method!r}")

    def _dispatch_tool(self, name: str, args: dict[str, Any]) -> dict[str, Any]:
        if name == "bus_register":
            reg = self._service.register_cell(
                cell_id=_opt_str(args, "cell_id"),
                driver=_opt_str(args, "driver"),
                node_id=args.get("node_id"),
                capabilities=list(args.get("capabilities") or []),
                ttl_seconds=_opt_int(args, "ttl_seconds", 300),
                metadata=args.get("metadata"),
            )
            return {"cell": cell_to_dict(reg)}

        if name == "bus_discover":
            cells = self._service.discover_cells(
                capability=args.get("capability"),
                active_only=_opt_bool(args, "active_only", True),
            )
            return {"cells": [cell_to_dict(c) for c in cells]}

        if name == "bus_publish":
            raw_uris = args.get("context_uris") or []
            uris: list[ContextUri] = []
            for item in raw_uris:
                if isinstance(item, str):
                    uris.append(ContextUri(uri=item))
                elif isinstance(item, dict):
                    uris.append(ContextUri(uri=_opt_str(item, "uri"), sha256=_opt_str(item, "sha256")))
                else:
                    raise ValidationError("context_uris items must be URI strings or objects.")
            raw_tel = args.get("telemetry") or {}
            if not isinstance(raw_tel, dict):
                raise ValidationError("telemetry must be an object.")
            telemetry = TelemetrySpec(
                driver=_opt_str(raw_tel, "driver"),
                model=_opt_str(raw_tel, "model"),
                tokens_in=_opt_int(raw_tel, "tokens_in", 0),
                tokens_out=_opt_int(raw_tel, "tokens_out", 0),
                cost_usd=_opt_float(raw_tel, "cost_usd", 0.0),
                tool_calls=tuple(str(x) for x in (raw_tel.get("tool_calls") or [])),
                duration_ms=_opt_int(raw_tel, "duration_ms", 0),
                tokens_thinking=_opt_int(raw_tel, "tokens_thinking", 0),
                tokens_cache_read=_opt_int(raw_tel, "tokens_cache_read", 0),
                thinking_summary=_opt_str(raw_tel, "thinking_summary"),
                thinking_uri=_opt_str(raw_tel, "thinking_uri"),
            )
            budget = BudgetSpec(max_cost_usd=_opt_float(args, "max_cost_usd", 0.0), max_wall_seconds=_opt_int(args, "max_wall_seconds", 0))
            env = self._service.publish(
                from_actor=_opt_str(args, "from_actor"),
                to=_opt_str(args, "to"),
                kind=_opt_str(args, "kind"),  # type: ignore[arg-type]
                payload_summary=_opt_str(args, "payload_summary"),
                parent_id=args.get("parent_id"),
                trace_id=args.get("trace_id"),
                ttl_hops=args.get("ttl_hops"),
                context_uris=uris,
                budget=budget,
                telemetry=telemetry,
                fencing_resource=_opt_str(args, "fencing_resource"),
                fencing_epoch=args.get("fencing_epoch"),
                max_attempts=_opt_int(args, "max_attempts", 3),
            )
            return {"envelope": envelope_to_dict(env)}

        if name == "bus_claim":
            env = self._service.claim(
                claimant=_opt_str(args, "claimant"),
                capabilities=args.get("capabilities"),
                lease_seconds=_opt_int(args, "lease_seconds", 300),
            )
            return {"envelope": envelope_to_dict(env) if env else None}

        if name == "bus_ack":
            status = _opt_str(args, "status", "ack").lower()
            if status == "ack":
                env = self._service.ack(
                    envelope_id=_opt_str(args, "envelope_id"),
                    claimant=_opt_str(args, "claimant"),
                )
            elif status == "nack":
                env = self._service.nack(
                    envelope_id=_opt_str(args, "envelope_id"),
                    claimant=_opt_str(args, "claimant"),
                    requeue=_opt_bool(args, "requeue", True),
                    reason=_opt_str(args, "reason"),
                )
            elif status == "renew":
                env = self._service.extend_claim(
                    envelope_id=_opt_str(args, "envelope_id"),
                    claimant=_opt_str(args, "claimant"),
                    lease_seconds=_opt_int(args, "lease_seconds", 300),
                )
            else:
                raise ValidationError(f"Invalid status {status!r}; expected 'ack', 'nack', or 'renew'.")
            return {"envelope": envelope_to_dict(env)}

        if name == "bus_claim_renew":
            env = self._service.extend_claim(
                envelope_id=_opt_str(args, "envelope_id"),
                claimant=_opt_str(args, "claimant"),
                lease_seconds=_opt_int(args, "lease_seconds", 300),
            )
            return {"envelope": envelope_to_dict(env)}

        if name == "bus_poll_topic":
            envs = self._service.poll_topic(
                topic=_opt_str(args, "topic"),
                after_seq=_opt_int(args, "after_seq", 0),
                limit=_opt_int(args, "limit", 50),
            )
            return {"envelopes": [envelope_to_dict(e) for e in envs]}

        if name == "bus_lease":
            action = _opt_str(args, "action").lower()
            if action == "acquire":
                outcome = self._service.acquire_lease(
                    resource=_opt_str(args, "resource"),
                    holder=_opt_str(args, "holder"),
                    mode=_opt_str(args, "mode", "WRITE"),  # type: ignore[arg-type]
                    capacity=_opt_int(args, "capacity", 1),
                    ttl_seconds=_opt_int(args, "ttl_seconds", 300),
                    enqueue_on_block=_opt_bool(args, "enqueue_on_block", True),
                )
                return outcome_to_dict(outcome)
            if action == "renew":
                rec = self._service.renew_lease(
                    lease_id=_opt_str(args, "lease_id"),
                    holder=_opt_str(args, "holder"),
                    ttl_seconds=_opt_int(args, "ttl_seconds", 300),
                )
                return {"lease": lease_to_dict(rec)}
            if action == "release":
                released = self._service.release_lease(
                    lease_id=_opt_str(args, "lease_id"),
                    holder=_opt_str(args, "holder"),
                )
                return {"released": released}
            if action == "list":
                leases = self._service.list_leases(
                    resource=args.get("resource"),
                    active_only=_opt_bool(args, "active_only", True),
                )
                return {"leases": [lease_to_dict(l) for l in leases]}
            raise ValidationError(f"Unsupported bus_lease action: {action!r}")

        if name == "bus_trace":
            report = self._service.inspect_trace(_opt_str(args, "trace_id"))
            return trace_to_dict(report)

        raise ValidationError(f"Unknown MCP tool: {name!r}")

    @staticmethod
    def _jsonrpc_error(req_id: Any, code: int, message: str) -> dict[str, Any]:
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {"code": code, "message": message},
        }

    def serve(
        self,
        stdin: BinaryIO | None = None,
        stdout: BinaryIO | None = None,
    ) -> None:
        in_stream = stdin or sys.stdin.buffer
        out_stream = stdout or sys.stdout.buffer
        while True:
            first_line = in_stream.readline()
            if not first_line:
                break
            stripped = first_line.strip()
            if not stripped:
                continue

            use_content_length = stripped.lower().startswith(b"content-length:")
            if use_content_length:
                headers: dict[str, str] = {}
                line = first_line
                while True:
                    s = line.decode("utf-8", errors="replace").strip()
                    if not s:
                        break
                    if ":" in s:
                        k, _, v = s.partition(":")
                        headers[k.strip().lower()] = v.strip()
                    line = in_stream.readline()
                    if not line:
                        return
                length = int(headers.get("content-length", "0"))
                if length <= 0:
                    continue
                body = in_stream.read(length)
            else:
                body = stripped

            try:
                req = json.loads(body.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                resp = self._jsonrpc_error(None, -32700, f"Parse error: {exc}")
            else:
                if not isinstance(req, dict):
                    resp = self._jsonrpc_error(None, -32600, "Invalid Request: expected JSON object")
                else:
                    resp = self.handle_request(req)

            if resp is not None:
                encoded = json.dumps(resp, separators=(",", ":")).encode("utf-8")
                if use_content_length:
                    header = f"Content-Length: {len(encoded)}\r\n\r\n".encode("ascii")
                    out_stream.write(header + encoded)
                else:
                    out_stream.write(encoded + b"\n")
                out_stream.flush()
