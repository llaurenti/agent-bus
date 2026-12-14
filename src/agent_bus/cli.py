"""CLI entrypoint wiring SqliteWalStore and McpStdioServer to BusService."""

from __future__ import annotations

import argparse
import json
import os
import sys
import uuid
from datetime import datetime
from pathlib import Path

from agent_bus.adapters.mcp_stdio import (
    McpStdioServer,
    cell_to_dict,
    envelope_to_dict,
    lease_to_dict,
    outcome_to_dict,
    trace_to_dict,
)
from agent_bus.adapters.sanitizer_regex import RegexSanitizer
from agent_bus.adapters.sqlite_wal import SqliteWalStore
from agent_bus.domain import (
    BudgetSpec,
    BusError,
    ContextUri,
    TelemetrySpec,
    parse_utc_iso,
    utc_now,
)
from agent_bus.services import BusService


class _SystemClock:
    def __init__(self, override: datetime | None = None) -> None:
        self._override = override

    def now(self) -> datetime:
        return self._override if self._override is not None else utc_now()


class _UuidIdGen:
    def new_id(self, prefix: str) -> str:
        return f"{prefix}_{uuid.uuid4().hex[:12]}"


def _default_db_path() -> Path:
    env_db = os.environ.get("AGENT_BUS_DB")
    if env_db:
        return Path(env_db).expanduser().resolve()
    # modules/agent-bus/src/agent_bus/cli.py -> parents[2] == modules/agent-bus
    mod_root = Path(__file__).resolve().parents[2]
    return mod_root / "var" / "bus.sqlite"


def _add_json_flag(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--json",
        action="store_true",
        default=False,
        dest="sub_as_json",
        help="Emit structured JSON output.",
    )


def _parse_uri_arg(raw: str) -> ContextUri:
    if "#sha256=" in raw:
        uri, _, digest = raw.partition("#sha256=")
        return ContextUri(uri=uri, sha256=digest)
    return ContextUri(uri=raw)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="agent-bus",
        description="Decentralized agent-bus: routing, discovery, fenced R/W/slot leases, Causal Audit DAG, and stdio MCP.",
    )
    parser.add_argument(
        "--db",
        type=Path,
        default=None,
        help="Path to SQLite WAL database (default: AGENT_BUS_DB or modules/agent-bus/var/bus.sqlite).",
    )
    parser.add_argument(
        "--now",
        default=None,
        help="Optional UTC ISO-8601 clock override for deterministic runs.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        default=False,
        dest="as_json",
        help="Emit structured JSON output.",
    )

    sub = parser.add_subparsers(dest="command", required=True)

    # register
    p_reg = sub.add_parser("register", help="Register or refresh a Cell/Actor in Service Discovery.")
    p_reg.add_argument("--cell", required=True, help="Actor ID (e.g. cell:workstation/cursor-planner).")
    p_reg.add_argument("--driver", required=True, help="Harness driver (agy, cursor, claude-code, exec, human).")
    p_reg.add_argument("--node", default=None, help="Optional node ID override.")
    p_reg.add_argument("--role", dest="roles", action="append", default=[], help="Advertised capability (repeatable).")
    p_reg.add_argument("--ttl", type=int, default=300, help="Registration TTL in seconds (default: 300).")
    p_reg.add_argument("--meta", action="append", default=[], help="Metadata KEY=VAL (repeatable).")
    _add_json_flag(p_reg)

    # heartbeat
    p_hb = sub.add_parser("heartbeat", help="Refresh an existing cell registration TTL.")
    p_hb.add_argument("--cell", required=True, help="Registered actor ID.")
    p_hb.add_argument("--ttl", type=int, default=300, help="New TTL in seconds (default: 300).")
    _add_json_flag(p_hb)

    # deregister
    p_dereg = sub.add_parser("deregister", help="Remove a cell from Service Discovery.")
    p_dereg.add_argument("--cell", required=True, help="Actor ID to deregister.")
    _add_json_flag(p_dereg)

    # discover
    p_disc = sub.add_parser("discover", help="Discover registered cells.")
    p_disc.add_argument("--role", default=None, help="Filter by capability.")
    p_disc.add_argument("--all", action="store_true", dest="include_expired", help="Include expired cells.")
    _add_json_flag(p_disc)

    # publish
    p_pub = sub.add_parser("publish", help="Publish a causal Envelope onto the bus.")
    p_pub.add_argument("--from", dest="from_actor", required=True, help="Sender actor ID.")
    p_pub.add_argument("--to", required=True, help="Destination (cell:*, role:*, or topic:*).")
    p_pub.add_argument("--kind", required=True, help="Envelope kind (task, result, event, approval_req, approval_ack, heartbeat, telemetry).")
    p_pub.add_argument("--summary", required=True, help="Short Claim-Check summary (<= 4000 chars).")
    p_pub.add_argument("--parent", default=None, help="Parent envelope ID for causal chaining.")
    p_pub.add_argument("--trace", default=None, help="Explicit trace_id (root only or must match parent).")
    p_pub.add_argument("--ttl-hops", type=int, default=None, help="Hop TTL (auto-decremented from parent if omitted).")
    p_pub.add_argument("--uri", dest="uris", action="append", default=[], help="Claim-Check URI (optionally URI#sha256=HEX).")
    p_pub.add_argument("--max-cost", type=float, default=0.0, help="Root trace max_cost_usd budget ceiling.")
    p_pub.add_argument("--max-wall-seconds", type=int, default=0, help="Optional max wall seconds.")
    p_pub.add_argument("--tokens-in", type=int, default=0, help="Telemetry input tokens.")
    p_pub.add_argument("--tokens-out", type=int, default=0, help="Telemetry output tokens.")
    p_pub.add_argument("--duration-ms", type=int, default=0, help="Telemetry duration in ms.")
    p_pub.add_argument("--thinking-tokens", type=int, default=0, help="Telemetry thinking tokens.")
    p_pub.add_argument("--cache-read-tokens", type=int, default=0, help="Telemetry cache-read tokens.")
    p_pub.add_argument("--thinking-summary", default="", help="Scrubbed thinking summary (<= 500 chars).")
    p_pub.add_argument("--thinking-uri", default="", help="Claim-Check URI to thinking trace artifact.")
    p_pub.add_argument("--cost-usd", type=float, default=0.0, help="Telemetry cost in USD.")
    p_pub.add_argument("--model", default="", help="Telemetry model label.")
    p_pub.add_argument("--driver", default="", help="Telemetry driver label.")
    p_pub.add_argument("--tool", dest="tools", action="append", default=[], help="Audited tool call (repeatable).")
    p_pub.add_argument("--fencing-resource", default="", help="Resource URI for Kleppmann fencing verification.")
    p_pub.add_argument("--fencing-epoch", type=int, default=None, help="Fencing epoch to verify before publish.")
    p_pub.add_argument("--max-attempts", type=int, default=3, help="Max delivery attempts before DLQ.")
    _add_json_flag(p_pub)

    # claim
    p_claim = sub.add_parser("claim", help="Atomically claim the next ready Envelope.")
    p_claim.add_argument("--actor", required=True, help="Claiming actor ID.")
    p_claim.add_argument("--role", dest="roles", action="append", default=[], help="Explicit capabilities (defaults to registered cell capabilities).")
    p_claim.add_argument("--id", dest="envelope_id", default=None, help="Optional specific ready envelope ID to claim.")
    p_claim.add_argument("--lease-seconds", type=int, default=300, help="Consumer claim lease TTL.")
    _add_json_flag(p_claim)

    # claim-renew
    p_crenew = sub.add_parser("claim-renew", help="Extend an active consumer claim lease (fail-closed if expired).")
    p_crenew.add_argument("envelope_id", help="Envelope ID.")
    p_crenew.add_argument("--actor", required=True, help="Claimant actor ID.")
    p_crenew.add_argument("--lease-seconds", type=int, default=300, help="New consumer claim lease TTL.")
    _add_json_flag(p_crenew)

    # ack
    p_ack = sub.add_parser("ack", help="Acknowledge a leased Envelope.")
    p_ack.add_argument("envelope_id", help="Envelope ID.")
    p_ack.add_argument("--actor", required=True, help="Claimant actor ID.")
    _add_json_flag(p_ack)

    # nack
    p_nack = sub.add_parser("nack", help="Reject a leased Envelope (requeue or DLQ).")
    p_nack.add_argument("envelope_id", help="Envelope ID.")
    p_nack.add_argument("--actor", required=True, help="Claimant actor ID.")
    p_nack.add_argument("--no-requeue", action="store_true", help="Send directly to dead_letter.")
    p_nack.add_argument("--reason", default="", help="Failure reason.")
    _add_json_flag(p_nack)

    # poll
    p_poll = sub.add_parser("poll", help="Replay topic:* Envelopes after a seq_id cursor.")
    p_poll.add_argument("--topic", required=True, help="Topic filter (e.g. topic:repo.ci.failed or topic:repo.*).")
    p_poll.add_argument("--after-seq", type=int, default=0, help="Exclusive seq_id cursor (default: 0).")
    p_poll.add_argument("--limit", type=int, default=50, help="Max items (default: 50).")
    _add_json_flag(p_poll)

    # list
    p_list = sub.add_parser("list", help="List recent Envelopes.")
    p_list.add_argument("--status", default=None, help="Filter by status.")
    p_list.add_argument("--to", default=None, help="Filter by destination.")
    p_list.add_argument("--limit", type=int, default=50, help="Max items (default: 50).")
    _add_json_flag(p_list)

    # trace
    p_trace = sub.add_parser("trace", help="Inspect Causal Audit DAG and spend rollup for a trace_id.")
    p_trace.add_argument("trace_id", help="Target trace_id.")
    _add_json_flag(p_trace)

    # lease
    p_lease = sub.add_parser("lease", help="Manage unified READ | WRITE | SLOT resource leases.")
    lease_sub = p_lease.add_subparsers(dest="lease_cmd", required=True)

    p_la = lease_sub.add_parser("acquire", help="Acquire or renew a resource lease.")
    p_la.add_argument("--resource", required=True, help="Resource URI (e.g. tree:billing-api, pool:local-gpu).")
    p_la.add_argument("--holder", required=True, help="Actor ID.")
    p_la.add_argument("--mode", choices=("READ", "WRITE", "SLOT"), default="WRITE", help="Lease mode.")
    p_la.add_argument("--capacity", type=int, default=1, help="Pool capacity for SLOT mode.")
    p_la.add_argument("--ttl", type=int, default=300, help="Lease TTL in seconds.")
    p_la.add_argument("--no-queue", action="store_true", help="Do not enqueue writer-preference wait intent if blocked.")
    _add_json_flag(p_la)

    p_lr = lease_sub.add_parser("renew", help="Renew an active lease.")
    p_lr.add_argument("lease_id", help="Lease ID.")
    p_lr.add_argument("--holder", required=True, help="Holder actor ID.")
    p_lr.add_argument("--ttl", type=int, default=300, help="New TTL in seconds.")
    _add_json_flag(p_lr)

    p_lrel = lease_sub.add_parser("release", help="Release an active lease.")
    p_lrel.add_argument("lease_id", help="Lease ID.")
    p_lrel.add_argument("--holder", required=True, help="Holder actor ID.")
    _add_json_flag(p_lrel)

    p_ll = lease_sub.add_parser("list", help="List leases.")
    p_ll.add_argument("--resource", default=None, help="Filter by resource URI.")
    p_ll.add_argument("--all", action="store_true", dest="include_expired", help="Include expired leases.")
    _add_json_flag(p_ll)

    # mcp
    sub.add_parser("mcp", help="Run stdio MCP JSON-RPC 2.0 server.")

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    as_json = bool(args.as_json or getattr(args, "sub_as_json", False))

    db_path = args.db.expanduser().resolve() if args.db is not None else _default_db_path()
    clock_override = parse_utc_iso(args.now) if args.now else None
    store = SqliteWalStore(db_path)
    service = BusService(
        bus=store,
        discovery=store,
        leases=store,
        sanitizer=RegexSanitizer(),
        clock=_SystemClock(clock_override),
        id_gen=_UuidIdGen(),
    )

    try:
        if args.command == "mcp":
            McpStdioServer(service).serve()
            return 0

        if args.command == "register":
            meta: dict[str, str] = {}
            for item in args.meta:
                if "=" in item:
                    k, _, v = item.partition("=")
                    meta[k] = v
            reg = service.register_cell(
                cell_id=args.cell,
                driver=args.driver,
                node_id=args.node,
                capabilities=args.roles,
                ttl_seconds=args.ttl,
                metadata=meta,
            )
            if as_json:
                print(json.dumps({"cell": cell_to_dict(reg)}, indent=2))
            else:
                print(f"Registered {reg.cell_id} (driver={reg.driver}, roles={','.join(reg.capabilities) or 'none'}, expires={reg.expires_at})")
            return 0

        if args.command == "heartbeat":
            reg = service.heartbeat_cell(cell_id=args.cell, ttl_seconds=args.ttl)
            if as_json:
                print(json.dumps({"cell": cell_to_dict(reg)}, indent=2))
            else:
                print(f"Heartbeat refreshed {reg.cell_id} (expires={reg.expires_at})")
            return 0

        if args.command == "deregister":
            removed = service.deregister_cell(cell_id=args.cell)
            if as_json:
                print(json.dumps({"cell_id": args.cell, "deregistered": removed}, indent=2))
            else:
                print(f"Deregistered {args.cell} (removed={removed})")
            return 0

        if args.command == "discover":
            cells = service.discover_cells(
                capability=args.role,
                active_only=not args.include_expired,
            )
            if as_json:
                print(json.dumps({"cells": [cell_to_dict(c) for c in cells]}, indent=2))
                return 0
            if not cells:
                print("No matching cells.")
                return 0
            for c in cells:
                print(f"- {c.cell_id} [driver={c.driver}] roles={','.join(c.capabilities) or 'none'} expires={c.expires_at}")
            return 0

        if args.command == "publish":
            uris = [_parse_uri_arg(u) for u in args.uris]
            env = service.publish(
                from_actor=args.from_actor,
                to=args.to,
                kind=args.kind,
                payload_summary=args.summary,
                parent_id=args.parent,
                trace_id=args.trace,
                ttl_hops=args.ttl_hops,
                context_uris=uris,
                budget=BudgetSpec(
                    max_cost_usd=args.max_cost,
                    max_wall_seconds=args.max_wall_seconds,
                ),
                telemetry=TelemetrySpec(
                    driver=args.driver,
                    model=args.model,
                    tokens_in=args.tokens_in,
                    tokens_out=args.tokens_out,
                    cost_usd=args.cost_usd,
                    tool_calls=tuple(args.tools),
                    duration_ms=args.duration_ms,
                    tokens_thinking=args.thinking_tokens,
                    tokens_cache_read=args.cache_read_tokens,
                    thinking_summary=args.thinking_summary,
                    thinking_uri=args.thinking_uri,
                ),
                fencing_resource=args.fencing_resource,
                fencing_epoch=args.fencing_epoch,
                max_attempts=args.max_attempts,
            )
            if as_json:
                print(json.dumps({"envelope": envelope_to_dict(env)}, indent=2))
            else:
                print(f"Published {env.id} (seq={env.seq_id}, trace={env.trace_id}, to={env.to}, ttl={env.ttl_hops}, status={env.status})")
            return 0

        if args.command == "claim":
            env = service.claim(
                claimant=args.actor,
                capabilities=args.roles or None,
                lease_seconds=args.lease_seconds,
                envelope_id=args.envelope_id,
            )
            if as_json:
                print(json.dumps({"envelope": envelope_to_dict(env) if env else None}, indent=2))
                return 0
            if env is None:
                print("No matching envelopes.")
                return 0
            print(f"Claimed {env.id} (seq={env.seq_id}, trace={env.trace_id}, from={env.from_actor}, to={env.to}, attempt={env.attempt_count}/{env.max_attempts})")
            print(f"  summary: {env.payload_summary}")
            return 0

        if args.command == "claim-renew":
            env = service.extend_claim(
                envelope_id=args.envelope_id,
                claimant=args.actor,
                lease_seconds=args.lease_seconds,
            )
            if as_json:
                print(json.dumps({"envelope": envelope_to_dict(env)}, indent=2))
            else:
                print(f"Extended claim on {env.id} (expires={env.claim_expires_at})")
            return 0

        if args.command == "ack":
            env = service.ack(envelope_id=args.envelope_id, claimant=args.actor)
            if as_json:
                print(json.dumps({"envelope": envelope_to_dict(env)}, indent=2))
            else:
                print(f"Acked {env.id} (status={env.status})")
            return 0

        if args.command == "nack":
            env = service.nack(
                envelope_id=args.envelope_id,
                claimant=args.actor,
                requeue=not args.no_requeue,
                reason=args.reason,
            )
            if as_json:
                print(json.dumps({"envelope": envelope_to_dict(env)}, indent=2))
            else:
                print(f"Nacked {env.id} (status={env.status}, reason={env.dead_letter_reason or 'requeued'})")
            return 0

        if args.command == "poll":
            envs = service.poll_topic(topic=args.topic, after_seq=args.after_seq, limit=args.limit)
            if as_json:
                print(json.dumps({"envelopes": [envelope_to_dict(e) for e in envs]}, indent=2))
                return 0
            if not envs:
                print("No topic envelopes.")
                return 0
            for e in envs:
                print(f"- seq={e.seq_id} {e.id} [{e.to}] from={e.from_actor}: {e.payload_summary}")
            return 0

        if args.command == "list":
            envs = service.list_envelopes(status=args.status, to=args.to, limit=args.limit)
            if as_json:
                print(json.dumps({"envelopes": [envelope_to_dict(e) for e in envs]}, indent=2))
                return 0
            if not envs:
                print("No envelopes.")
                return 0
            for e in envs:
                print(f"- seq={e.seq_id} {e.id} [{e.status}] {e.from_actor} -> {e.to} ({e.kind}, ttl={e.ttl_hops}): {e.payload_summary}")
            return 0

        if args.command == "trace":
            report = service.inspect_trace(args.trace_id)
            if as_json:
                print(json.dumps(trace_to_dict(report), indent=2))
                return 0
            print(
                f"Trace {report.trace_id}: {len(report.envelopes)} envelope(s) | "
                f"tokens={report.total_tokens_in}in/{report.total_tokens_out}out/{report.total_tokens_thinking}think | "
                f"duration={report.total_duration_ms}ms | "
                f"cost=${report.total_cost_usd:.6f} (cap=${report.max_cost_usd:.6f}) | "
                f"dlq={report.dead_letters}"
            )
            for e in report.envelopes:
                parent_str = e.parent_id or "ROOT"
                print(
                    f"  seq={e.seq_id} {e.id} (parent={parent_str}) [{e.status}] "
                    f"{e.from_actor} -> {e.to} ({e.kind}, ttl={e.ttl_hops}): {e.payload_summary}"
                )
            return 0

        if args.command == "lease":
            if args.lease_cmd == "acquire":
                outcome = service.acquire_lease(
                    resource=args.resource,
                    holder=args.holder,
                    mode=args.mode,
                    capacity=args.capacity,
                    ttl_seconds=args.ttl,
                    enqueue_on_block=not args.no_queue,
                )
                if as_json:
                    print(json.dumps(outcome_to_dict(outcome), indent=2))
                elif outcome.acquired and outcome.lease:
                    l = outcome.lease
                    print(f"Acquired {l.lease_id} ({l.mode} on {l.resource}, epoch={l.fencing_epoch}, expires={l.expires_at})")
                else:
                    print(f"Denied {args.mode} on {args.resource}: {outcome.reason} (blockers={','.join(outcome.blocking_holders) or 'none'})")
                return 0 if outcome.acquired else 2

            if args.lease_cmd == "renew":
                rec = service.renew_lease(lease_id=args.lease_id, holder=args.holder, ttl_seconds=args.ttl)
                if as_json:
                    print(json.dumps({"lease": lease_to_dict(rec)}, indent=2))
                else:
                    print(f"Renewed {rec.lease_id} (expires={rec.expires_at})")
                return 0

            if args.lease_cmd == "release":
                released = service.release_lease(lease_id=args.lease_id, holder=args.holder)
                if as_json:
                    print(json.dumps({"lease_id": args.lease_id, "released": released}, indent=2))
                else:
                    print(f"Released {args.lease_id} (released={released})")
                return 0

            if args.lease_cmd == "list":
                leases = service.list_leases(resource=args.resource, active_only=not args.include_expired)
                if as_json:
                    print(json.dumps({"leases": [lease_to_dict(l) for l in leases]}, indent=2))
                    return 0
                if not leases:
                    print("No leases.")
                    return 0
                for l in leases:
                    print(f"- {l.lease_id} [{l.mode}] {l.resource} holder={l.holder} epoch={l.fencing_epoch} expires={l.expires_at}")
                return 0

        parser.error(f"Unhandled command: {args.command}")
        return 2
    except (BusError, OSError, ValueError) as exc:
        print(f"agent-bus: error: {exc}", file=sys.stderr)
        return 2
    finally:
        store.close()
