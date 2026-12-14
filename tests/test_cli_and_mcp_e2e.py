"""TDD E2E tests for C10-C11: 2-harness handshake (cursor MCP <-> agent-bus <-> agy CLI + human) & MCP framing."""

from __future__ import annotations

import io
import json
import subprocess
import tempfile
import unittest
from pathlib import Path

from agent_bus.adapters.mcp_stdio import McpStdioServer
from fakes import make_test_service

MODULE_ROOT = Path(__file__).resolve().parents[1]
BUS_BIN = MODULE_ROOT / "bin" / "agent-bus"


def _run_cli(db_path: Path, *args: str, now: str | None = None) -> subprocess.CompletedProcess[str]:
    cmd = [str(BUS_BIN), "--db", str(db_path)]
    if now:
        cmd.extend(["--now", now])
    cmd.extend(args)
    return subprocess.run(cmd, capture_output=True, text=True, check=False, timeout=15)


class CliAndMcpE2ETests(unittest.TestCase):
    # C10: Full 2-harness vertical proof (cursor MCP <-> agent-bus <-> agy CLI + human approver)
    def test_c10_two_harness_handshake_and_causal_audit_dag(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "bus.sqlite"
            t0 = "2026-12-09T18:00:00Z"

            # 1. Cursor planner joins via live stdio MCP subprocess (`bin/agent-bus mcp`)
            mcp_requests = [
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {"protocolVersion": "2024-11-05"},
                },
                {"jsonrpc": "2.0", "method": "notifications/initialized"},
                {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {
                        "name": "bus_register",
                        "arguments": {
                            "cell_id": "cell:workstation/cursor-planner",
                            "driver": "cursor",
                            "capabilities": ["planner"],
                            "ttl_seconds": 600,
                        },
                    },
                },
                {
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": {
                        "name": "bus_publish",
                        "arguments": {
                            "from_actor": "cell:workstation/cursor-planner",
                            "to": "role:executor.ts",
                            "kind": "task",
                            "payload_summary": "Implement retry backoff and run tests",
                            "ttl_hops": 4,
                            "max_cost_usd": 0.50,
                            "context_uris": [
                                {"uri": "memory://notes/spec-001", "sha256": "deadbeef1234"}
                            ],
                            "telemetry": {"driver": "cursor", "model": "sonnet", "tokens_in": 900, "tokens_out": 200, "cost_usd": 0.005},
                        },
                    },
                },
            ]
            stdin_payload = "\n".join(json.dumps(r) for r in mcp_requests) + "\n"
            mcp_proc = subprocess.run(
                [str(BUS_BIN), "--db", str(db_path), "--now", t0, "mcp"],
                input=stdin_payload,
                capture_output=True,
                text=True,
                check=False,
                timeout=15,
            )
            self.assertEqual(mcp_proc.returncode, 0, msg=mcp_proc.stderr)
            mcp_responses = [json.loads(line) for line in mcp_proc.stdout.strip().splitlines()]
            self.assertEqual(len(mcp_responses), 3)  # notification produces no response
            pub_data = json.loads(mcp_responses[2]["result"]["content"][0]["text"])
            task_env = pub_data["envelope"]
            trace_id = task_env["trace_id"]

            # 2. Antigravity executor registers via CLI, discovers cells, claims task
            r_reg = _run_cli(
                db_path, "register",
                "--cell", "cell:workstation/agy-executor",
                "--driver", "agy",
                "--role", "executor.ts",
                "--json",
                now=t0,
            )
            self.assertEqual(r_reg.returncode, 0, msg=r_reg.stderr)

            r_disc = _run_cli(db_path, "discover", "--json", now=t0)
            self.assertEqual(r_disc.returncode, 0)
            discovered_ids = [c["cell_id"] for c in json.loads(r_disc.stdout)["cells"]]
            self.assertIn("cell:workstation/cursor-planner", discovered_ids)
            self.assertIn("cell:workstation/agy-executor", discovered_ids)

            r_claim = _run_cli(db_path, "claim", "--actor", "cell:workstation/agy-executor", "--json", now=t0)
            self.assertEqual(r_claim.returncode, 0)
            claimed = json.loads(r_claim.stdout)["envelope"]
            self.assertEqual(claimed["id"], task_env["id"])

            # 3. Acquire fenced WRITE lease + sandbox SLOT; verify competing writer is denied (exit 2)
            r_lease = _run_cli(
                db_path, "lease", "acquire",
                "--resource", "tree:demo-repo",
                "--holder", "cell:workstation/agy-executor",
                "--mode", "WRITE",
                "--ttl", "900",
                "--json",
                now=t0,
            )
            self.assertEqual(r_lease.returncode, 0, msg=r_lease.stderr)
            lease_obj = json.loads(r_lease.stdout)["lease"]
            self.assertEqual(lease_obj["fencing_epoch"], 1)

            r_comp = _run_cli(
                db_path, "lease", "acquire",
                "--resource", "tree:demo-repo",
                "--holder", "cell:workstation/cursor-planner",
                "--mode", "WRITE",
                "--json",
                now=t0,
            )
            self.assertEqual(r_comp.returncode, 2)
            self.assertFalse(json.loads(r_comp.stdout)["acquired"])

            r_slot = _run_cli(
                db_path, "lease", "acquire",
                "--resource", "pool:sandbox",
                "--holder", "cell:workstation/agy-executor",
                "--mode", "SLOT",
                "--capacity", "2",
                "--json",
                now=t0,
            )
            self.assertEqual(r_slot.returncode, 0)
            slot_id = json.loads(r_slot.stdout)["lease"]["lease_id"]

            # 4. Publish fenced approval_req child envelope -> release leases -> ack task
            r_app_req = _run_cli(
                db_path, "publish",
                "--from", "cell:workstation/agy-executor",
                "--to", "role:human.approver",
                "--kind", "approval_req",
                "--summary", "Tests green; ready to push branch",
                "--parent", task_env["id"],
                "--uri", "memory://artifacts/diff-001",
                "--fencing-resource", "tree:demo-repo",
                "--fencing-epoch", "1",
                "--tokens-in", "1800",
                "--tokens-out", "420",
                "--cost-usd", "0.015",
                "--driver", "agy",
                "--tool", "pytest",
                "--json",
                now=t0,
            )
            self.assertEqual(r_app_req.returncode, 0, msg=r_app_req.stderr)
            app_req_env = json.loads(r_app_req.stdout)["envelope"]
            self.assertEqual(app_req_env["ttl_hops"], 3)

            self.assertEqual(_run_cli(db_path, "lease", "release", lease_obj["lease_id"], "--holder", "cell:workstation/agy-executor", now=t0).returncode, 0)
            self.assertEqual(_run_cli(db_path, "lease", "release", slot_id, "--holder", "cell:workstation/agy-executor", now=t0).returncode, 0)
            self.assertEqual(_run_cli(db_path, "ack", task_env["id"], "--actor", "cell:workstation/agy-executor", now=t0).returncode, 0)

            # 5. Human claims approval_req and publishes approval_ack
            r_hclaim = _run_cli(
                db_path, "claim",
                "--actor", "human:operator",
                "--role", "human.approver",
                "--json",
                now=t0,
            )
            self.assertEqual(r_hclaim.returncode, 0)
            self.assertEqual(json.loads(r_hclaim.stdout)["envelope"]["id"], app_req_env["id"])

            r_hack = _run_cli(
                db_path, "publish",
                "--from", "human:operator",
                "--to", "cell:workstation/agy-executor",
                "--kind", "approval_ack",
                "--summary", "Approved",
                "--parent", app_req_env["id"],
                "--json",
                now=t0,
            )
            self.assertEqual(r_hack.returncode, 0)
            self.assertEqual(_run_cli(db_path, "ack", app_req_env["id"], "--actor", "human:operator", now=t0).returncode, 0)

            # 6. Inspect full 3-hop Causal Audit DAG via CLI
            r_trace = _run_cli(db_path, "trace", trace_id, "--json", now=t0)
            self.assertEqual(r_trace.returncode, 0)
            dag = json.loads(r_trace.stdout)
            self.assertEqual(len(dag["envelopes"]), 3)
            self.assertEqual(dag["total_tokens_in"], 2700)
            self.assertEqual(dag["total_tokens_out"], 620)
            self.assertAlmostEqual(dag["total_cost_usd"], 0.02, places=6)
            self.assertEqual(dag["dead_letters"], 0)
            self.assertIsNone(dag["envelopes"][0]["parent_id"])
            self.assertEqual(dag["envelopes"][1]["parent_id"], task_env["id"])
            self.assertEqual(dag["envelopes"][2]["parent_id"], app_req_env["id"])

    # C11: MCP dual framing (Content-Length + newline) and structured isError resilience
    def test_c11_mcp_dual_framing_and_error_resilience(self) -> None:
        svc, store, _, _ = make_test_service()
        try:
            server = McpStdioServer(svc)

            # Content-Length framed request with invalid actor ID -> returns isError: true without crashing
            bad_req = json.dumps(
                {
                    "jsonrpc": "2.0",
                    "id": 10,
                    "method": "tools/call",
                    "params": {
                        "name": "bus_publish",
                        "arguments": {
                            "from_actor": "invalid-actor",
                            "to": "role:executor",
                            "kind": "task",
                            "payload_summary": "test",
                        },
                    },
                }
            ).encode("utf-8")
            ping_req = json.dumps({"jsonrpc": "2.0", "id": 11, "method": "ping"}).encode("utf-8")

            in_buf = io.BytesIO(
                f"Content-Length: {len(bad_req)}\r\n\r\n".encode("ascii") + bad_req + ping_req + b"\n"
            )
            out_buf = io.BytesIO()
            server.serve(stdin=in_buf, stdout=out_buf)

            raw_out = out_buf.getvalue().decode("utf-8")
            self.assertTrue(raw_out.startswith("Content-Length:"))
            _, _, rest = raw_out.partition("\r\n\r\n")
            first_obj, idx = json.JSONDecoder().raw_decode(rest)
            self.assertEqual(first_obj["id"], 10)
            self.assertTrue(first_obj["result"]["isError"])
            err_payload = json.loads(first_obj["result"]["content"][0]["text"])
            self.assertEqual(err_payload["error"], "AddressValidationError")

            # Second newline-delimited ping still succeeded cleanly on the same stream
            second_obj = json.loads(rest[idx:].strip())
            self.assertEqual(second_obj["id"], 11)
            self.assertEqual(second_obj["result"], {})
        finally:
            store.close()

    # C12: Explicit JSON null optional fields & bad numeric types handled safely
    def test_c12_mcp_null_optional_fields_and_bad_types_do_not_crash(self) -> None:
        svc, store, _, _ = make_test_service()
        try:
            server = McpStdioServer(svc)

            r_reg = server.handle_request(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": {
                        "name": "bus_register",
                        "arguments": {
                            "cell_id": "cell:ws/cursor-null-test",
                            "driver": "cursor",
                            "capabilities": ["planner"],
                            "ttl_seconds": None,
                            "node_id": None,
                        },
                    },
                }
            )
            assert r_reg is not None
            self.assertFalse(r_reg["result"]["isError"])

            r_disc = server.handle_request(
                {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {
                        "name": "bus_discover",
                        "arguments": {"capability": None, "active_only": None},
                    },
                }
            )
            assert r_disc is not None
            self.assertFalse(r_disc["result"]["isError"])
            self.assertEqual(len(json.loads(r_disc["result"]["content"][0]["text"])["cells"]), 1)

            r_pub = server.handle_request(
                {
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": {
                        "name": "bus_publish",
                        "arguments": {
                            "from_actor": "cell:ws/cursor-null-test",
                            "to": "role:planner",
                            "kind": "task",
                            "payload_summary": "null-safe test",
                            "parent_id": None,
                            "max_attempts": None,
                            "max_cost_usd": None,
                            "telemetry": {"tokens_in": None, "cost_usd": None},
                        },
                    },
                }
            )
            assert r_pub is not None
            self.assertFalse(r_pub["result"]["isError"])
            env_id = json.loads(r_pub["result"]["content"][0]["text"])["envelope"]["id"]

            r_claim = server.handle_request(
                {
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "tools/call",
                    "params": {
                        "name": "bus_claim",
                        "arguments": {
                            "claimant": "cell:ws/cursor-null-test",
                            "capabilities": None,
                            "lease_seconds": None,
                        },
                    },
                }
            )
            assert r_claim is not None
            self.assertFalse(r_claim["result"]["isError"])

            r_ack = server.handle_request(
                {
                    "jsonrpc": "2.0",
                    "id": 5,
                    "method": "tools/call",
                    "params": {
                        "name": "bus_ack",
                        "arguments": {
                            "envelope_id": env_id,
                            "claimant": "cell:ws/cursor-null-test",
                            "status": None,
                            "requeue": None,
                            "reason": None,
                        },
                    },
                }
            )
            assert r_ack is not None
            self.assertFalse(r_ack["result"]["isError"])
            self.assertEqual(
                json.loads(r_ack["result"]["content"][0]["text"])["envelope"]["status"], "acked"
            )

            r_lease = server.handle_request(
                {
                    "jsonrpc": "2.0",
                    "id": 6,
                    "method": "tools/call",
                    "params": {
                        "name": "bus_lease",
                        "arguments": {
                            "action": "acquire",
                            "resource": "lock:null-test",
                            "holder": "cell:ws/cursor-null-test",
                            "mode": None,
                            "capacity": None,
                            "ttl_seconds": None,
                            "enqueue_on_block": None,
                        },
                    },
                }
            )
            assert r_lease is not None
            self.assertFalse(r_lease["result"]["isError"])
            self.assertTrue(json.loads(r_lease["result"]["content"][0]["text"])["acquired"])

            # Bad numeric type returns isError: true rather than crashing
            r_bad = server.handle_request(
                {
                    "jsonrpc": "2.0",
                    "id": 7,
                    "method": "tools/call",
                    "params": {
                        "name": "bus_register",
                        "arguments": {
                            "cell_id": "cell:ws/cursor-null-test",
                            "driver": "cursor",
                            "ttl_seconds": "not-an-int",
                        },
                    },
                }
            )
            assert r_bad is not None
            self.assertTrue(r_bad["result"]["isError"])
            self.assertEqual(
                json.loads(r_bad["result"]["content"][0]["text"])["error"], "ValueError"
            )
        finally:
            store.close()

    def test_p5_cli_ping_pong_exits_2_and_records_dead_letter_in_trace(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "bus.sqlite"
            cur_id: str | None = None
            trace_id: str = ""
            destinations = ["role:executor", "role:verifier", "role:executor", "role:verifier", "role:executor"]
            for idx, dest in enumerate(destinations):
                argv = [
                    "--json", "publish",
                    "--from", f"cell:ws/actor-{idx % 2}",
                    "--to", dest,
                    "--kind", "task",
                    "--summary", f"hop {idx}",
                ]
                if cur_id is not None:
                    argv.extend(["--parent", cur_id])
                proc = _run_cli(db, *argv)
                self.assertEqual(proc.returncode, 0, proc.stderr)
                env = json.loads(proc.stdout)["envelope"]
                cur_id = env["id"]
                trace_id = env["trace_id"]

            # Hop 6 back to role:verifier must fail closed with exit 2 and dead-letter in trace
            assert cur_id is not None
            proc = _run_cli(
                db,
                "--json", "publish",
                "--from", "cell:ws/actor-1",
                "--to", "role:verifier",
                "--kind", "task",
                "--summary", "hop 5 ping-pong",
                "--parent", cur_id,
            )
            self.assertEqual(proc.returncode, 2)
            self.assertIn("ping_pong_loop", proc.stderr)

            tr = _run_cli(db, "--json", "trace", trace_id)
            self.assertEqual(tr.returncode, 0, tr.stderr)
            report = json.loads(tr.stdout)
            self.assertEqual(report["dead_letters"], 1)
            self.assertIn("ping_pong_loop", report["envelopes"][-1]["dead_letter_reason"])

    def test_cli_claim_by_specific_envelope_id_out_of_order(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "bus.sqlite"
            p1 = _run_cli(
                db, "--json", "publish",
                "--from", "cell:ws/w", "--to", "role:human.approver",
                "--kind", "approval_req", "--summary", "first",
            )
            p2 = _run_cli(
                db, "--json", "publish",
                "--from", "cell:ws/w", "--to", "role:human.approver",
                "--kind", "approval_req", "--summary", "second",
            )
            e1 = json.loads(p1.stdout)["envelope"]["id"]
            e2 = json.loads(p2.stdout)["envelope"]["id"]

            c2 = _run_cli(
                db, "--json", "claim",
                "--actor", "human:operator", "--role", "human.approver", "--id", e2,
            )
            self.assertEqual(c2.returncode, 0, c2.stderr)
            self.assertEqual(json.loads(c2.stdout)["envelope"]["id"], e2)

            # e1 remains ready and claimable
            c1 = _run_cli(
                db, "--json", "claim",
                "--actor", "human:operator", "--role", "human.approver",
            )
            self.assertEqual(c1.returncode, 0, c1.stderr)
            self.assertEqual(json.loads(c1.stdout)["envelope"]["id"], e1)

    def test_cli_telemetry_duration_and_thinking_roundtrip(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "bus.sqlite"
            secret = "sk-ant-" + "1234567890abcdefghijklmnop"
            too_long = _run_cli(
                db, "--json", "publish",
                "--from", "cell:ws/exec", "--to", "role:verifier",
                "--kind", "task", "--summary", "too long thinking",
                "--thinking-summary", "x" * 501,
            )
            self.assertEqual(too_long.returncode, 2)

            pub = _run_cli(
                db, "--json", "publish",
                "--from", "cell:ws/exec", "--to", "role:verifier",
                "--kind", "task", "--summary", "done",
                "--driver", "prompt", "--model", "gemini-4-neon-medium",
                "--tokens-in", "1200", "--tokens-out", "350",
                "--duration-ms", "4250", "--thinking-tokens", "900",
                "--cache-read-tokens", "800",
                "--thinking-summary", f"2 steps with secret {secret}",
                "--thinking-uri", "file://var/artifacts/env_1-thinking.json#sha256=abcd",
            )
            self.assertEqual(pub.returncode, 0, pub.stderr)
            env = json.loads(pub.stdout)["envelope"]
            tel = env["telemetry"]
            self.assertEqual(tel["duration_ms"], 4250)
            self.assertEqual(tel["tokens_thinking"], 900)
            self.assertEqual(tel["tokens_cache_read"], 800)
            self.assertNotIn(secret, tel["thinking_summary"])
            self.assertIn("[REDACTED:API_KEY]", tel["thinking_summary"])
            self.assertLessEqual(len(tel["thinking_summary"]), 500)
            self.assertEqual(tel["thinking_uri"], "file://var/artifacts/env_1-thinking.json#sha256=abcd")

            tr = _run_cli(db, "--json", "trace", env["trace_id"])
            self.assertEqual(tr.returncode, 0, tr.stderr)
            report = json.loads(tr.stdout)
            self.assertEqual(report["total_duration_ms"], 4250)
            self.assertEqual(report["total_tokens_thinking"], 900)
            self.assertEqual(report["total_tokens_cache_read"], 800)


if __name__ == "__main__":
    unittest.main()
