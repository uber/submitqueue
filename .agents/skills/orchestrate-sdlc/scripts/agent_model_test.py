#!/usr/bin/env python3
"""Behavioral tests for strictly bound runtime model capture."""

import contextlib
import io
import json
from pathlib import Path
import tempfile
import unittest

from agent_model import main, read_agent_model


THREAD = "11111111-2222-4333-8444-555555555555"
PARENT = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
AGENT = "/root/example"


def record(kind, payload, at="2026-11-25T10:00:00Z"):
    return {"timestamp": at, "ordinal": 0, "type": kind, "payload": payload}


def session(**fields):
    payload = {
        "id": THREAD, "timestamp": "2026-11-25T10:00:00Z", "cli_version": "0.174.0",
        "model_provider": "example",
        "source": {"subagent": {"thread_spawn": {"agent_path": AGENT, "parent_thread_id": PARENT}}},
    }
    payload.update(fields)
    return record("session_meta", payload)


def turn(model, at="2026-11-25T10:01:00Z", turn_id="own-turn"):
    return record("turn_context", {"model": model, "turn_id": turn_id}, at)


class AgentModelTest(unittest.TestCase):
    def write_rollout(self, root, records):
        path = Path(root) / f"rollout-2026-11-25T10-00-00-{THREAD}.jsonl"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("\n".join(json.dumps(r) if isinstance(r, dict) else r for r in records) + "\n")
        return path

    def test_latest_actual_own_turn_wins_without_parent_or_prompt_inference(self):
        with tempfile.TemporaryDirectory() as root:
            path = self.write_rollout(root, [
                session(), session(id=PARENT, source="cli"),
                turn("parent-default", "2026-11-25T09:59:00Z"),
                "not JSON: conversation records are not decoded",
                turn("model-a"), turn("model-b", "2026-11-25T10:02:00Z", "new-turn"),
            ])
            original = path.read_bytes()
            result = read_agent_model(path, THREAD, AGENT, PARENT)
            self.assertEqual(result["model"], "model-b")
            self.assertEqual(result["turn_id"], "new-turn")
            self.assertEqual([r["model"] for r in result["model_history"]], ["model-a", "model-b"])
            self.assertEqual(result["thread_id"], THREAD)
            self.assertEqual(path.read_bytes(), original)
            self.assertNotIn("parent-default", json.dumps(result))

    def test_identity_mismatch_never_supplies_a_model(self):
        for fields, expected_agent, expected_parent in [
            ({"id": PARENT}, AGENT, PARENT),
            ({}, "/root/another-agent", PARENT),
            ({}, AGENT, THREAD),
            ({"source": "cli"}, AGENT, PARENT),
            ({"source": {"subagent": "not a binding"}}, AGENT, PARENT),
            ({"parent_thread_id": THREAD}, AGENT, PARENT),
            ({"attached_thread": True}, AGENT, PARENT),
        ]:
            with self.subTest(fields=fields, agent=expected_agent, parent=expected_parent):
                with tempfile.TemporaryDirectory() as root:
                    path = self.write_rollout(root, [session(**fields), turn("model-a")])
                    with self.assertRaises(ValueError):
                        read_agent_model(path, THREAD, expected_agent, expected_parent)

    def test_missing_or_unknown_own_turn_does_not_reuse_old_or_inherited_model(self):
        for records in [
            [session()],
            [session(), turn("parent", "2026-11-25T09:59:00Z")],
            [session(), turn("model-a"), turn(None, "2026-11-25T10:02:00Z")],
        ]:
            with self.subTest(records=records), tempfile.TemporaryDirectory() as root:
                with self.assertRaises(ValueError):
                    read_agent_model(self.write_rollout(root, records), THREAD, AGENT, PARENT)

    def test_cli_locates_only_the_requested_thread_and_rejects_ambiguity(self):
        with tempfile.TemporaryDirectory() as root:
            self.write_rollout(Path(root) / "sessions/one", [session(), turn("model-a")])
            args = ["--codex-home", root, "--thread-id", THREAD, "--agent-path", AGENT, "--parent-thread-id", PARENT]
            with contextlib.redirect_stdout(io.StringIO()) as output:
                self.assertEqual(main(args), 0)
            self.assertEqual(json.loads(output.getvalue())["model"], "model-a")
            self.write_rollout(Path(root) / "sessions/two", [session(), turn("model-b")])
            with contextlib.redirect_stdout(io.StringIO()) as output:
                self.assertEqual(main(args), 1)
            self.assertIsNone(json.loads(output.getvalue())["model"])


if __name__ == "__main__":
    unittest.main()
