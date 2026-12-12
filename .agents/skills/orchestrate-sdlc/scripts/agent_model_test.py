#!/usr/bin/env python3
"""Behavioral tests for strictly bound runtime model capture."""

import contextlib
import io
import json
from pathlib import Path
import tempfile
import unittest

from agent_model import main, read_agent_model, read_claude_agent_model


THREAD = "11111111-2222-4333-8444-555555555555"
PARENT = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
AGENT = "/root/example"


def record(kind, payload, at="2026-11-25T10:00:00Z"):
    return {"timestamp": at, "type": kind, "payload": payload}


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
        path.write_text("\n".join(json.dumps({
            "timestamp": r["timestamp"], "ordinal": r.get("ordinal", index),
            "type": r["type"], "payload": r["payload"],
        }) if isinstance(r, dict) else r for index, r in enumerate(records)) + "\n")
        return path

    def test_latest_actual_own_turn_wins_without_parent_or_prompt_inference(self):
        with tempfile.TemporaryDirectory() as root:
            path = self.write_rollout(root, [
                session(forked_from_id=PARENT, subagent_history_start_ordinal=4), session(id=PARENT, source="cli"),
                turn("parent-default", "2026-11-25T10:05:00Z"),
                "not JSON: conversation records are not decoded",
                turn("model-a"), turn("model-b", "2026-11-25T10:02:00Z", "new-turn"),
            ])
            original = path.read_bytes()
            result = read_agent_model(path, THREAD, AGENT, PARENT)
            self.assertEqual(result["model"], "model-b")
            self.assertEqual(result["turn_id"], "new-turn")
            self.assertEqual([r["model"] for r in result["model_history"]], ["model-a", "model-b"])
            self.assertEqual(result["thread_id"], THREAD)
            self.assertEqual(result["own_history_start_ordinal"], 4)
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
            [session(forked_from_id=PARENT, subagent_history_start_ordinal=3), session(id=PARENT, source="cli"), turn("parent", "2026-11-25T10:05:00Z")],
            [session(), turn("model-a"), turn(None, "2026-11-25T10:02:00Z")],
        ]:
            with self.subTest(records=records), tempfile.TemporaryDirectory() as root:
                with self.assertRaises(ValueError):
                    read_agent_model(self.write_rollout(root, records), THREAD, AGENT, PARENT)

    def test_conflicting_or_unproven_history_never_attributes_another_model(self):
        for records in [
            [session(forked_from_id=PARENT), turn("unproven-parent")],
            [session(subagent_history_start_ordinal=True), turn("unproven")],
            [session(history_base={"thread_id": PARENT, "ordinal": 8}), turn("unproven")],
            [session(), turn("own"), session(id=PARENT, source="cli"), turn("foreign")],
            [session(), turn("own"), {**turn("unknown-newest"), "ordinal": None}],
            [session(), turn("own"), {**turn("out-of-order"), "ordinal": 1}],
        ]:
            with self.subTest(records=records), tempfile.TemporaryDirectory() as root:
                with self.assertRaises(ValueError):
                    read_agent_model(self.write_rollout(root, records), THREAD, AGENT, PARENT)

    def test_fresh_unforked_agent_needs_no_fabricated_boundary(self):
        with tempfile.TemporaryDirectory() as root:
            path = self.write_rollout(root, [session(), turn("model-a"), session(), turn("model-b")])
            result = read_agent_model(path, THREAD, AGENT, PARENT)
            self.assertEqual(result["model"], "model-b")
            self.assertIsNone(result["own_history_start_ordinal"])
            self.assertEqual(result["history_ownership"], "fresh_unforked_thread")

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


class ClaudeAgentModelTest(unittest.TestCase):
    child = "child-agent"
    call = "toolu-probe"
    first_model = "claude-opus-4-7"
    last_model = "claude-sonnet-4-6"

    def result(self):
        return {
            "hook_event_name": "PostToolUse", "session_id": PARENT,
            "tool_name": "Agent", "tool_use_id": self.call,
            "tool_input": {"model": "haiku", "name": AGENT},
            "tool_response": {
                "status": "completed", "agentId": self.child,
                "resolvedModel": self.first_model,
                "modelsUsed": [self.first_model, self.last_model],
            },
        }

    def capture(self, root, event):
        path = Path(root) / "agent-result.json"
        path.write_text(json.dumps(event))
        return path

    def read(self, path):
        return read_claude_agent_model(path, self.child, AGENT, PARENT, self.call)

    def test_completed_result_uses_actual_execution_order_not_requested_or_parent_models(self):
        event = self.result()
        event["model"] = "parent-model"
        event["agent_id"] = "parent-agent"
        event["tool_response"]["modelsUsed"] = [self.first_model, self.first_model, self.last_model, self.first_model]
        with tempfile.TemporaryDirectory() as root:
            result = self.read(self.capture(root, event))
        self.assertEqual(result["model"], self.first_model)
        self.assertEqual([entry["model"] for entry in result["model_history"]], [self.first_model, self.last_model, self.first_model])
        self.assertTrue(result["models_used_complete"])
        self.assertEqual(result["observation"], "completed_execution")
        self.assertNotIn("haiku", json.dumps(result))
        self.assertNotIn("parent-model", json.dumps(result))

    def test_legacy_completed_result_retains_actual_start_model_without_inventing_history(self):
        event = self.result()
        del event["tool_response"]["modelsUsed"]
        with tempfile.TemporaryDirectory() as root:
            path = self.capture(root, event)
            original = path.read_bytes()
            result = self.read(path)
            self.assertEqual(path.read_bytes(), original)
        self.assertEqual(result["model"], self.first_model)
        self.assertEqual(result["observation"], "completed_start_model")
        self.assertFalse(result["models_used_complete"])
        self.assertEqual(result["model_history"], [])

    def test_background_result_is_a_transition_observation_not_complete_execution(self):
        for used in [None, [self.first_model]]:
            with self.subTest(used=used), tempfile.TemporaryDirectory() as root:
                event = self.result()
                event["tool_response"].update(status="async_launched", resolvedModel=self.last_model)
                if used is None:
                    del event["tool_response"]["modelsUsed"]
                else:
                    event["tool_response"]["modelsUsed"] = used
                result = self.read(self.capture(root, event))
                self.assertEqual(result["model"], self.last_model)
                self.assertEqual(result["observation"], "background_transition")
                self.assertFalse(result["models_used_complete"])

    def test_result_binding_is_exact_for_session_call_and_returned_child(self):
        for field, value in [
            ("session_id", "another-session"), ("tool_use_id", "another-call"),
            ("tool_name", "Read"), ("hook_event_name", "PreToolUse"),
            ("agentId", "another-child"), ("name", "another-agent"),
        ]:
            with self.subTest(field=field), tempfile.TemporaryDirectory() as root:
                event = self.result()
                container = event["tool_response"] if field == "agentId" else event["tool_input"] if field == "name" else event
                container[field] = value
                with self.assertRaises(ValueError):
                    self.read(self.capture(root, event))

    def test_failed_or_malformed_model_metadata_never_falls_back_to_parent_or_input(self):
        for changes in [
            {"status": "error_max_budget_usd"}, {"resolvedModel": None},
            {"resolvedModel": "sonnet"}, {"resolvedModel": "inherit"},
            {"resolvedModel": "<synthetic>"}, {"modelsUsed": None},
            {"modelsUsed": []}, {"modelsUsed": [self.first_model, "unknown"]},
        ]:
            with self.subTest(changes=changes), tempfile.TemporaryDirectory() as root:
                event = self.result()
                event.update(model=self.first_model, resolvedModel=self.first_model)
                event["tool_response"].update(changes)
                with self.assertRaises(ValueError):
                    self.read(self.capture(root, event))

    def test_explicit_claude_cli_path_is_read_only_and_does_not_require_codex_arguments(self):
        with tempfile.TemporaryDirectory() as root:
            event = self.result()
            del event["tool_input"]
            path = self.capture(root, event)
            original = path.read_bytes()
            with contextlib.redirect_stdout(io.StringIO()) as output:
                result = main([
                    "--runtime", "claude-code", "--agent-path", AGENT,
                    "--claude-result", str(path), "--agent-id", self.child,
                    "--parent-session-id", PARENT, "--tool-use-id", self.call,
                ])
            self.assertEqual(result, 0)
            self.assertEqual(json.loads(output.getvalue())["model"], self.last_model)
            self.assertEqual(path.read_bytes(), original)


if __name__ == "__main__":
    unittest.main()
