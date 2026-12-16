#!/usr/bin/env python3
"""Completion, manual override, and history-preserving archive behavior."""

import copy
from datetime import datetime, timedelta, timezone
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from agent_control import control_agent, deadline_status, main
from watch_control import format_timestamp


NOW = datetime(2026, 12, 9, tzinfo=timezone.utc)


def ledger(role="developer"):
    return {
        "watch": {"phase": "stopped", "run_id": "old"},
        "agents": {
            "worker": {
                "role": role, "state": "idle", "prs": [1, 2], "diffs": ["D3"],
                "model": "actual-model", "artifacts": {"report": {"path": "/tmp/report.md"}},
                "worktree": "/tmp/dirty-unpublished-work",
                "completion_inventory": {
                    "complete": True, "at": format_timestamp(NOW),
                    "pending_work": [], "changes": ["1", "2", "D3"],
                },
            },
            "reviewer": {"role": "reviewer", "state": "working", "reviews": "worker"},
        },
        "prs": {"1": {"owner": "worker"}, "2": {"owner": "worker"}},
    }


def facts(now=NOW):
    return {
        "observed_at": format_timestamp(now), "valid_until": format_timestamp(now + timedelta(minutes=1)),
        "changes": {key: {"state": status, "ref": f"state receipt {key}"} for key, status in [("1", "MERGED"), ("2", "CLOSED_UNMERGED"), ("D3", "CLOSED_UNMERGED")]},
        "agents": {"worker": {"quiescent": True, "in_flight": [], "ref": "actual harness status"}},
    }


def control(state, command, now=NOW, **kwargs):
    return control_agent(state, "worker", command, now, "actual operator instruction or evidence", **kwargs)[0]


class AgentControlTest(unittest.TestCase):
    def test_automatic_all_prs_and_diffs_must_be_terminal(self):
        for role in ("developer", "implementer", "reviewer"):
            with self.subTest(role=role):
                state = ledger(role)
                original = copy.deepcopy(state)
                result = control(state, "RECONCILE", facts=facts())
                self.assertEqual(result["agents"]["worker"]["state"], "done")
                self.assertEqual(state, original)
                observed = facts()
                observed["changes"]["D3"]["state"] = "OPEN"
                reopened = control(result, "RECONCILE", facts=observed)
                self.assertEqual(reopened["agents"]["worker"]["state"], "idle")
                self.assertEqual(len(reopened["agents"]["worker"]["completion"]["history"]), 1)

    def test_missing_empty_or_incomplete_inventory_is_not_vacuously_done(self):
        for inventory in (None, {}, {"complete": True, "at": format_timestamp(NOW), "pending_work": [], "changes": []}):
            state = ledger()
            state["agents"]["worker"]["completion_inventory"] = inventory
            self.assertNotEqual(control(state, "RECONCILE", facts=facts())["agents"]["worker"]["state"], "done")
        for missing in ("2", "D3"):
            state = ledger()
            state["agents"]["worker"]["completion_inventory"]["changes"].remove(missing)
            self.assertNotEqual(control(state, "RECONCILE", facts=facts())["agents"]["worker"]["state"], "done")
        state = ledger()
        state["agents"]["worker"]["prs"] = [1]
        state["agents"]["worker"]["completion_inventory"]["changes"] = ["1", "D3"]
        self.assertNotEqual(control(state, "RECONCILE", facts=facts())["agents"]["worker"]["state"], "done")

    def test_pending_followup_and_new_assignment_prevent_automatic_done(self):
        for change in ("pending", "new"):
            state = ledger()
            if change == "pending":
                state["agents"]["worker"]["completion_inventory"]["pending_work"] = ["unpublished follow-up"]
            else:
                state["agents"]["worker"]["active_assignment"] = {"created_at": format_timestamp(NOW + timedelta(seconds=1))}
            result = control(state, "RECONCILE", now=NOW + timedelta(seconds=2), facts=facts(NOW + timedelta(seconds=2)))
            self.assertNotEqual(result["agents"]["worker"]["state"], "done")

    def test_investigator_dispatch_not_child_merge_and_replacement_stays_pending(self):
        state = ledger("investigator")
        state["issues"] = {"ITEM": {"investigation_owner": "worker"}}
        inventory = state["agents"]["worker"]["completion_inventory"]
        inventory["spec_items"] = {
            "ITEM": {"state": "dispatched", "implementer": "coder", "ref": "dispatch instruction"},
            "OTHER": {"state": "rejected", "ref": "actual user rejection"},
        }
        state["agents"]["coder"] = {"role": "implementer", "state": "working", "prs": [4]}
        result = control(state, "RECONCILE", facts=facts())
        self.assertEqual(result["agents"]["worker"]["state"], "done")
        for item in (
            {"state": "specified; implementation not dispatched"},
            {"state": "rejected"},
            {"state": "dispatched", "implementer": "unknown", "ref": "dispatch"},
        ):
            inventory["spec_items"]["REPLACEMENT"] = item
            self.assertNotEqual(control(state, "RECONCILE", facts=facts())["agents"]["worker"]["state"], "done")
        inventory["spec_items"] = {"OTHER": {"state": "rejected", "ref": "user"}}
        self.assertNotEqual(control(state, "RECONCILE", facts=facts())["agents"]["worker"]["state"], "done")

    def test_investigator_dispatch_accepts_developer_key_and_rejects_conflicting_fields(self):
        for dispatch, done in (
            ({"developer": "D-task"}, True),
            ({"implementer": "legacy-coder"}, True),
            ({"developer": "D-task", "implementer": "D-task"}, True),
            ({"developer": "D-task", "implementer": "legacy-coder"}, False),
            ({"developer": None, "implementer": "legacy-coder"}, False),
            ({"developer": "reviewer"}, False),
        ):
            with self.subTest(dispatch=dispatch):
                state = ledger("investigator")
                state["agents"].update({"D-task": {"role": "developer"}, "legacy-coder": {"role": "implementer"}})
                state["agents"]["worker"]["completion_inventory"]["spec_items"] = {
                    "ITEM": {"state": "dispatched", "ref": "dispatch receipt", **dispatch},
                }
                result = control(state, "RECONCILE", facts=facts())
                self.assertEqual(result["agents"]["worker"]["state"] == "done", done)
                self.assertEqual(result["agents"]["D-task"], state["agents"]["D-task"])
                self.assertEqual(result["agents"]["legacy-coder"], state["agents"]["legacy-coder"])

    def test_manual_done_overrides_open_pr_missing_spec_and_role(self):
        for role in ("developer", "implementer", "investigator", "dispatcher"):
            state = ledger(role)
            state["agents"]["worker"].pop("completion_inventory")
            result = control(state, "DONE")
            result = control(result, "RECONCILE", facts=facts())
            self.assertEqual(result["agents"]["worker"]["state"], "done")
            cycle = result["agents"]["worker"]["completion"]["cycle"]["id"]
            archived = control(result, "ARCHIVE", facts=facts(), cycle_id=cycle)
            self.assertTrue(archived["agents"]["worker"]["archived"])
            self.assertEqual(archived["prs"], state["prs"])
            self.assertEqual(archived["watch"], state["watch"])
            self.assertEqual(archived["agents"]["reviewer"], state["agents"]["reviewer"])

    def test_undone_persists_unarchives_preserves_cycle_then_auto_starts_new_cycle(self):
        done = control(ledger(), "DONE")
        old_cycle = done["agents"]["worker"]["completion"]["cycle"]["id"]
        archived = control(done, "ARCHIVE", facts=facts(), cycle_id=old_cycle)
        idle = control(archived, "UNDONE", now=NOW + timedelta(seconds=1))
        agent = idle["agents"]["worker"]
        self.assertEqual(agent["state"], "idle")
        self.assertFalse(agent["archived"])
        self.assertNotIn("cycle", agent["completion"])
        self.assertEqual(agent["completion"]["history"][0]["id"], old_cycle)
        self.assertIn("archived_at", agent["completion"]["history"][0])
        self.assertEqual(control(idle, "RECONCILE", facts=facts()), idle)
        again = control(idle, "AUTO", now=NOW + timedelta(seconds=2), facts=facts(NOW + timedelta(seconds=2)))
        self.assertNotEqual(again["agents"]["worker"]["completion"]["cycle"]["id"], old_cycle)
        self.assertEqual(again["agents"]["worker"]["state"], "done")
        with self.assertRaisesRegex(ValueError, "stale"):
            control(again, "ARCHIVE", facts=facts(), cycle_id=old_cycle)

    def test_repeated_done_reconcile_archive_do_not_reset_clock(self):
        result = control(ledger(), "RECONCILE", facts=facts())
        cycle = copy.deepcopy(result["agents"]["worker"]["completion"]["cycle"])
        self.assertEqual(cycle["archive_by"], format_timestamp(NOW + timedelta(days=7)))
        later = NOW + timedelta(days=6)
        self.assertEqual(control(result, "RECONCILE", now=later, facts=facts(later)), result)
        result = control(result, "DONE", now=later)
        self.assertEqual(result["agents"]["worker"]["completion"]["cycle"], cycle)
        self.assertEqual(result["agents"]["worker"]["completion"]["override_ref"], "actual operator instruction or evidence")
        self.assertEqual(result["agents"]["worker"]["completion"]["override_at"], format_timestamp(later))
        result = control(result, "ARCHIVE", now=later, facts=facts(later), cycle_id=cycle["id"])
        self.assertEqual(control(result, "ARCHIVE", now=later, cycle_id=cycle["id"]), result)

    def test_distinct_repeat_override_references_are_preserved_without_restarting_cycle(self):
        for command in ("DONE", "UNDONE"):
            with self.subTest(command=command):
                first, _ = control_agent(ledger(), "worker", command, NOW, "instruction A")
                cycle = copy.deepcopy(first["agents"]["worker"]["completion"].get("cycle"))
                second, _ = control_agent(first, "worker", command, NOW + timedelta(hours=1), "instruction B")
                completion = second["agents"]["worker"]["completion"]
                self.assertEqual(completion.get("cycle"), cycle)
                self.assertEqual(completion["override_ref"], "instruction B")
                self.assertEqual(completion["override_at"], format_timestamp(NOW + timedelta(hours=1)))
                self.assertEqual(completion["override_history"][0]["ref"], "instruction A")
                repeated, _ = control_agent(second, "worker", command, NOW + timedelta(hours=2), "instruction B")
                self.assertEqual(repeated, second)

    def test_automatic_archive_rechecks_all_ownership_and_completion_facts(self):
        done = control(ledger(), "RECONCILE", facts=facts())
        cycle = done["agents"]["worker"]["completion"]["cycle"]["id"]
        for change in ("pending", "new_owned", "open", "unknown"):
            changed, observed = copy.deepcopy(done), facts()
            if change == "pending":
                changed["agents"]["worker"]["completion_inventory"]["pending_work"] = ["new follow-up"]
            elif change == "new_owned":
                changed["prs"]["4"] = {"owner": "worker"}
            elif change == "open":
                observed["changes"]["D3"]["state"] = "OPEN"
            else:
                del observed["changes"]["D3"]
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "automatic completion unverified"):
                control(changed, "ARCHIVE", facts=observed, cycle_id=cycle)

    def test_unknown_pr_facts_do_not_erase_existing_automatic_done_cycle(self):
        done = control(ledger(), "RECONCILE", facts=facts())
        observed = facts()
        del observed["changes"]["D3"]
        self.assertEqual(control(done, "RECONCILE", facts=observed), done)
        done["agents"]["worker"]["completion"]["override"] = "done"
        done["agents"]["worker"].pop("completion_inventory")
        automatic = control(done, "AUTO", facts=observed)
        self.assertEqual(automatic["agents"]["worker"]["state"], "idle")

    def test_archive_requires_current_quiescence_not_terminal_prs_or_minimum_age(self):
        done = control(ledger(), "DONE")
        cycle = done["agents"]["worker"]["completion"]["cycle"]["id"]
        for bad in (None, {}, {"quiescent": False, "in_flight": [], "ref": "live"}, {"quiescent": True, "in_flight": ["active job"], "ref": "live"}):
            observed = facts()
            observed["agents"]["worker"] = bad
            with self.subTest(receipt=bad), self.assertRaisesRegex(ValueError, "quiescence"):
                control(done, "ARCHIVE", facts=observed, cycle_id=cycle)
        for now in (NOW - timedelta(seconds=1), NOW + timedelta(minutes=2)):
            with self.assertRaisesRegex(ValueError, "future-dated or expired"):
                control(done, "ARCHIVE", now=now, facts=facts(), cycle_id=cycle)
        later_done = control(ledger(), "DONE", now=NOW + timedelta(seconds=1))
        with self.assertRaisesRegex(ValueError, "predates"):
            control(later_done, "ARCHIVE", now=NOW + timedelta(seconds=1), facts=facts(), cycle_id=later_done["agents"]["worker"]["completion"]["cycle"]["id"])
        archived = control(done, "ARCHIVE", facts=facts(), cycle_id=cycle)
        for key in ("model", "artifacts", "worktree", "prs", "diffs"):
            self.assertEqual(archived["agents"]["worker"][key], done["agents"]["worker"][key])

    def test_deadline_is_read_only_and_reports_overdue_without_pretend_scheduler(self):
        state = control(ledger(), "DONE")
        original = copy.deepcopy(state)
        status = deadline_status(state, NOW + timedelta(days=8))
        self.assertTrue(status[0]["overdue"])
        self.assertIn("required", status[0]["archive_blocker"])
        self.assertEqual(state, original)
        self.assertFalse(deadline_status(state, NOW, facts())[0]["overdue"])
        self.assertIsNone(deadline_status(state, NOW, facts())[0]["archive_blocker"])

    def test_cli_preserves_unrelated_records_and_read_only_deadline(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "campaign.json"
            path.write_text(json.dumps(ledger()))
            with mock.patch("sys.stdout", new_callable=io.StringIO):
                self.assertEqual(main(["--state", str(path), "--ref", "user says DONE", "DONE", "worker"]), 0)
                before = path.read_bytes()
                self.assertEqual(main(["--state", str(path), "DEADLINE"]), 0)
            self.assertEqual(path.read_bytes(), before)
            saved = json.loads(before)
            self.assertEqual(saved["agents"]["reviewer"], ledger()["agents"]["reviewer"])
            self.assertEqual(saved["watch"], ledger()["watch"])
            with mock.patch("sys.stderr", new_callable=io.StringIO):
                self.assertEqual(main(["--state", str(path), "--ref", "archive", "--cycle", "stale", "ARCHIVE", "worker"]), 1)
            self.assertEqual(path.read_bytes(), before)


if __name__ == "__main__":
    unittest.main()
