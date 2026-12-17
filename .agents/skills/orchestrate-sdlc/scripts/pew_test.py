#!/usr/bin/env python3
"""Behavioral tests for the PEW Markdown renderer."""

import copy
from datetime import datetime, timezone
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

import re
import subprocess

from pew import ci_verdict, gh_pr_fetcher, main, pr_marker, render_pew, run_gh, validate_ledger

WATCH_MD = Path(__file__).parent.parent / "references" / "watch.md"

NOW = datetime(2026, 11, 25, 20, 50, tzinfo=timezone.utc)


def agent(**fields) -> dict:
    base = {
        "role": "developer",
        "model": "opus-5.5",
        "issue": "ISSUE-1",
        "task": "Ship a change",
        "prs": [],
        "artifacts": {},
        "state": "idle",
        "archived": False,
        "next_step": "await review",
        "last_update": "2026-11-25T18:52:00Z",
        "last_action": "pushed",
        "author_action": None,
        "author_action_at": "2026-11-25T18:00:00Z",
    }
    base.update(fields)
    return base


HEAD = "abcdef1234567890abcdef1234567890abcdef12"
OLD_HEAD = "1111111111111111111111111111111111111111"
APPROVAL = {"head": HEAD, "source": "prompt", "ref": "approve", "at": "2026-11-25T18:00:00Z"}
SATISFIED = {"head": HEAD, "verdict": "satisfied", "at": "2026-11-25T18:00:00Z"}


def ledger(agents: dict, **fields) -> dict:
    """Builds a ledger whose PRs default to the post-approval gate, so tests not about the gate see no gate text."""
    records = {}
    if isinstance(agents, dict):
        for name, entry in agents.items():
            for number in entry.get("prs") if isinstance(entry, dict) and isinstance(entry.get("prs"), list) else []:
                records[str(number)] = {"owner": name, "gate": "ready", "owner_approval": APPROVAL}
    state = {"parameters": {"display_timezone": "America/Los_Angeles"}, "agents": agents, "prs": records}
    state.update(fields)
    return state


def pull(state="OPEN", draft=False, required=("pass",), checks=(), review="", closed_at=None, merged_at=None, title=None):
    return {
        "url": "https://github.com/o/r/pull/N",
        "title": title,
        "state": state,
        "mergedAt": merged_at,
        "closedAt": closed_at,
        "headRefOid": HEAD,
        "isDraft": draft,
        "reviewDecision": review,
        "required_checks": [{"name": f"req{i}", "bucket": bucket} for i, bucket in enumerate(required)],
        "checks": [{"name": name, "bucket": bucket} for name, bucket in checks],
    }


def fetcher(pulls: dict):
    def fetch(number: str) -> dict:
        if number not in pulls:
            raise RuntimeError("not found")
        result = copy.deepcopy(pulls[number])
        if result.get("url"):
            result["url"] = result["url"].replace("/N", "/" + number)
        result["checks"] = result["required_checks"] + result["checks"]
        return result
    return fetch


def documented_ledger() -> dict:
    text = WATCH_MD.read_text()
    section = text[text.index("### Ledger schema") :]
    return json.loads(section[section.index("```json") + len("```json") : section.index("```", section.index("```json") + 1)])


def table_rows(output: str) -> list[list[str]]:
    rows = [line for line in output.splitlines() if line.startswith("| ")][1:]
    return [[cell.strip() for cell in row.strip("|").split(" | ")] for row in rows]


def footnotes(output: str) -> list[str]:
    return [re.sub(r"^(?:- |[0-9]+\. )", "", line) for line in output.splitlines() if line.startswith("- ") or re.match(r"[0-9]+\. ", line)]


def user_actions(output: str) -> list[str]:
    section = output.split("## Waiting for you\n", 1)[1].split("## Notes", 1)[0]
    return [re.sub(r"^[0-9]+\. ", "", line) for line in section.splitlines() if re.match(r"[0-9]+\. ", line)]


class RenderPewTest(unittest.TestCase):
    def test_done_state_and_archive_deadline_are_read_only_not_owner_actions(self):
        cycle = {"id": "cycle-1", "done_at": "2026-11-17T20:00:00Z", "archive_by": "2026-11-24T20:00:00Z"}
        state = ledger({"done": agent(state="done", completion={"cycle": cycle})})
        original = copy.deepcopy(state)
        output = render_pew(state, NOW, fetcher({}))
        self.assertEqual(table_rows(output)[0][0], "✅")
        self.assertIn("logical archival overdue by 2026-11-24 12:00 PST", output)
        self.assertEqual(user_actions(output), [])
        self.assertEqual(state, original)
        for invalid in (agent(state="done"), agent(state="unknown")):
            with self.assertRaises(ValueError):
                render_pew(ledger({"bad": invalid}), NOW, fetcher({}))

    def test_status_and_brief_work_are_separate_from_identity(self):
        agents = {
            "inv-tango-02-implementer": agent(role="implementer", state="working", task="Fix stacked target detection", issue="INV-TANGO-02"),
            "reviewer": agent(role="reviewer", task="Review target detection"),
        }
        output = render_pew(ledger(agents), NOW, fetcher({}))
        rows = table_rows(output)
        self.assertEqual(rows[0][:2], ["⚙️", "🔨 **D-inv-tango-02** (opus-5.5) — *Fix stacked target detection*"])
        self.assertEqual(rows[1][:2], ["🌴", "🧐 **R-reviewer** (opus-5.5) — *Review target detection*"])
        self.assertNotIn("INV-TANGO-02", output)
        self.assertNotIn("inv-tango-02-implementer", rows[0][1])
        self.assertIn(
            "\n\nRegistered keys for lifecycle commands: D-inv-tango-02 → inv-tango-02-implementer; R-reviewer → reviewer\n\n## Waiting for you\n",
            output,
        )
        self.assertEqual(user_actions(output), [])
        self.assertTrue(all(len(row) == 4 and row[0] in {"⚙️", "🌴"} for row in rows))

    def test_role_labels_use_registry_keys_not_tasks_and_keep_models(self):
        agents = {
            "I-source-history": agent(role="investigator", model="actual-investigator", state="working"),
            "request-retries-implementer": agent(role="implementer", model="actual-legacy"),
            "D-stovepipe-numeric-request-id": agent(role="developer", model="actual-developer"),
            "R-uri-foundation": agent(role="reviewer", model=None),
            "bridge": agent(role="dispatcher"),
        }
        state = ledger(agents, parameters={"display_timezone": "UTC", "developer": "configured-only"})
        original = copy.deepcopy(state)
        rows = table_rows(render_pew(state, NOW, fetcher({})))
        self.assertEqual([(row[0], row[1].split(" — ")[0]) for row in rows], [
            ("🌴", "🔨 **D-stovepipe-numeric-request-id** (actual-developer)"),
            ("⚙️", "🔎 **I-source-history** (actual-investigator)"),
            ("🌴", "🧐 **R-uri-foundation** (model?)"),
            ("🌴", "**bridge** (opus-5.5)"),
            ("🌴", "🔨 **D-request-retries** (actual-legacy)"),
        ])
        self.assertEqual(state, original)

    def test_unchanged_and_archived_names_do_not_need_a_registered_key_note(self):
        state = ledger({
            "D-owner": agent(),
            "inert": agent(role="dispatcher"),
            "previous-implementer": agent(role="implementer", archived=True),
        })
        output = render_pew(state, NOW, fetcher({}))
        self.assertNotIn("Registered keys for lifecycle commands:", output)
        self.assertNotIn("previous-implementer", output)
        self.assertEqual([row[1].split("**")[1] for row in table_rows(output)], ["D-owner", "inert"])

    def test_role_label_collisions_keep_distinct_rows_and_reserve_archived_keys(self):
        state = ledger({
            "repo-developer": agent(),
            "repo-implementer": agent(role="implementer"),
            "D-repo-implementer (legacy key)": agent(),
            "D-archived": agent(archived=True),
            "D-active": agent(),
            "active-implementer": agent(role="implementer"),
            "archived-implementer": agent(role="implementer"),
        })
        original = copy.deepcopy(state)
        output = render_pew(state, NOW, fetcher({}))
        self.assertEqual([row[1].split("**")[1] for row in table_rows(output)], [
            "D-active", "D-repo-implementer (legacy key)", "active-implementer", "archived-implementer",
            "repo-developer", "repo-implementer",
        ])
        self.assertNotIn("Registered keys for lifecycle commands:", output)
        self.assertIn("1 archived agent", output)
        self.assertEqual(state, original)

    def test_created_tasks_order_actions_not_activity_or_pr_numbers(self):
        agents = {
            "new": agent(created_at="2026-11-25T18:00:00Z", last_update="2026-11-24T10:00:00Z", prs=["1"]),
            "old": agent(created_at="2026-11-24T18:00:00Z", last_update="2026-11-25T20:00:00Z", prs=["999"]),
        }
        records = {n: {"owner": owner, "gate": "owner_review"} for n, owner in [("1", "new"), ("999", "old")]}
        state = ledger(agents, prs=records, author_actions=[{
            "text": "Choose a rollout",
            "created_at": "2026-11-25T10:00:00Z",
            "links": ["/tmp/plan #1.md"],
        }])
        original = copy.deepcopy(state)
        output = render_pew(state, NOW, fetcher({"1": pull(draft=True), "999": pull(draft=True)}))
        actions = user_actions(output)
        self.assertIn("/pull/999", actions[0])
        self.assertEqual(actions[1], "Choose a rollout · <file:///tmp/plan%20%231.md>")
        self.assertIn("/pull/1", actions[2])
        state["agents"]["new"]["last_update"] = "2026-11-25T20:49:00Z"
        self.assertEqual(user_actions(render_pew(state, NOW, fetcher({"1": pull(draft=True), "999": pull(draft=True)}))), actions)
        state["agents"]["new"]["last_update"] = original["agents"]["new"]["last_update"]
        self.assertEqual(state, original, "rendering must never backfill or mutate the ledger")

    def test_legacy_tasks_precede_new_tasks_and_linked_decisions_keep_task_order(self):
        agents = {
            "new": agent(created_at="2026-11-25T18:00:00Z", author_action="Newest question"),
            "legacy-first": agent(last_update="2026-11-25T10:00:00Z", author_action="First question"),
            "legacy-second": agent(last_update="2026-11-25T20:00:00Z", author_action="Second question"),
        }
        decision = {"text": "Choose policy", "agent": "legacy-first", "links": ["https://github.com/o/r/pull/8"]}
        state = ledger(agents, author_actions=[decision, copy.deepcopy(decision)])
        self.assertEqual(user_actions(render_pew(state, NOW, fetcher({}))), [
            "First question",
            "Choose policy · [#8](https://github.com/o/r/pull/8)",
            "Second question",
            "Newest question",
        ])

    def test_canonical_task_order_survives_a_new_owner(self):
        for old_created_at in [None, "2026-11-24T18:00:00Z"]:
            with self.subTest(old_created_at=old_created_at):
                state = ledger({
                    "sdlc-owner": agent(issue="SDLC-PEW-UX", created_at="2026-11-25T18:18:00Z", author_action="Approve new SDLC"),
                    "new-ui-owner": agent(issue="INV-UI-10", created_at="2026-11-25T18:36:00Z", author_action="Approve old UI task"),
                }, issues={
                    "INV-UI-10": {"created_at": old_created_at},
                    "SDLC-PEW-UX": {"created_at": "2026-11-25T18:18:00Z"},
                }, author_actions=[{"text": "Choose old UI policy", "issue": "INV-UI-10", "created_at": "2026-11-25T20:00:00Z"}])
                original = copy.deepcopy(state)
                self.assertEqual(user_actions(render_pew(state, NOW, fetcher({}))), [
                    "Approve old UI task", "Choose old UI policy", "Approve new SDLC",
                ])
                self.assertEqual(state, original)
                state["author_actions"] = []
                self.assertNotIn("Choose old UI policy", render_pew(state, NOW, fetcher({})))

    def test_legacy_canonical_tasks_use_issue_not_owner_registration(self):
        state = ledger({
            "second-owner": agent(issue="SECOND", created_at="2026-11-24T18:00:00Z", author_action="Second"),
            "first-new-owner": agent(issue="FIRST", created_at="2026-11-25T18:00:00Z", author_action="First"),
        }, issues={"FIRST": {}, "SECOND": {}})
        self.assertEqual(user_actions(render_pew(state, NOW, fetcher({}))), ["First", "Second"])

    def test_invalid_task_chronology_metadata_is_rejected(self):
        for fields in [
            {"issues": []},
            {"issues": {"TASK": "not an object"}},
            {"issues": {"TASK": {"created_at": "yesterday"}}},
            {"issues": {}, "author_actions": [{"text": "Choose", "issue": "MISSING"}]},
        ]:
            with self.subTest(fields=fields):
                with self.assertRaises(ValueError):
                    render_pew(ledger({}, **fields), NOW, fetcher({}))

    def test_artifact_only_decisions_link_the_final_local_file(self):
        state = ledger({"a": agent(
            author_action="Approve the plan",
            artifacts={"spec": {"path": "/tmp/final plan #1.md"}},
        )})
        self.assertEqual(user_actions(render_pew(state, NOW, fetcher({}))), [
            "Approve the plan · <file:///tmp/final%20plan%20%231.md>",
        ])

    def test_action_list_labels_checkout_files_without_changing_targets_or_table(self):
        from_root = "/repo/.sdlc/artifact/plan <before> #[draft].md"
        external = "/repo-other/plan [backup] #1.md"
        parent_reference = "/repo/../outside.md"
        state = ledger({"D-owner": agent(
            issue="TASK", author_action="Choose a plan", artifacts={"spec": {"path": from_root}},
        )}, issues={"TASK": {}}, author_actions=[{
            "text": "Choose a plan", "issue": "TASK", "links": [from_root, external, parent_reference, "https://example.com/guide"],
        }])
        original = copy.deepcopy(state)
        output = render_pew(state, NOW, fetcher({}), Path("/repo"))
        target = "file:///repo/.sdlc/artifact/plan%20%3Cbefore%3E%20%23%5Bdraft%5D.md"
        self.assertEqual(table_rows(output)[0][2], f"<{target}>")
        self.assertEqual(user_actions(output), [
            rf"Choose a plan · [.sdlc/artifact/plan &lt;before&gt; #\[draft\].md]({target}) "
            "<file:///repo-other/plan%20%5Bbackup%5D%20%231.md> <file:///repo/../outside.md> https://example.com/guide",
        ])
        self.assertEqual(state, original)

    def test_identical_decision_text_does_not_hide_distinct_tasks(self):
        state = ledger({
            "a": agent(issue="FIRST", author_action="Approve the plan"),
            "b": agent(issue="SECOND", author_action="Approve the plan"),
        }, issues={"FIRST": {}, "SECOND": {}})
        self.assertEqual(user_actions(render_pew(state, NOW, fetcher({}))), [
            "**FIRST**: Approve the plan", "**SECOND**: Approve the plan",
        ])

    def test_same_task_decision_combines_pr_and_local_references(self):
        state = ledger({"a": agent(
            issue="TASK", author_action="Choose policy", prs=["7"],
            artifacts={"spec": {"path": "/tmp/plan.md"}},
        )}, issues={"TASK": {}}, author_actions=[{
            "text": "Choose policy", "issue": "TASK",
            "links": ["/tmp/plan.md", "/tmp/report.md", "https://github.com/o/r/pull/7"],
        }])
        original = copy.deepcopy(state)
        self.assertEqual(user_actions(render_pew(state, NOW, fetcher({"7": pull(title="Retry requests")}))), [
            "Choose policy · [#7 — Retry requests](https://github.com/o/r/pull/7) <file:///tmp/plan.md> <file:///tmp/report.md>",
        ])
        self.assertEqual(state, original)

    def test_other_human_review_is_a_note_not_an_operator_action(self):
        output = render_pew(ledger({"a": agent(prs=["7"])}), NOW, fetcher({"7": pull(review="REVIEW_REQUIRED")}))
        self.assertEqual(user_actions(output), [])
        self.assertIn("## Waiting for you\n\nNone.", output)
        self.assertIn("## Notes\n\n- #7: review required", output)

    def test_names_descriptions_and_action_links_are_literal_markdown(self):
        output = render_pew(ledger({
            "a*[link]": agent(task="Review *markup* | <tag>\nnext", author_action="Choose [policy]"),
        }, author_actions=[{"text": "Read the plan", "links": ["/tmp/my <plan>#1.md"]}]), NOW, fetcher({}))
        self.assertIn(r"🔨 **D-a\*\[link\]** (opus-5.5) — *Review \*markup\* \| &lt;tag&gt; next*", output)
        self.assertIn(r"Registered keys for lifecycle commands: D-a\*\[link\] → a\*\[link\]", output)
        self.assertIn(r"Choose \[policy\]", output)
        self.assertIn("<file:///tmp/my%20%3Cplan%3E%231.md>", output)
        for invalid in ["relative.md", "http://example.com/x", "https://example.com/x#fragment", "https://example.com/a b"]:
            with self.subTest(invalid):
                with self.assertRaises(ValueError):
                    render_pew(ledger({}, author_actions=[{"text": "Choose", "links": [invalid]}]), NOW, fetcher({}))

    def test_rows(self):
        cases = [
            {
                "name": "newest update first, missing update last",
                "agents": {
                    "old": agent(last_update="2026-11-24T10:00:00Z"),
                    "none": agent(last_update=None),
                    "new": agent(last_update="2026-11-25T19:00:00Z"),
                },
                "pulls": {},
                "check": lambda rows, notes: self.assertEqual(
                    [row[1].split("**")[1] for row in rows], ["D-new", "D-old", "D-none"]
                ),
            },
            {
                "name": "draft with skipped required checks",
                "agents": {"a": agent(prs=["7"], role="implementer", state="working")},
                "pulls": {"7": pull(draft=True, required=("skipping",))},
                "check": lambda rows, notes: self.assertEqual(
                    rows[0],
                    [
                        "⚙️", "🔨 **D-a** (opus-5.5) — *Ship a change*",
                        "https://github.com/o/r/pull/7 🟡 Draft · ⚪ skipped",
                        "await review · pushed 10:52",
                    ],
                ),
            },
            {
                "name": "merged row shows only its state, with no CI or strikethrough, and keeps its link",
                "agents": {"a": agent(prs=["8"])},
                "pulls": {"8": pull(state="MERGED", review="APPROVED", checks=(("license/cla", "pending"),))},
                "check": lambda rows, notes: (
                    self.assertFalse(any("~" in cell for cell in rows[0])),
                    self.assertEqual(rows[0][2], "https://github.com/o/r/pull/8 🟣 Merged"),
                    self.assertEqual(notes, []),
                ),
            },
            {
                "name": "closed row renders without strikethrough",
                "agents": {"a": agent(prs=["6"])},
                "pulls": {"6": pull(state="CLOSED")},
                "check": lambda rows, notes: (
                    self.assertFalse(any("~" in cell for cell in rows[0])),
                    self.assertEqual(rows[0][2], "https://github.com/o/r/pull/6 ⚫ Closed · 🟢 pass"),
                ),
            },
            {
                "name": "artifact-only investigator",
                "agents": {
                    "inv": agent(
                        role="investigator",
                        artifacts={
                            "spec": {"path": "/tmp/campaign/X-spec.md", "at": "2026-11-25T18:00:00Z"},
                            "report": {"path": "/tmp/campaign/X report.md", "at": "2026-11-25T17:00:00Z"},
                        },
                    )
                },
                "pulls": {},
                "check": lambda rows, notes: (
                    self.assertTrue(rows[0][1].startswith("🔎 **I-inv** ")),
                    self.assertEqual(
                        rows[0][2],
                        "<file:///tmp/campaign/X%20report.md>; <file:///tmp/campaign/X-spec.md>",
                    ),
                ),
            },
            {
                "name": "multiple PRs each get a state entry",
                "agents": {"a": agent(prs=["1", "2"])},
                "pulls": {"1": pull(state="MERGED"), "2": pull(required=("pass", "pending"))},
                "check": lambda rows, notes: (
                    self.assertEqual(rows[0][2], "https://github.com/o/r/pull/1 🟣 Merged; https://github.com/o/r/pull/2 🟢 Ready · 🟡 pending"),
                ),
            },
            {
                "name": "archived agents are counted, not listed",
                "agents": {"live": agent(), "gone1": agent(role="reviewer", archived=True), "gone2": agent(archived=True)},
                "pulls": {},
                "check": lambda rows, notes: (
                    self.assertEqual([row[1].split("**")[1] for row in rows], ["D-live"]),
                    self.assertEqual(notes, ["2 archived agents"]),
                ),
            },
            {
                "name": "missing values are explicit",
                "agents": {"a": agent(model=None, issue=None, next_step="", last_action=None, last_update=None, state=None, role=None)},
                "pulls": {},
                "check": lambda rows, notes: self.assertEqual(
                    rows[0], ["❔", "**a** (model?) — *Ship a change*", "—", "unknown · unknown unknown"]
                ),
            },
            {
                "name": "author action, review state, qualifiers and GitHub failures become footnotes",
                "agents": {"a": agent(prs=["3", "4"], author_action="review the Draft")},
                "pulls": {"3": pull(review="REVIEW_REQUIRED", checks=(("license/cla", "pending"), ("Lint", "skipping")))},
                "check": lambda rows, notes: (
                    self.assertTrue(rows[0][3].startswith("🙋 await review")),
                    self.assertEqual(rows[0][2], "https://github.com/o/r/pull/3 🟢 Ready · 🟢 pass; #4 ⚪ Unknown · ⚪ unknown"),
                    self.assertEqual(
                        notes,
                        [
                            "review the Draft · [#3](https://github.com/o/r/pull/3) #4",
                            "#3: review required",
                            "#3: license/cla pending",
                            "#4: GitHub unavailable: not found",
                        ],
                    ),
                ),
            },
        ]
        for case in cases:
            with self.subTest(case["name"]):
                output = render_pew(ledger(case["agents"]), NOW, fetcher(case["pulls"]))
                rows = table_rows(output)
                for row in rows:
                    self.assertEqual(len(row), 4)
                    self.assertTrue(all(row), row)
                case["check"](rows, footnotes(output))

    def test_every_row_has_four_cells_and_required_fields(self):
        agents = {
            "impl": agent(prs=["5"], last_action="fix | pipe\nnewline"),
            "inv": agent(role="investigator", artifacts={"report": {"path": "/r.md", "at": "2026-11-25T00:00:00Z"}}),
            "rev": agent(role="reviewer", state="working"),
        }
        output = render_pew(ledger(agents), NOW, fetcher({"5": pull()}))
        rows = table_rows(output)
        self.assertEqual(len(rows), 3)
        for row in rows:
            self.assertEqual(len(row), 4, row)
            self.assertRegex(row[1], r"^(🔎|🔨|🧐) \*\*\S+\*\* \(opus-5\.5\) — \*Ship a change\*$")
            self.assertRegex(row[3], r" · .+ \d\d:\d\d$")
        self.assertIn("fix \\| pipe newline", output)

    def test_bound_reviewers_follow_their_developer(self):
        t = lambda hour: f"2026-11-25T{hour:02d}:00:00Z"
        url = lambda n: f"https://github.com/o/r/pull/{n}"
        verdict = lambda n: {"owner": "impl", "gate": "ready", "owner_approval": APPROVAL, "review_verdict": {**SATISFIED, "ref": f"{url(n)}#pullrequestreview-{n}"}}
        impl = lambda **f: agent(**{"prs": ["7"], "last_update": t(10), "next_step": "await CI", "last_action": "pushed", **f})
        rev = lambda **f: agent(**{"role": "reviewer", "reviews": "impl", "prs": ["7"], "last_update": t(9), "next_step": "next round", "last_action": "satisfied", **f})
        impl_row = ["🌴", "🔨 **D-impl** (opus-5.5) — *Ship a change*", f"{url(7)} 🟢 Ready · 🟢 pass", "await CI · pushed 02:00"]
        cases = [
            (
                "a bound reviewer row shows neither PR links nor PR state",
                {"impl": impl(role="implementer"), "rev": rev()},
                {"7": verdict("7")},
                [impl_row, ["🌴", "🧐 **R-rev** (opus-5.5) — *Ship a change*", "", "next round · satisfied 01:00"]],
            ),
            (
                "a bound reviewer row lists only its own artifacts",
                {"impl": impl(), "rev": rev(state="working", artifacts={"review": {"path": "/a/ISSUE-1-review.md", "at": t(9)}})},
                {"7": verdict("7")},
                [impl_row, ["⚙️", "🧐 **R-rev** (opus-5.5) — *Ship a change*", "<file:///a/ISSUE-1-review.md>", "next round · satisfied 01:00"]],
            ),
            (
                "several reviewers follow newest first",
                {"impl": impl(), "old": rev(last_update=t(8)), "new": rev(last_update=t(9))},
                {"7": verdict("7")},
                [impl_row, ["🌴", "🧐 **R-new** (opus-5.5) — *Ship a change*", "", "next round · satisfied 01:00"], ["🌴", "🧐 **R-old** (opus-5.5) — *Ship a change*", "", "next round · satisfied 00:00"]],
            ),
            (
                "author actions mark their own rows and an owner-gate wait marks the developer",
                {"impl": impl(), "rev": rev(author_action="pick a model", author_action_at=t(9))},
                {"7": {"owner": "impl", "gate": "owner_review", "review_verdict": SATISFIED}},
                [
                    ["🌴", "🔨 **D-impl** (opus-5.5) — *Ship a change*", f"{url(7)} 🟢 Ready · 🟢 pass · 🙋 owner review", "🙋 await CI · pushed 02:00"],
                    ["🌴", "🧐 **R-rev** (opus-5.5) — *Ship a change*", "", "🙋 next round · satisfied 01:00"],
                ],
            ),
            (
                "unbound reviewers and reviewers of archived, investigator or unknown agents keep standalone rows with their PRs",
                {
                    "gone": impl(archived=True),
                    "inv": agent(role="investigator", last_update=t(14)),
                    "loose": rev(reviews=None, last_update=t(13)),
                    "orphan": rev(reviews="gone", prs=[], last_update=t(12)),
                    "of-inv": rev(reviews="inv", prs=[], last_update=t(11)),
                    "of-ghost": rev(reviews="ghost", prs=[], last_update=t(10)),
                },
                {"7": verdict("7")},
                [
                    ["🌴", "🔎 **I-inv** (opus-5.5) — *Ship a change*", "—", "await review · pushed 06:00"],
                    ["🌴", "🧐 **R-loose** (opus-5.5) — *Ship a change*", f"{url(7)} 🟢 Ready · 🟢 pass", "next round · satisfied 05:00"],
                    ["🌴", "🧐 **R-orphan** (opus-5.5) — *Ship a change*", "—", "next round · satisfied 04:00"],
                    ["🌴", "🧐 **R-of-inv** (opus-5.5) — *Ship a change*", "—", "next round · satisfied 03:00"],
                    ["🌴", "🧐 **R-of-ghost** (opus-5.5) — *Ship a change*", "—", "next round · satisfied 02:00"],
                ],
            ),
            (
                "a pair ranks by its newest member",
                {"impl": impl(last_update=t(8)), "rev": rev(last_update=t(12)), "other": agent(last_update=t(11))},
                {"7": verdict("7")},
                [
                    ["🌴", "🔨 **D-impl** (opus-5.5) — *Ship a change*", f"{url(7)} 🟢 Ready · 🟢 pass", "await CI · pushed 00:00"],
                    ["🌴", "🧐 **R-rev** (opus-5.5) — *Ship a change*", "", "next round · satisfied 04:00"],
                    ["🌴", "🔨 **D-other** (opus-5.5) — *Ship a change*", "—", "await review · pushed 03:00"],
                ],
            ),
        ]
        for name, agents, records, expected in cases:
            with self.subTest(name):
                pulls = {n: pull() for entry in agents.values() for n in entry.get("prs") or []}
                self.assertEqual(table_rows(render_pew(ledger(agents, prs=records), NOW, fetcher(pulls))), expected)

    def test_pr_state_artifacts_cell(self):
        url = lambda n: f"https://github.com/o/r/pull/{n}"
        gated = {"owner": "a", "gate": "owner_review", "review_verdict": SATISFIED, "local_validation": {"head": HEAD, "result": "pass", "at": "2026-11-25T18:00:00Z"}}
        report = {"report": {"path": "/a/LOG-1-report.md", "at": None}}
        cases = [
            ("open PR", agent(prs=["1"]), {"1": pull()}, {}, f"{url(1)} 🟢 Ready · 🟢 pass"),
            ("merged PR shows no CI", agent(prs=["1"]), {"1": pull(state="MERGED")}, {}, f"{url(1)} 🟣 Merged"),
            ("draft at the owner gate", agent(prs=["1"]), {"1": pull(draft=True, required=("skipping",))}, {"1": gated}, f"{url(1)} 🟡 Draft · ⚪ skipped · 🙋 owner review"),
            (
                "several PRs, then artifacts",
                agent(prs=["1", "2", "3"], artifacts=report),
                {"1": pull(state="MERGED"), "2": pull(draft=True, required=("skipping",)), "3": pull(required=("pending",))},
                {"2": gated},
                f"{url(1)} 🟣 Merged; {url(2)} 🟡 Draft · ⚪ skipped · 🙋 owner review; {url(3)} 🟢 Ready · 🟡 pending; <file:///a/LOG-1-report.md>",
            ),
            ("artifacts only", agent(role="investigator", artifacts=report), {}, {}, "<file:///a/LOG-1-report.md>"),
            ("nothing to show", agent(), {}, {}, "—"),
        ]
        for name, entry, pulls, records, cell in cases:
            with self.subTest(name):
                state = ledger({"a": entry})
                state["prs"].update(records)
                self.assertEqual(table_rows(render_pew(state, NOW, fetcher(pulls)))[0][2], cell)

    def test_reviewer_stats(self):
        entry = lambda reviewer, comments, round_=1: {"round": round_, "head": HEAD, "verdict": "satisfied", "must_fix": 0, "reviewer": reviewer, "comments": comments}
        cases = [
            ("passes and comments across PRs", {"1": [entry("rev", 7), entry("rev", 3, 2)], "2": [entry("rev", 0)]}, " · 🧐 3 passes, 10 comments"),
            ("singular forms", {"1": [entry("rev", 1)]}, " · 🧐 1 pass, 1 comment"),
            ("missing comment counts add nothing", {"1": [entry("rev", None)]}, " · 🧐 1 pass, 0 comments"),
            ("other reviewers' passes do not count", {"1": [entry("someone", 4)]}, ""),
            ("no recorded history omits the stat", {}, ""),
        ]
        for name, histories, suffix in cases:
            with self.subTest(name):
                agents = {"impl": agent(prs=["1"], last_update="2026-11-25T19:00:00Z"), "rev": agent(role="reviewer", reviews="impl", prs=["1"])}
                records = {n: {"owner": "impl", "gate": "ready", "owner_approval": APPROVAL, "review_history": history} for n, history in histories.items()}
                rows = table_rows(render_pew(ledger(agents, prs=records), NOW, fetcher({"1": pull(), "2": pull()})))
                self.assertEqual(rows[1][3], f"await review · pushed 10:52{suffix}")
                self.assertNotIn("🧐", rows[0][3])

    def test_web_urls_are_bare_and_file_links_are_escaped(self):
        url = "https://github.com/o/r/pull/7"
        verdict = {"7": {"owner": "x", "gate": "ready", "owner_approval": APPROVAL, "review_verdict": {**SATISFIED, "ref": f"{url}#pullrequestreview-9"}}}
        cases = [
            ("PR link is the GitHub URL verbatim, followed by its state", agent(prs=["7"]), {}, f"{url} 🟢 Ready · 🟢 pass"),
            ("artifact is its file URI alone", agent(artifacts={"report": {"path": "/a/LOG-1-report.md", "at": None}}), {}, "<file:///a/LOG-1-report.md>"),
            ("artifact path with spaces is percent-encoded", agent(artifacts={"spec": {"path": "/a/my spec.md", "at": None}}), {}, "<file:///a/my%20spec.md>"),
            ("artifact path with angle brackets is percent-encoded", agent(artifacts={"spec": {"path": "/a/<draft>.md", "at": None}}), {}, "<file:///a/%3Cdraft%3E.md>"),
            ("artifact path with '#' never becomes a fragment", agent(artifacts={"spec": {"path": "/a/v#2.md", "at": None}}), {}, "<file:///a/v%232.md>"),
            ("an unbound reviewer shows its PR but no review link", agent(role="reviewer", prs=["7"]), verdict, f"{url} 🟢 Ready · 🟢 pass"),
            ("a PR GitHub cannot return stays a plain number", agent(prs=["8"]), {}, "#8 ⚪ Unknown · ⚪ unknown"),
        ]
        for name, entry, records, cell in cases:
            with self.subTest(name):
                state = ledger({"a": entry})
                state["prs"].update(records)
                output = render_pew(state, NOW, fetcher({"7": pull()}))
                self.assertEqual(table_rows(output)[0][2], cell)
                self.assertNotIn("](", output)
                self.assertFalse(any("#" in link for link in re.findall(r"<([^<>]+)>", output)))

    def test_pr_urls_render_once_per_navigation_context_with_exact_targets(self):
        url = "https://github.com/o/r/pull/7"
        title = "Fix [retries] (fast) & <edge> | `tick` *literal* ![alt](https://example.com)\nwww.example.test ops@example.test"
        state = ledger({"a": agent(prs=["7"])}, prs={"7": {"owner": "a", "gate": "owner_review"}})
        output = render_pew(state, NOW, fetcher({"7": pull(draft=True, title=title)}))
        table = table_rows(output)[0][2]
        action = user_actions(output)[0]
        self.assertTrue(table.startswith(url + " 🟡 Draft"))
        self.assertNotIn("](", table)
        self.assertNotIn("Fix", table)
        self.assertIn(
            rf"[#7 — Fix \[retries\] (fast) &amp; &lt;edge&gt; \| \`tick\` \*literal\* !\[alt\](https&#58;//example.com) www&#46;example.test ops&#64;example.test]({url}) — waiting",
            action,
        )
        self.assertEqual(re.findall(r"https://[^)\s]+", action), [url])
        self.assertEqual(output.count(url), 2, "table and pending decision both retain navigation")

    def test_explicit_action_pr_titles_match_fetched_urls_not_numbers(self):
        url = "https://github.com/o/r/pull/7"
        other_url = "https://github.com/other/repo/pull/7"
        guide = "https://example.test/guide"
        state = ledger({"a": agent(prs=["7"], author_action="Decide")}, author_actions=[{
            "text": "Compare", "links": [other_url, f"{url}?tab=(commits)&view=all", guide],
        }])
        get_pr = mock.Mock(side_effect=fetcher({"7": pull(title="Right repository")}))
        actions = user_actions(render_pew(state, NOW, get_pr))
        self.assertEqual(actions, [
            f"Decide · [#7 — Right repository]({url})",
            f"Compare · [#7]({other_url}) [#7 — Right repository](<{url}?tab=(commits)&amp;view=all>) {guide}",
        ])
        get_pr.assert_called_once_with("7")

    def test_approval_actions_link_and_name_the_head_of_the_same_pr(self):
        live_url = "https://github.com/o/r/pull/7"
        unrelated_url = "https://github.com/other/repo/pull/7"
        matched_url = "https://github.com/O/R/pull/7/?tab=files"
        for gate, action in (("owner_review", "waiting for your review at"), ("owner_approved", "head moved to")):
            for number, recorded, fetched, head, visible in (
                ("7", matched_url, live_url, HEAD, True),
                (live_url, None, live_url, HEAD, True),
                ("7", unrelated_url, live_url, HEAD, False),
                (unrelated_url, None, live_url, HEAD, False),
                ("8", None, live_url, HEAD, False),
                ("7", matched_url, None, HEAD, False),
                ("7", matched_url, live_url, None, False),
            ):
                with self.subTest(gate=gate, number=number, recorded=recorded, fetched=fetched, head=head):
                    state = ledger({"a": agent(prs=[number], author_action="Check policy")}, prs={
                        number: {"owner": "a", "url": recorded, "gate": gate, "owner_approval": {**APPROVAL, "head": OLD_HEAD}},
                    })
                    get_pr = mock.Mock(side_effect=fetcher({number: {**pull(title="Matching title"), "url": fetched, "headRefOid": head}}))
                    output = render_pew(state, NOW, get_pr)
                    actions = user_actions(output)
                    self.assertEqual(len(actions), 2 if visible else 1)
                    self.assertTrue(actions[0].startswith("Check policy"))
                    if visible:
                        self.assertTrue(actions[1].startswith(f"[#7 — Matching title]({live_url}) — {action} abcdef1"))
                    if recorded == unrelated_url:
                        self.assertEqual(actions, [f"Check policy · [#7]({unrelated_url})"])
                    self.assertIn("🙋 owner review" if gate == "owner_review" else "🙋 re-approval", table_rows(output)[0][2])
                    get_pr.assert_called_once_with(number)

    def test_pr_reference_falls_back_without_guessing_metadata(self):
        url = "https://github.com/other/repo/pull/7"
        for record_url, fetched, expected in (
            (url, {}, f"[#7]({url})"),
            (url, {"7": pull(title="Other repository's title")}, f"[#7]({url})"),
            (None, {"7": {**pull(title="Title with no known PR URL"), "url": None}}, "#7"),
            (None, {}, "#7"),
        ):
            with self.subTest(record_url=record_url, fetched=fetched):
                state = ledger({"a": agent(prs=["7"], author_action="Decide")}, prs={"7": {"url": record_url}})
                self.assertEqual(user_actions(render_pew(state, NOW, fetcher(fetched))), [f"Decide · {expected}"])

    def test_merged_pr_state_omits_ci(self):
        cases = [
            ("merged with passing checks", pull(state="MERGED"), "🟣 Merged"),
            ("merged with failing checks", pull(state="MERGED", required=("fail",)), "🟣 Merged"),
            ("merged with skipped checks", pull(state="MERGED", required=("skipping",)), "🟣 Merged"),
            ("closed keeps CI", pull(state="CLOSED", required=("fail",)), "⚫ Closed · 🔴 fail"),
            ("open keeps CI", pull(required=("pending",)), "🟢 Ready · 🟡 pending"),
        ]
        for name, pr, cell in cases:
            with self.subTest(name):
                rows = table_rows(render_pew(ledger({"a": agent(prs=["1"])}), NOW, fetcher({"1": pr})))
                self.assertEqual(rows[0][2], f"https://github.com/o/r/pull/1 {cell}")

    def test_author_action_is_flagged_when_a_pr_closes_after_it(self):
        since = " (PR merged or closed since: re-evaluate)"
        missing = " (author_action_at missing: re-evaluate)"
        before, after = "2026-11-25T17:00:00Z", "2026-11-25T19:00:00Z"
        cases = [
            ("open PR", ["1"], {"1": pull()}, "2026-11-25T18:00:00Z", ""),
            ("merged after the action", ["1"], {"1": pull(state="MERGED", closed_at=after)}, "2026-11-25T18:00:00Z", since),
            ("merged before the action", ["1"], {"1": pull(state="MERGED", closed_at=before)}, "2026-11-25T18:00:00Z", ""),
            ("closed after the action", ["1"], {"1": pull(state="CLOSED", closed_at=after)}, "2026-11-25T18:00:00Z", since),
            ("merged after the action and a follow-up open", ["1", "2"], {"1": pull(state="MERGED", closed_at=after), "2": pull()}, "2026-11-25T18:00:00Z", since),
            ("merged before the action and a follow-up open", ["1", "2"], {"1": pull(state="MERGED", closed_at=before), "2": pull()}, "2026-11-25T18:00:00Z", ""),
            ("one merged before and one after", ["1", "2"], {"1": pull(state="MERGED", closed_at=before), "2": pull(state="MERGED", closed_at=after)}, "2026-11-25T18:00:00Z", since),
            ("action set at the merge time, closed a second later", ["1"], {"1": pull(state="MERGED", merged_at="2026-11-25T18:00:00Z", closed_at="2026-11-25T18:00:01Z")}, "2026-11-25T18:00:00Z", ""),
            ("merged after the action, by mergedAt", ["1"], {"1": pull(state="MERGED", merged_at=after, closed_at=after)}, "2026-11-25T18:00:00Z", since),
            ("reopened PR keeps an old closedAt", ["1"], {"1": pull(state="OPEN", closed_at=after)}, "2026-11-25T18:00:00Z", ""),
            ("re-evaluated after the merge", ["1", "2"], {"1": pull(state="MERGED", closed_at=after), "2": pull()}, "2026-11-25T20:00:00Z", ""),
            ("no PRs", [], {}, "2026-11-25T18:00:00Z", ""),
            ("PR state unavailable", ["1"], {}, "2026-11-25T18:00:00Z", ""),
            ("action time missing", ["1"], {"1": pull()}, None, missing),
            ("action time missing without PRs", [], {}, None, missing),
        ]
        for name, numbers, pulls, action_at, suffix in cases:
            with self.subTest(name):
                state = ledger({"a": agent(prs=numbers, author_action="decide 26", author_action_at=action_at)})
                output = render_pew(state, NOW, fetcher(pulls))
                self.assertTrue(table_rows(output)[0][3].startswith("🙋 "))
                refs = [f"[#{n}](https://github.com/o/r/pull/{n})" if n in pulls else f"#{n}" for n in numbers]
                expected = f"decide 26{suffix}" + (" · " + " ".join(refs) if refs else "")
                self.assertIn(expected, footnotes(output))

    def test_owner_review_gate(self):
        passed = {"head": HEAD, "result": "pass", "at": "2026-11-25T18:00:00Z"}
        cleared = {"local_validation": passed, "review_verdict": SATISFIED}
        wait = "[#7](https://github.com/o/r/pull/7) — waiting for your review at abcdef1; approve with a PR comment `owner-approved abcdef1` or in the prompt"
        unvalidated = "#7: no passing local validation recorded for abcdef1"
        unverified = "#7: no satisfied reviewer verdict recorded for abcdef1"
        cap_note = "[#7](https://github.com/o/r/pull/7) — agent review reached the round cap with the reviewer unsatisfied; decide how to proceed"
        draft = pull(draft=True, required=("skipping",))
        cases = [
            ("default cap", {"gate": "agent_review", "review_round": 2}, draft, None, "🟡 Draft · ⚪ skipped · 🧐 agent review 2/5", False, []),
            ("last round under the cap", {"gate": "agent_review", "review_round": 5}, draft, 5, "🟡 Draft · ⚪ skipped · 🧐 agent review 5/5", False, []),
            ("round past the cap", {"gate": "agent_review", "review_round": 6}, draft, 5, "🟡 Draft · ⚪ skipped · ⛔ agent review 6/5", True, [cap_note]),
            ("escalated at the cap", {"gate": "escalated", "review_round": 5}, draft, 5, "🟡 Draft · ⚪ skipped · ⛔ agent review 5/5", True, [cap_note]),
            ("configured cap", {"gate": "agent_review", "review_round": 1}, draft, 3, "🟡 Draft · ⚪ skipped · 🧐 agent review 1/3", False, []),
            ("awaiting the owner", {"gate": "owner_review", **cleared}, draft, 5, "🟡 Draft · ⚪ skipped · 🙋 owner review", True, [wait]),
            ("awaiting the owner without records", {"gate": "owner_review"}, draft, 5, "🟡 Draft · ⚪ skipped · 🙋 owner review", True, [wait, unverified, unvalidated]),
            ("awaiting the owner with failing validation", {"gate": "owner_review", **cleared, "local_validation": {**passed, "result": "fail"}}, draft, 5, "🟡 Draft · ⚪ skipped · 🙋 owner review", True, [wait, unvalidated]),
            ("awaiting the owner with validation of an older head", {"gate": "owner_review", **cleared, "local_validation": {**passed, "head": OLD_HEAD}}, draft, 5, "🟡 Draft · ⚪ skipped · 🙋 owner review", True, [wait, unvalidated]),
            ("awaiting the owner with changes still needed", {"gate": "owner_review", **cleared, "review_verdict": {**SATISFIED, "verdict": "changes_needed"}}, draft, 5, "🟡 Draft · ⚪ skipped · 🙋 owner review", True, [wait, unverified]),
            ("awaiting the owner with a verdict on an older head", {"gate": "owner_review", **cleared, "review_verdict": {**SATISFIED, "head": OLD_HEAD}}, draft, 5, "🟡 Draft · ⚪ skipped · 🙋 owner review", True, [wait, unverified]),
            ("approved at the current head", {"gate": "owner_approved", "owner_approval": APPROVAL, **cleared}, draft, 5, "🟡 Draft · ⚪ skipped · ✅ owner approved abcdef1", False, []),
            (
                "pushed after approval",
                {"gate": "owner_approved", "owner_approval": {**APPROVAL, "head": OLD_HEAD}, **cleared},
                draft,
                5,
                "🟡 Draft · ⚪ skipped · 🙋 re-approval",
                True,
                ["[#7](https://github.com/o/r/pull/7) — head moved to abcdef1 after your approval of 1111111; review again"],
            ),
            ("ready after approval", {"gate": "ready", "owner_approval": APPROVAL}, pull(required=("pending",)), 5, "🟢 Ready · 🟡 pending", False, []),
            ("gate ready on a Draft", {"gate": "ready", "owner_approval": APPROVAL}, draft, 5, "🟡 Draft · ⚪ skipped", False, ["#7: gate ready but GitHub shows Draft"]),
            ("ready without approval", {"gate": "owner_review", **cleared}, pull(), 5, "🟢 Ready · 🟢 pass · 🙋 owner review", True, [wait, "#7: Ready without a recorded owner approval"]),
            ("no gate recorded", {}, draft, 5, "🟡 Draft · ⚪ skipped · gate?", False, []),
            ("merged PR has no gate", {"gate": "owner_review"}, pull(state="MERGED"), 5, "🟣 Merged", False, []),
        ]
        for name, record, pr, cap, cell, owner_waits, notes in cases:
            with self.subTest(name):
                agents = {
                    "impl": agent(prs=["7"], last_update="2026-11-25T19:00:00Z"),
                    "rev": agent(role="reviewer", reviews="impl", prs=["7"], last_update="2026-11-25T18:30:00Z"),
                }
                state = ledger(agents, prs={"7": {"owner": "impl", **record}})
                if cap is not None:
                    state["parameters"]["agent_review_rounds"] = cap
                output = render_pew(state, NOW, fetcher({"7": pr}))
                rows = table_rows(output)
                self.assertEqual([row[2] for row in rows], [f"https://github.com/o/r/pull/7 {cell}", ""])
                self.assertEqual(rows[0][3].startswith("🙋 "), owner_waits)
                self.assertFalse(rows[1][3].startswith("🙋 "))
                self.assertEqual([note for note in footnotes(output) if "#7" in note or "/pull/7" in note], notes)

    def test_documented_ledger_example_validates_and_renders(self):
        state = documented_ledger()
        head = state["prs"]["1234"]["head"]
        output = render_pew(state, NOW, fetcher({"1234": {**pull(), "headRefOid": head}}))
        rows = table_rows(output)
        self.assertEqual([row[1].split("**")[1] for row in rows], ["D-issue-1", "R-issue-1"])
        self.assertEqual([rows[0][2], rows[1][2]], ["https://github.com/o/r/pull/1234 🟢 Ready · 🟢 pass", "<file:///repo/.sdlc/artifact/ISSUE-1-review.md>"])
        self.assertTrue(rows[1][3].endswith(" · 🧐 2 passes, 3 comments"))
        self.assertNotIn("pullrequestreview", output)
        self.assertNotIn("#1234: Ready without a recorded owner approval", footnotes(output))

    def test_documented_ledger_fields(self):
        def at(path):
            def mutate(state, value):
                target = state
                for key in path[:-1]:
                    target = target[key]
                target[path[-1]] = value
            return mutate

        pr, developer, reviewer = ("prs", "1234"), ("agents", "D-issue-1"), ("agents", "R-issue-1")
        cases = [
            ("gate", at((*pr, "gate")), [None, "owner_review"], ["approved", 3]),
            ("review_round", at((*pr, "review_round")), [None, 0], [-1, True, "2"]),
            ("review_verdict", at((*pr, "review_verdict")), [None], ["satisfied", {"verdict": "satisfied"}]),
            ("review_verdict.ref", at((*pr, "review_verdict", "ref")), [None, "https://example.com/r"], [5, {"url": "x"}]),
            ("review_verdict.at", at((*pr, "review_verdict", "at")), [], [None, "yesterday"]),
            ("review_history", at((*pr, "review_history")), [None, []], [{"round": 1}, ["round 1"]]),
            ("review_history round", at((*pr, "review_history", 0, "round")), [3], [0, None, "1"]),
            ("review_history must_fix", at((*pr, "review_history", 0, "must_fix")), [0], [None, -1]),
            ("review_history ref", at((*pr, "review_history", 0, "ref")), [None], [7]),
            ("review_history reviewer", at((*pr, "review_history", 0, "reviewer")), [None], ["", 3]),
            ("review_history comments", at((*pr, "review_history", 0, "comments")), [None, 0], [-1, True, "3"]),
            ("owner_approval.ref", at((*pr, "owner_approval", "ref")), [None, "approve it"], [{"id": 3, "url": "u", "createdAt": "t"}, 3]),
            ("owner_approval.comment_created_at", at((*pr, "owner_approval", "comment_created_at")), [None], ["yesterday", 5]),
            ("owner_approval.source", at((*pr, "owner_approval", "source")), ["prompt"], ["slack", None]),
            ("owner_approval.head", at((*pr, "owner_approval", "head")), [], ["a" * 7, "A" * 40, None]),
            ("local_validation.commands", at((*pr, "local_validation", "commands")), [None, []], ["make lint", [1]]),
            ("local_validation.result", at((*pr, "local_validation", "result")), ["fail"], ["ok", None]),
            ("outreach", at((*pr, "outreach")), [None, []], [{"action": "enqueue"}]),
            ("outreach action", at((*pr, "outreach", 0, "action")), ["remove"], ["requeue", None]),
            ("outreach at", at((*pr, "outreach", 0, "at")), [], [None, "soon"]),
            ("agent prs", at((*developer, "prs")), [None, [], ["1234"]], ["1234", [True]]),
            ("agent artifacts", at((*developer, "artifacts")), [None], [["report"]]),
            ("agent reviews", at((*reviewer, "reviews")), [None], ["", 0, False]),
            ("agent author_action", at((*reviewer, "author_action")), [None], [5]),
            ("agent author_action_at", at((*reviewer, "author_action_at")), [None], ["yesterday", 5]),
            ("agent last_update", at((*reviewer, "last_update")), [None], ["yesterday"]),
            ("agent created_at", at((*reviewer, "created_at")), [None, "2026-11-25T17:00:00Z"], ["yesterday", 5]),
            ("agent task", at((*reviewer, "task")), [None, "Review retries"], [5]),
            ("author_actions", at(("author_actions",)), [None, []], ["decide", [""], {}]),
            ("reply_ids", at(("reply_ids",)), [None, []], [{"pr": 1}, [{"pr": 1, "ids": ["101"], "by": "a"}], [{"pr": 1, "ids": [101]}]]),
            ("parameters.agent_review_rounds", at(("parameters", "agent_review_rounds")), [None, 1], [0, True, "5"]),
            ("watch", at(("watch",)), [None], [{"phase": "stopped"}, "off"]),
        ]
        for field, mutate, valid, invalid in cases:
            for value, accepted in [(value, True) for value in valid] + [(value, False) for value in invalid]:
                with self.subTest(field=field, value=value):
                    state = documented_ledger()
                    mutate(state, value)
                    if accepted:
                        validate_ledger(state)
                    else:
                        with self.assertRaises(ValueError):
                            validate_ledger(state)

    def test_equal_updates_rank_by_name(self):
        same = "2026-11-25T18:00:00Z"
        agents = {
            "zeta": agent(last_update=same),
            "alpha": agent(last_update=same),
            "alpha-rev": agent(role="reviewer", reviews="alpha", last_update=same),
            "mid": agent(last_update=same),
        }
        rows = table_rows(render_pew(ledger(agents), NOW, fetcher({})))
        self.assertEqual([row[1].split("**")[1] for row in rows], ["D-alpha", "R-alpha-rev", "D-mid", "D-zeta"])

    def test_footnote_text_is_escaped(self):
        state = ledger({"a|b": agent(author_action="x|y\nz")}, author_actions=["a|b\nc"])
        self.assertEqual(footnotes(render_pew(state, NOW, fetcher({}))), ["x\\|y z", "a\\|b c"])

    def test_campaign_author_actions_are_listed(self):
        state = ledger({"a": agent(author_action="review the Draft")}, author_actions=["delete retired worktrees", "pick a merge window"])
        output = render_pew(state, NOW, fetcher({}))
        self.assertEqual(
            footnotes(output),
            ["review the Draft", "delete retired worktrees", "pick a merge window"],
        )

    def test_header_timezone_and_watch(self):
        cases = [
            ("winter zone with active watch", "America/Los_Angeles", NOW, {"phase": "watching", "deadline_at": "2026-11-26T04:49:55Z"}, "PEW · 2026-11-25 12:50 PST · watch on until 11-25 20:49"),
            ("summer daylight time", "America/Los_Angeles", datetime(2026, 7, 1, 12, 0, tzinfo=timezone.utc), None, "PEW · 2026-07-01 05:00 PDT · watch off"),
            ("expired watch is off", "UTC", NOW, {"phase": "watching", "deadline_at": "2026-11-25T20:00:00Z"}, "PEW · 2026-11-25 20:50 UTC · watch off"),
            ("stop requested", "Asia/Tokyo", NOW, {"phase": "stopping", "deadline_at": "2026-11-26T20:00:00Z"}, "PEW · 2026-11-26 05:50 JST · watch stopping"),
        ]
        for name, zone, now, watch, header in cases:
            with self.subTest(name):
                state = ledger({}, watch=watch)
                state["parameters"]["display_timezone"] = zone
                self.assertEqual(render_pew(state, now, fetcher({})).splitlines()[0], header)

    def test_row_times_use_display_zone_and_date(self):
        agents = {
            "today": agent(last_update="2026-11-25T08:05:00Z"),
            "yesterday": agent(last_update="2026-11-25T07:59:00Z"),
        }
        rows = table_rows(render_pew(ledger(agents), NOW, fetcher({})))
        self.assertEqual([row[3].rsplit(" ", 2)[-2:] for row in rows], [["pushed", "00:05"], ["11-24", "23:59"]])

    def test_invalid_ledger_fails(self):
        cases = [
            ("no display timezone", {"agents": {}}),
            ("relative artifact path", ledger({"a": agent(artifacts={"report": {"path": "r.md", "at": ""}})})),
            ("artifact without an object", ledger({"a": agent(artifacts={"report": "/r.md"})})),
            ("artifact holding a review URL", ledger({"a": agent(artifacts={"review": {"path": "https://github.com/o/r/pull/1#pullrequestreview-1", "at": "2026-11-25T18:00:00Z"}})})),
            ("verdict ref not a string", ledger({}, prs={"1": {"review_verdict": {**SATISFIED, "ref": 5}}})),
            ("review_history not a list", ledger({}, prs={"1": {"review_history": {"round": 1}}})),
            ("review_history with a short head", ledger({}, prs={"1": {"review_history": [{"round": 1, "head": "abcdef1", "verdict": "satisfied"}]}})),
            ("review_history with an unknown verdict", ledger({}, prs={"1": {"review_history": [{"round": 1, "head": HEAD, "verdict": "lgtm"}]}})),
            ("agents not an object", ledger([])),
            ("agent not an object", ledger({"a": "implementer"})),
            ("prs not a list", ledger({"a": agent(prs="1138")})),
            ("watch without deadline", ledger({}, watch={"phase": "watching"})),
            ("reviews a list", ledger({"a": agent(role="reviewer", reviews=["b"])})),
            ("reviews zero", ledger({"a": agent(role="reviewer", reviews=0)})),
            ("reviews false", ledger({"a": agent(role="reviewer", reviews=False)})),
            ("reviews empty object", ledger({"a": agent(role="reviewer", reviews={})})),
            ("reviews empty string", ledger({"a": agent(role="reviewer", reviews="")})),
            ("author_actions a string", ledger({}, author_actions="delete worktrees")),
            ("author_actions empty string", ledger({}, author_actions="")),
            ("author_actions empty object", ledger({}, author_actions={})),
            ("author_actions with an empty entry", ledger({}, author_actions=["delete worktrees", ""])),
            ("author_action_at not a string", ledger({"a": agent(author_action_at=5)})),
            ("author_action_at not a timestamp", ledger({"a": agent(author_action_at="yesterday")})),
            ("author_action_at without a zone", ledger({"a": agent(author_action_at="2026-11-25T18:00:00")})),
            ("prs not an object", ledger({}, prs=[])),
            ("unknown gate", ledger({}, prs={"1": {"gate": "approved"}})),
            ("negative round", ledger({}, prs={"1": {"gate": "agent_review", "review_round": -1}})),
            ("boolean round", ledger({}, prs={"1": {"gate": "agent_review", "review_round": True}})),
            ("string round", ledger({}, prs={"1": {"gate": "agent_review", "review_round": "2"}})),
            ("approval without head", ledger({}, prs={"1": {"gate": "owner_approved", "owner_approval": {**APPROVAL, "head": ""}}})),
            ("approval with unknown source", ledger({}, prs={"1": {"gate": "owner_approved", "owner_approval": {**APPROVAL, "source": "slack"}}})),
            ("approval without time", ledger({}, prs={"1": {"gate": "owner_approved", "owner_approval": {**APPROVAL, "at": None}}})),
            ("owner_approved without approval", ledger({}, prs={"1": {"gate": "owner_approved"}})),
            ("ready without approval", ledger({}, prs={"1": {"gate": "ready"}})),
            ("approval head is a prefix", ledger({}, prs={"1": {"gate": "owner_approved", "owner_approval": {**APPROVAL, "head": "8"}}})),
            ("approval head is uppercase", ledger({}, prs={"1": {"gate": "owner_approved", "owner_approval": {**APPROVAL, "head": HEAD.upper()}}})),
            ("validation with unknown result", ledger({}, prs={"1": {"local_validation": {"head": HEAD, "result": "ok", "at": "2026-11-25T18:00:00Z"}}})),
            ("validation without head", ledger({}, prs={"1": {"local_validation": {"result": "pass", "at": "2026-11-25T18:00:00Z"}}})),
            ("validation head is short", ledger({}, prs={"1": {"local_validation": {"head": "abcdef1", "result": "pass", "at": "2026-11-25T18:00:00Z"}}})),
            ("verdict with unknown value", ledger({}, prs={"1": {"review_verdict": {**SATISFIED, "verdict": "lgtm"}}})),
            ("verdict head is short", ledger({}, prs={"1": {"review_verdict": {**SATISFIED, "head": "abcdef1"}}})),
            ("zero round cap", ledger({}, parameters={"display_timezone": "UTC", "agent_review_rounds": 0})),
            ("boolean round cap", ledger({}, parameters={"display_timezone": "UTC", "agent_review_rounds": True})),
            ("string round cap", ledger({}, parameters={"display_timezone": "UTC", "agent_review_rounds": "5"})),
            ("unknown timezone", {"parameters": {"display_timezone": "Mars/Olympus"}, "agents": {}}),
        ]
        for name, state in cases:
            with self.subTest(name), self.assertRaises(ValueError):
                render_pew(state, NOW, fetcher({}))

    def test_ci_and_pr_markers(self):
        cases = [
            ("fail", ["pass", "fail"], "fail"),
            ("cancel", ["cancel", "skipping"], "fail"),
            ("fail beats pending", ["fail", "pending"], "fail"),
            ("no required checks", [], "absent"),
            ("pass", ["pass", "pass"], "pass"),
            ("pass and skipping", ["pass", "skipping"], "skipped"),
            ("all skipping", ["skipping"], "skipped"),
            ("pending and skipping", ["pending", "skipping"], "pending"),
            ("unknown bucket", ["pass", "neutral"], "unknown"),
            ("unknown bucket with skipping", ["skipping", "stale"], "unknown"),
        ]
        for name, buckets, verdict in cases:
            with self.subTest(name):
                self.assertEqual(ci_verdict({"required_checks": [{"name": "c", "bucket": b} for b in buckets]}), verdict)
        self.assertEqual(ci_verdict(None), "unknown")
        markers = [
            ("draft", pull(draft=True), "🟡 Draft"),
            ("ready", pull(), "🟢 Ready"),
            ("merged", pull(state="MERGED"), "🟣 Merged"),
            ("closed", pull(state="CLOSED"), "⚫ Closed"),
            ("unrecognized state", pull(state="LOCKED"), "⚪ Unknown"),
            ("unavailable", None, "⚪ Unknown"),
        ]
        for name, pr, marker in markers:
            with self.subTest(name):
                self.assertEqual(pr_marker(pr), marker)

    def test_run_gh(self):
        completed = lambda code, stdout="", stderr="": subprocess.CompletedProcess([], code, stdout, stderr)
        cases = [
            ("pending checks exit 8 with JSON", completed(8, '[{"bucket":"pending"}]'), '[{"bucket":"pending"}]', None),
            ("failing checks exit 1 with JSON", completed(1, '[{"bucket":"fail"}]'), '[{"bucket":"fail"}]', None),
            ("no checks reported", completed(1, stderr="no checks reported on the 'x' branch"), "", None),
            ("no required checks reported", completed(1, stderr="no required checks reported on the 'x' branch"), "", None),
            ("non-zero with empty stdout", completed(1, stderr="HTTP 502\nbad gateway"), None, RuntimeError),
            ("empty output", completed(0), "", None),
            ("gh missing", FileNotFoundError("gh"), None, OSError),
        ]
        for name, result, expected, error in cases:
            with self.subTest(name):
                side_effect = result if isinstance(result, Exception) else [result]
                with mock.patch("pew.subprocess.run", side_effect=side_effect):
                    if error:
                        with self.assertRaises(error):
                            run_gh(Path("/"), "pr", "checks", "1")
                    else:
                        self.assertEqual(run_gh(Path("/"), "pr", "checks", "1"), expected)

    def test_gh_pr_fetcher_without_required_checks_is_absent(self):
        outputs = [
            subprocess.CompletedProcess([], 0, '{"url": "u", "title": "A PR title", "state": "OPEN", "isDraft": true, "reviewDecision": ""}', ""),
            subprocess.CompletedProcess([], 1, "", "no required checks reported on the 'x' branch"),
            subprocess.CompletedProcess([], 8, '[{"name": "license/cla", "bucket": "pending"}]', ""),
        ]
        with mock.patch("pew.subprocess.run", side_effect=outputs) as gh:
            pr = gh_pr_fetcher(Path("/"))("1")
        self.assertIn("title", gh.call_args_list[0].args[0][-1].split(","))
        self.assertEqual(gh.call_count, 3)
        self.assertEqual(pr["title"], "A PR title")
        self.assertEqual(ci_verdict(pr), "absent")
        self.assertEqual(pr["checks"], [{"name": "license/cla", "bucket": "pending"}])

    def test_footnotes_keep_multiline_text_on_one_line(self):
        def failing(number):
            raise RuntimeError("HTTP 502\nbad gateway")
        notes = footnotes(render_pew(ledger({"a": agent(prs=["1"])}), NOW, failing))
        self.assertEqual(notes, ["#1: GitHub unavailable: HTTP 502 bad gateway"])

    def test_main_reads_ledger_and_reports_errors(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "campaign.json"
            path.write_text(json.dumps(ledger({"a": agent(prs=["9"])})))
            stdout = io.StringIO()
            with mock.patch("sys.stdout", stdout):
                code = main(["--state", str(path), "--now", "2026-11-25T20:50:00Z"], lambda cwd: fetcher({"9": pull()}))
            self.assertEqual(code, 0)
            self.assertTrue(stdout.getvalue().startswith("PEW · 2026-11-25 12:50 PST · watch off\n"))

            path.write_text("[]")
            with mock.patch("sys.stderr", io.StringIO()):
                self.assertEqual(main(["--state", str(path)], lambda cwd: fetcher({})), 1)

    def test_main_defaults_to_the_main_checkout_ledger(self):
        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory).resolve()
            subprocess.run(["git", "init", "-q", str(repo)], check=True)
            (repo / ".sdlc").mkdir()
            (repo / ".sdlc" / "campaign.json").write_text(json.dumps(ledger({"a": agent()})))
            (repo / "sub").mkdir()
            stdout = io.StringIO()
            with mock.patch.dict("os.environ", {"BUILD_WORKING_DIRECTORY": str(repo / "sub")}), mock.patch("sys.stdout", stdout):
                code = main(["--now", "2026-11-25T20:50:00Z"], lambda cwd: fetcher({}))
            self.assertEqual(code, 0)
            self.assertEqual([row[1] for row in table_rows(stdout.getvalue())], ["🔨 **D-a** (opus-5.5) — *Ship a change*"])

    def test_main_links_relative_to_main_checkout_from_linked_worktree_and_explicit_state(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory).resolve()
            repo, linked, outside = (base / name for name in ("repo", "linked", "outside"))
            outside.mkdir()
            subprocess.run(["git", "init", "-q", str(repo)], check=True)
            subprocess.run(["git", "-C", str(repo), "-c", "user.name=Fixture", "-c", "user.email=fixture@example.test",
                            "commit", "-q", "--no-gpg-sign", "--allow-empty", "-m", "fixture"], check=True)
            subprocess.run(["git", "-C", str(repo), "worktree", "add", "-q", "--detach", str(linked)], check=True)
            path = repo / ".sdlc" / "campaign.json"
            artifact = repo / ".sdlc" / "plan [draft].md"
            path.parent.mkdir()
            artifact.write_text("clickable report")
            path.write_text(json.dumps(ledger({}, author_actions=[{"text": "Read", "links": [str(artifact)]}])))
            for cwd, args in ((repo, []), (linked, []), (linked, ["--state", str(path)]), (outside, ["--state", str(path)])):
                with self.subTest(cwd=cwd, args=args), mock.patch.dict("os.environ", {"BUILD_WORKING_DIRECTORY": str(cwd)}):
                    stdout = io.StringIO()
                    with mock.patch("sys.stdout", stdout):
                        self.assertEqual(main(args + ["--now", "2026-11-25T20:50:00Z"], lambda unused: fetcher({})), 0)
                    self.assertEqual(user_actions(stdout.getvalue()), [rf"Read · [.sdlc/plan \[draft\].md]({artifact.as_uri()})"])

    def test_explicit_state_without_a_checkout_keeps_absolute_file_link(self):
        with tempfile.TemporaryDirectory() as directory:
            cwd = Path(directory)
            state = cwd / "campaign.json"
            artifact = cwd / "unversioned plan.md"
            state.write_text(json.dumps(ledger({}, author_actions=[{"text": "Read", "links": [str(artifact)]}])))
            with mock.patch.dict("os.environ", {"BUILD_WORKING_DIRECTORY": directory}), mock.patch("sys.stdout", io.StringIO()) as stdout:
                self.assertEqual(main(["--state", str(state)], lambda unused: fetcher({})), 0)
            self.assertEqual(user_actions(stdout.getvalue()), [f"Read · <{artifact.as_uri()}>"])


if __name__ == "__main__":
    unittest.main()
