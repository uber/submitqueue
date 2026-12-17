#!/usr/bin/env python3
"""Render the PEW dashboard as Markdown from the campaign ledger and GitHub.

The ledger fields read here are documented in references/watch.md. The script
never writes the ledger; PR state and required checks come from `gh`. Zone data
comes from the system tzdata through `zoneinfo`; no tzdata package is bundled.
"""

from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime, timezone
import html
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from typing import Callable
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from agent_roles import canonical_agent_role
from worktree_control import sdlc_root

WORKING_ICON = "⚙️"
DORMANT_ICON = "🌴"
DONE_ICON = "✅"
AUTHOR_ICON = "🙋"
ROLE_LABELS = {"investigator": ("I-", "🔎"), "developer": ("D-", "🔨"), "reviewer": ("R-", "🧐")}
UNKNOWN = "unknown"
CI_MARKERS = {"pass": "🟢", "pending": "🟡", "fail": "🔴"}
CHECK_BUCKETS = {"pass", "fail", "pending", "skipping", "cancel"}
GATES = {"agent_review", "escalated", "owner_review", "owner_approved", "ready"}
FULL_SHA = re.compile(r"[0-9a-f]{40}")
PR_ACTION_URL = re.compile(r"(https://github\.com/[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+/pull/([0-9]+))/?(?:\?[^\s<>#\\]*)?")
HEAD_RECORDS = {
    "owner_approval": ("source", {"pr_comment", "prompt"}),
    "local_validation": ("result", {"pass", "fail"}),
    "review_verdict": ("verdict", {"satisfied", "changes_needed"}),
}
DEFAULT_REVIEW_ROUNDS = 5
OUTREACH_ACTIONS = {"enqueue", "remove"}
HEADER = "| State | Agent / work | PR / state / artifacts | Next step / last action |\n|---|---|---|---|"

PRFetcher = Callable[[str], dict]


def parse_timestamp(value: str) -> datetime:
    result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if result.tzinfo is None:
        raise ValueError(f"timestamp {value!r} must include a timezone")
    return result


def format_row_time(value: str | None, now: datetime, zone: ZoneInfo) -> str:
    if not value:
        return UNKNOWN
    local = parse_timestamp(value).astimezone(zone)
    return local.strftime("%H:%M" if local.date() == now.astimezone(zone).date() else "%m-%d %H:%M")


def cell_text(value) -> str:
    if value is None or value == "":
        return UNKNOWN
    return str(value).replace("\n", " ").replace("|", "\\|")


def markdown_text(value) -> str:
    """Keep ledger prose literal inside the formatting owned by the renderer."""
    text = UNKNOWN if value is None or value == "" else str(value).replace("\n", " ").replace("\r", " ")
    return re.sub(r"([\\`*_\[\]|])", r"\\\1", html.escape(text, quote=False))


def watch_summary(watch: dict | None, now: datetime, zone: ZoneInfo) -> str:
    if not watch:
        return "watch off"
    deadline = parse_timestamp(watch["deadline_at"])
    if watch.get("phase") in ("starting", "watching") and now < deadline:
        return "watch on until " + deadline.astimezone(zone).strftime("%m-%d %H:%M")
    if watch.get("phase") == "stopping":
        return "watch stopping"
    return "watch off"


def run_gh(cwd: Path, *args: str) -> str:
    # `gh pr checks` exits non-zero while checks are pending or failing but
    # still prints the JSON, so the exit status is only fatal without output.
    completed = subprocess.run(["gh", *args], cwd=cwd, text=True, capture_output=True)
    if completed.stdout.strip():
        return completed.stdout
    if completed.returncode == 0 or re.search(r"\bno\b.*\bchecks\b", completed.stderr, re.IGNORECASE):
        return ""
    raise RuntimeError(completed.stderr.strip() or f"gh {' '.join(args)} exited {completed.returncode}")


def gh_pr_fetcher(cwd: Path) -> PRFetcher:
    def fetch(number: str) -> dict:
        pr = json.loads(run_gh(cwd, "pr", "view", number, "--json", "url,title,state,isDraft,headRefOid,reviewDecision,mergedAt,closedAt"))
        pr["required_checks"] = json.loads(run_gh(cwd, "pr", "checks", number, "--required", "--json", "name,bucket") or "[]")
        pr["checks"] = json.loads(run_gh(cwd, "pr", "checks", number, "--json", "name,bucket") or "[]")
        return pr
    return fetch


def pr_marker(pr: dict | None) -> str:
    if pr is None:
        return "⚪ Unknown"
    if pr.get("state") == "OPEN":
        return "🟡 Draft" if pr.get("isDraft") else "🟢 Ready"
    return {"MERGED": "🟣 Merged", "CLOSED": "⚫ Closed"}.get(pr.get("state"), "⚪ Unknown")


def ci_verdict(pr: dict | None) -> str:
    if pr is None:
        return UNKNOWN
    buckets = {check["bucket"] for check in pr["required_checks"]}
    if not buckets:
        return "absent"
    if buckets & {"fail", "cancel"}:
        return "fail"
    if buckets - CHECK_BUCKETS:
        return UNKNOWN
    if "pending" in buckets:
        return "pending"
    if buckets == {"pass"}:
        return "pass"
    return "skipped" if buckets <= {"pass", "skipping"} else UNKNOWN


def ci_marker(pr: dict | None) -> str:
    verdict = ci_verdict(pr)
    return f"{CI_MARKERS.get(verdict, '⚪')} {verdict}"


def short_sha(sha: str | None) -> str:
    return sha[:7] if sha else UNKNOWN


def owner_gate(pr: dict | None, record: dict, cap: int) -> tuple[str, str | None]:
    """Returns the PR cell's gate text and the owner's pending action, if any; only open PRs have a gate."""
    if pr is None or pr.get("state") != "OPEN":
        return "", None
    gate, rounds, head = record.get("gate"), record.get("review_round") or 0, short_sha(pr.get("headRefOid"))
    approved = (record.get("owner_approval") or {}).get("head")
    if gate == "escalated" or (gate == "agent_review" and rounds > cap):
        return f"⛔ agent review {rounds}/{cap}", "agent review reached the round cap with the reviewer unsatisfied; decide how to proceed"
    if gate == "agent_review":
        return f"🧐 agent review {rounds}/{cap}", None
    if gate == "owner_review":
        return f"{AUTHOR_ICON} owner review", f"waiting for your review at {head}; approve with a PR comment `owner-approved {head}` or in the prompt"
    if gate == "owner_approved" and approved != pr.get("headRefOid"):
        return f"{AUTHOR_ICON} re-approval", f"head moved to {head} after your approval of {short_sha(approved)}; review again"
    if gate == "owner_approved":
        return f"✅ owner approved {head}", None
    return ("", None) if gate == "ready" else ("gate?", None)


def pr_state_entry(pr: dict | None, record: dict, cap: int) -> str:
    if pr is not None and pr.get("state") == "MERGED":
        return pr_marker(pr)
    gate = owner_gate(pr, record, cap)[0]
    return f"{pr_marker(pr)} · {ci_marker(pr)}" + (f" · {gate}" if gate else "")


def gate_footnotes(number: str, pr: dict | None, record: dict) -> list[str]:
    if pr is None or pr.get("state") != "OPEN":
        return []
    gate, head = record.get("gate"), pr.get("headRefOid")
    notes = []
    if not pr.get("isDraft") and not (gate in ("owner_approved", "ready") and record.get("owner_approval")):
        notes.append(f"#{number}: Ready without a recorded owner approval")
    if pr.get("isDraft") and gate == "ready":
        notes.append(f"#{number}: gate ready but GitHub shows Draft")
    if gate in ("owner_review", "owner_approved"):
        verdict, validation = record.get("review_verdict") or {}, record.get("local_validation") or {}
        if not (verdict.get("verdict") == "satisfied" and verdict.get("head") == head):
            notes.append(f"#{number}: no satisfied reviewer verdict recorded for {short_sha(head)}")
        if not (validation.get("result") == "pass" and validation.get("head") == head):
            notes.append(f"#{number}: no passing local validation recorded for {short_sha(head)}")
    return notes


def author_action_reevaluation(agent: dict, prs: dict) -> str:
    if not agent.get("author_action_at"):
        return " (author_action_at missing: re-evaluate)"
    since = parse_timestamp(agent["author_action_at"])
    for number in agent.get("prs") or []:
        pr = prs[str(number)][0]
        # GitHub can record closedAt a second after mergedAt; an action set at the merge time must not look stale.
        ended = pr and pr.get("state") in ("MERGED", "CLOSED") and (pr.get("mergedAt") or pr.get("closedAt"))
        if ended and parse_timestamp(ended) > since:
            return " (PR merged or closed since: re-evaluate)"
    return ""


def pr_footnotes(number: str, pr: dict | None, error: str | None) -> list[str]:
    if pr is None:
        return [f"#{number}: GitHub unavailable: {cell_text(error)}"]
    if pr.get("state") != "OPEN":
        return []
    notes = [f"#{number}: {pr['reviewDecision'].lower().replace('_', ' ')}"] if pr.get("reviewDecision") else []
    required = {check["name"] for check in pr["required_checks"]}
    for check in pr["checks"]:
        if check["name"] not in required and check["bucket"] in ("pending", "fail", "cancel"):
            notes.append(f"#{number}: {cell_text(check['name'])} {check['bucket']}")
    return notes


def agent_display_names(agents: dict) -> dict[str, str]:
    names = {}
    for key, agent in agents.items():
        role = canonical_agent_role(agent.get("role"))
        prefix, _ = ROLE_LABELS.get(role, ("", ""))
        slug = key.removesuffix(f"-{role}")
        if role == "developer" and slug == key:
            slug = key.removesuffix("-implementer")
        names[key] = key if not prefix or key.startswith(prefix) else prefix + (slug or key)
    counts = Counter(names.values())
    return {key: key if name in agents or counts[name] > 1 else name for key, name in names.items()}


def agent_label(display_name: str, agent: dict) -> str:
    _, icon = ROLE_LABELS.get(canonical_agent_role(agent.get("role")), ("", ""))
    marker = f"{icon} " if icon else ""
    model = markdown_text(agent.get("model")) if agent.get("model") else "model?"
    task = markdown_text(agent.get("task") or "Description not recorded")
    return f"{marker}**{markdown_text(display_name)}** ({model}) — *{task}*"


def agent_numbers(agent: dict) -> list[str]:
    return [str(number) for number in agent.get("prs") or []]


def local_file_link(path: Path, repo_root: Path | None = None) -> str:
    target = path.as_uri()
    if repo_root is not None and ".." not in path.parts and path.is_relative_to(repo_root):
        return f"[{markdown_text(path.relative_to(repo_root).as_posix())}]({target})"
    return f"<{target}>"


def artifact_links(name: str, agent: dict, repo_root: Path | None = None) -> list[str]:
    links = []
    for kind, artifact in sorted((agent.get("artifacts") or {}).items()):
        if not isinstance(artifact, dict) or not Path(artifact.get("path") or "").is_absolute():
            raise ValueError(f"agent {name}: artifact {kind} must be an object with an absolute path")
        links.append(local_file_link(Path(artifact["path"]), repo_root))
    return links


def pr_entries(agent: dict, prs: dict, records: dict, cap: int) -> list[str]:
    entries = []
    for n in agent_numbers(agent):
        pr = prs[n][0]
        link = (pr or {}).get("url") or f"#{n}"
        entries.append(f"{link} {pr_state_entry(pr, records.get(n) or {}, cap)}")
    return entries


def needs_author(name: str, agent: dict, prs: dict, records: dict, cap: int) -> bool:
    owned = [n for n in agent_numbers(agent) if (records.get(n) or {}).get("owner") == name]
    return bool(agent.get("author_action")) or any(owner_gate(prs[n][0], records.get(n) or {}, cap)[1] for n in owned)


def reviewer_stats(name: str, records: dict) -> str:
    passes = [entry for record in records.values() for entry in record.get("review_history") or [] if entry.get("reviewer") == name]
    if not passes:
        return ""
    comments = sum(entry.get("comments") or 0 for entry in passes)
    return f" · 🧐 {len(passes)} pass{'es' if len(passes) != 1 else ''}, {comments} comment{'s' if comments != 1 else ''}"


def activity_text(agent: dict, now: datetime, zone: ZoneInfo) -> str:
    return f"{cell_text(agent.get('next_step'))} · {cell_text(agent.get('last_action'))} {format_row_time(agent.get('last_update'), now, zone)}"


def render_agent_row(name: str, display_name: str, agent: dict, bound_reviewer: bool, prs: dict, records: dict, cap: int, now: datetime, zone: ZoneInfo) -> list[str]:
    """A bound reviewer's row omits its PRs and their state, which its developer's row directly above already shows."""
    items = [] if bound_reviewer else pr_entries(agent, prs, records, cap)
    items += artifact_links(name, agent)
    author = f"{AUTHOR_ICON} " if needs_author(name, agent, prs, records, cap) else ""
    stats = reviewer_stats(name, records) if agent.get("role") == "reviewer" else ""
    return [
        {"working": WORKING_ICON, "idle": DORMANT_ICON, "done": DONE_ICON}.get(agent.get("state"), "❔"),
        agent_label(display_name, agent),
        "; ".join(items) or ("" if bound_reviewer else "—"),
        f"{author}{activity_text(agent, now, zone)}{stats}",
    ]


def action_reference(value: str, titles_by_url: dict[str, str], repo_root: Path | None = None) -> str:
    match = PR_ACTION_URL.fullmatch(value)
    if not match:
        path = Path(value)
        return local_file_link(path, repo_root) if path.is_absolute() else value
    title = titles_by_url.get(match[1].lower())
    destination = html.escape(value, quote=False)
    if "(" in destination or ")" in destination:
        destination = f"<{destination}>"
    label = f"#{match[2]}"
    if title:
        # A URL or email in the title is display text, not a second link.
        title_text = markdown_text(title).replace("://", "&#58;//").replace("@", "&#64;")
        title_text = re.sub(r"(?i)\bwww\.", lambda match: match[0][:-1] + "&#46;", title_text)
        label += f" — {title_text}"
    return f"[{label}]({destination})"


def pr_action_reference(number: str, pr: dict | None, record: dict, titles_by_url: dict[str, str]) -> str:
    url = record.get("url") or (number if number.startswith("https://") else None) or (pr or {}).get("url")
    return action_reference(url, titles_by_url) if isinstance(url, str) else f"#{number}"


def owner_approval_pr_url(number: str, pr: dict, record: dict) -> str | None:
    url, head = pr.get("url"), pr.get("headRefOid")
    live = PR_ACTION_URL.fullmatch(url) if isinstance(url, str) else None
    if not live or not isinstance(head, str) or not FULL_SHA.fullmatch(head):
        return None
    numeric = number.isascii() and number.isdigit()
    if numeric and number != live[2]:
        return None
    for reference in (None if numeric else number, record.get("url")):
        if reference is None or reference == "":
            continue
        known = PR_ACTION_URL.fullmatch(reference) if isinstance(reference, str) else None
        if not known or known[1].lower() != live[1].lower():
            return None
    return url


def user_action_items(state: dict, active: dict, prs: dict, records: dict, cap: int, repo_root: Path | None) -> list[str]:
    """Order decisions by immutable task creation, never dashboard activity."""
    agents = state.get("agents") or {}
    issues = state.get("issues") or {}
    issue_registration = {issue: index for index, issue in enumerate(issues)}
    agent_registration = {name: len(issues) + index for index, name in enumerate(agents)}
    earliest = datetime.min.replace(tzinfo=timezone.utc)
    actions = {}
    titles_by_url = {
        match[1].lower(): pr["title"].strip()
        for pr, _ in prs.values()
        if pr and isinstance(pr.get("url"), str) and (match := PR_ACTION_URL.fullmatch(pr["url"]))
        and isinstance(pr.get("title"), str) and pr["title"].strip()
    }

    def add(text: str, name: str | None, links: list[str], created_at: str | None = None, issue: str | None = None):
        agent = agents.get(name, {})
        issue = issue or agent.get("issue")
        if issue in issues:
            created_at = issues[issue].get("created_at")
            registration = issue_registration[issue]
        else:
            created_at = created_at or agent.get("created_at")
            registration = agent_registration.get(name, len(issues) + len(agents))
        key = (parse_timestamp(created_at) if created_at else earliest, registration)
        identity = ("issue", issue) if issue in issues else ("agent", name) if name else ("campaign", created_at)
        action = actions.setdefault((identity, text), (key, text, [], issue if issue in issues else name or "Campaign"))
        action[2].extend(ref for ref in links if ref not in action[2])

    # Iterate ledger registration order, not the table's last-activity order.
    for name, entry in active.items():
        if entry.get("author_action"):
            links = [pr_action_reference(n, prs[n][0], records.get(n) or {}, titles_by_url) for n in agent_numbers(entry)]
            links += artifact_links(name, entry, repo_root)
            add(markdown_text(entry["author_action"]) + author_action_reevaluation(entry, prs), name, links)
        for n in agent_numbers(entry):
            record, pr = records.get(n) or {}, prs[n][0]
            if record.get("owner") != name or pr is None:
                continue
            action = owner_gate(pr, record, cap)[1]
            if not action:
                continue
            if record.get("gate") in ("owner_review", "owner_approved"):
                url = owner_approval_pr_url(n, pr, record)
                if url is None:
                    continue
                reference = action_reference(url, titles_by_url)
            else:
                reference = pr_action_reference(n, pr, record, titles_by_url)
            add(f"{reference} — {action}", name, [])
    for entry in state.get("author_actions") or []:
        entry = {"text": entry} if isinstance(entry, str) else entry
        add(markdown_text(entry["text"]), entry.get("agent"), [action_reference(ref, titles_by_url, repo_root) for ref in entry.get("links") or []], entry.get("created_at"), entry.get("issue"))
    text_counts = {}
    for _, text, _, _ in actions.values():
        text_counts[text] = text_counts.get(text, 0) + 1
    rendered = []
    # Stable sort preserves listed-PR and decision order within one task.
    for _, text, refs, context in sorted(actions.values(), key=lambda action: action[0]):
        label = f"**{markdown_text(context)}**: " if text_counts[text] > 1 else ""
        rendered.append(label + text + (" · " + " ".join(refs) if refs else ""))
    return rendered


def require(condition, message: str) -> None:
    if not condition:
        raise ValueError(message)


def is_count(value, minimum: int = 0) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= minimum


def is_optional_text(value) -> bool:
    return value is None or isinstance(value, str)


def validate_optional_timestamp(value, where: str) -> None:
    if value is not None:
        require(isinstance(value, str), f"{where} must be a UTC timestamp or null")
        parse_timestamp(value)


def validate_head_record(entry, where: str, kind: str, allowed: set, timed: bool = True) -> None:
    if entry is None:
        return
    require(isinstance(entry, dict), f"{where} must be an object")
    require(isinstance(entry.get("head"), str) and FULL_SHA.fullmatch(entry["head"]), f"{where}.head must be a full 40-character commit SHA")
    require(entry.get(kind) in allowed, f"{where}.{kind} must be one of {sorted(allowed)}")
    require(is_optional_text(entry.get("ref")), f"{where}.ref must be a string or null")
    if timed:
        require(entry.get("at") is not None, f"{where}.at is required")
        validate_optional_timestamp(entry["at"], f"{where}.at")


def validate_list(value, where: str) -> list:
    require(value is None or isinstance(value, list), f"{where} must be a list or null")
    return value or []


def validate_pr_record(number: str, record: dict) -> None:
    where = f"PR {number}"
    require(record.get("gate") is None or record["gate"] in GATES, f"{where}: gate must be one of {sorted(GATES)}")
    require(record.get("review_round") is None or is_count(record["review_round"]), f"{where}: review_round must be a non-negative integer")
    for field, (kind, allowed) in HEAD_RECORDS.items():
        validate_head_record(record.get(field), f"{where} {field}", kind, allowed)
    for index, entry in enumerate(validate_list(record.get("review_history"), f"{where} review_history")):
        entry_where = f"{where} review_history[{index}]"
        validate_head_record(entry, entry_where, "verdict", HEAD_RECORDS["review_verdict"][1], timed=False)
        require(is_count(entry.get("round"), 1) and is_count(entry.get("must_fix")), f"{entry_where} needs round >= 1 and a must_fix count")
        require(entry.get("reviewer") is None or (isinstance(entry["reviewer"], str) and entry["reviewer"]), f"{entry_where}.reviewer must be an agent name or null")
        require(entry.get("comments") is None or is_count(entry["comments"]), f"{entry_where}.comments must be a non-negative integer or null")
    approval = record.get("owner_approval") or {}
    validate_optional_timestamp(approval.get("comment_created_at"), f"{where} owner_approval.comment_created_at")
    commands = validate_list((record.get("local_validation") or {}).get("commands"), f"{where} local_validation.commands")
    require(all(isinstance(command, str) for command in commands), f"{where} local_validation.commands must be strings")
    for index, receipt in enumerate(validate_list(record.get("outreach"), f"{where} outreach")):
        receipt_where = f"{where} outreach[{index}]"
        require(isinstance(receipt, dict) and receipt.get("action") in OUTREACH_ACTIONS, f"{receipt_where}.action must be one of {sorted(OUTREACH_ACTIONS)}")
        require(receipt.get("at") is not None and is_optional_text(receipt.get("ref")), f"{receipt_where} needs at and a string or null ref")
        validate_optional_timestamp(receipt["at"], f"{receipt_where}.at")
    if record.get("gate") in ("owner_approved", "ready"):
        require(record.get("owner_approval") is not None, f"{where}: gate {record['gate']} requires owner_approval")


def validate_agent(name: str, agent: dict) -> None:
    require(isinstance(agent, dict), f"agent {name} must be an object")
    numbers = validate_list(agent.get("prs"), f"agent {name}: prs")
    require(all(isinstance(n, (int, str)) and not isinstance(n, bool) for n in numbers), f"agent {name}: prs must be PR numbers")
    require(agent.get("artifacts") is None or isinstance(agent["artifacts"], dict), f"agent {name}: artifacts must be an object keyed by kind")
    reviews = agent.get("reviews")
    require(reviews is None or (isinstance(reviews, str) and reviews), f"agent {name}: reviews must be an agent name or null")
    require(is_optional_text(agent.get("author_action")), f"agent {name}: author_action must be a string or null")
    validate_optional_timestamp(agent.get("author_action_at"), f"agent {name}: author_action_at")
    validate_optional_timestamp(agent.get("last_update"), f"agent {name}: last_update")
    validate_optional_timestamp(agent.get("created_at"), f"agent {name}: created_at")
    require(is_optional_text(agent.get("task")), f"agent {name}: task must be a string or null")
    require(is_optional_text(agent.get("issue")), f"agent {name}: issue must be a string or null")
    require(agent.get("state") in (None, "working", "idle", "done"), f"agent {name}: state must be working, idle, done or null")
    completion = agent.get("completion")
    require(completion is None or isinstance(completion, dict), f"agent {name}: completion must be an object or null")
    cycle = (completion or {}).get("cycle")
    if agent.get("state") == "done":
        require(isinstance(cycle, dict) and bool(cycle.get("id")), f"agent {name}: done requires a completion cycle")
    if cycle is not None:
        require(isinstance(cycle, dict), f"agent {name}: completion.cycle must be an object")
        for field in ("done_at", "archive_by"):
            require(cycle.get(field) is not None, f"agent {name}: completion.cycle.{field} is required")
            validate_optional_timestamp(cycle[field], f"agent {name}: completion.cycle.{field}")


def review_round_cap(state: dict) -> int:
    cap = (state.get("parameters") or {}).get("agent_review_rounds")
    return DEFAULT_REVIEW_ROUNDS if cap is None else cap


def validate_ledger(state: dict) -> None:
    """Accepts exactly the shapes in the ledger example in references/watch.md; pew_test.py validates that example."""
    issues = state.get("issues")
    require(issues is None or isinstance(issues, dict), "ledger issues must be an object keyed by task ID")
    for issue, record in (issues or {}).items():
        require(isinstance(record, dict), f"issue {issue} must be an object")
        validate_optional_timestamp(record.get("created_at"), f"issue {issue}: created_at")
    agents = state.get("agents")
    require(agents is None or isinstance(agents, dict), "ledger agents must be an object keyed by agent name")
    for name, agent in (agents or {}).items():
        validate_agent(name, agent)
    records = state.get("prs")
    require(records is None or (isinstance(records, dict) and all(isinstance(r, dict) for r in records.values())), "ledger prs must be an object of PR records keyed by number")
    for number, record in (records or {}).items():
        validate_pr_record(number, record)
    require(is_count(review_round_cap(state), 1), "parameters.agent_review_rounds must be a positive integer")
    actions = validate_list(state.get("author_actions"), "ledger author_actions")
    for action in actions:
        if isinstance(action, str):
            require(bool(action), "ledger author_actions must not contain empty strings")
            continue
        require(isinstance(action, dict) and isinstance(action.get("text"), str) and bool(action["text"]), "ledger author_actions need non-empty text")
        validate_optional_timestamp(action.get("created_at"), "author_action.created_at")
        require(action.get("agent") is None or (isinstance(action["agent"], str) and action["agent"] in (agents or {})), "author_action.agent must name a registered agent")
        require(action.get("issue") is None or (isinstance(action["issue"], str) and action["issue"] in (issues or {})), "author_action.issue must name a registered issue")
        links = validate_list(action.get("links"), "author_action.links")
        require(all(isinstance(link, str) and (Path(link).is_absolute() or re.fullmatch(r"https://[^\s<>#]+", link)) for link in links), "author_action.links must be absolute paths or fragment-free HTTPS URLs")
    for index, reply in enumerate(validate_list(state.get("reply_ids"), "ledger reply_ids")):
        valid = isinstance(reply, dict) and isinstance(reply.get("pr"), (int, str)) and isinstance(reply.get("by"), str) and isinstance(reply.get("ids"), list)
        require(valid and all(is_count(reply_id, 1) for reply_id in reply["ids"]), f"reply_ids[{index}] needs pr, ids (positive integers) and by")
    watch = state.get("watch")
    require(watch is None or (isinstance(watch, dict) and watch.get("phase") and watch.get("deadline_at")), "ledger watch must be null or an object with phase and deadline_at")


def agent_display_groups(active: dict) -> list[tuple[str, list[str]]]:
    def last_update_key(name: str) -> datetime:
        value = active[name].get("last_update")
        return parse_timestamp(value) if value else datetime.min.replace(tzinfo=timezone.utc)

    bound = {
        name: agent["reviews"]
        for name, agent in active.items()
        if agent.get("role") == "reviewer" and canonical_agent_role(active.get(agent.get("reviews"), {}).get("role")) == "developer"
    }
    groups = {name: [name] for name in active if name not in bound}
    for reviewer in sorted(sorted(bound), key=last_update_key, reverse=True):
        groups[bound[reviewer]].append(reviewer)
    leads = sorted(sorted(groups), key=lambda lead: max(last_update_key(member) for member in groups[lead]), reverse=True)
    return [(lead, groups[lead][1:]) for lead in leads]


def render_pew(state: dict, now: datetime, fetch_pr: PRFetcher, repo_root: Path | None = None) -> str:
    validate_ledger(state)
    zone_name = (state.get("parameters") or {}).get("display_timezone")
    if not zone_name:
        raise ValueError("ledger parameters.display_timezone is not set")
    try:
        zone = ZoneInfo(zone_name)
    except (ZoneInfoNotFoundError, ValueError) as error:
        raise ValueError(f"display_timezone {zone_name!r} is not a known IANA zone in the system tzdata") from error
    agents = state.get("agents") or {}
    active = {name: agent for name, agent in agents.items() if not agent.get("archived")}

    prs: dict[str, tuple[dict | None, str | None]] = {}
    for agent in active.values():
        for number in agent.get("prs") or []:
            number = str(number)
            if number not in prs:
                try:
                    prs[number] = (fetch_pr(number), None)
                except (RuntimeError, OSError, ValueError) as error:
                    prs[number] = (None, str(error))

    groups = agent_display_groups(active)
    display_names = agent_display_names(agents)
    records = {str(number): record for number, record in (state.get("prs") or {}).items()}
    cap = review_round_cap(state)

    local_now = now.astimezone(zone)
    lines = [f"PEW · {local_now.strftime('%Y-%m-%d %H:%M %Z')} · {watch_summary(state.get('watch'), now, zone)}", "", HEADER]
    legacy_keys = []
    for lead, reviewers in groups:
        for key in (lead, *reviewers):
            name = display_names[key]
            row = render_agent_row(key, name, active[key], key in reviewers, prs, records, cap, now, zone)
            lines.append("| " + " | ".join(row) + " |")
            if name != key:
                legacy_keys.append(f"{markdown_text(name)} → {markdown_text(key)}")
    if legacy_keys:
        lines += ["", "Registered keys for lifecycle commands: " + "; ".join(legacy_keys)]

    actions = user_action_items(state, active, prs, records, cap, repo_root)
    lines += ["", "## Waiting for you", ""]
    lines += [f"{index}. {action}" for index, action in enumerate(actions, 1)] if actions else ["None."]
    notes = []
    for number, (pr, error) in prs.items():
        notes += pr_footnotes(number, pr, error) + gate_footnotes(number, pr, records.get(number) or {})
    archived = len(agents) - len(active)
    if archived:
        notes.append(f"{archived} archived agent{'s' if archived != 1 else ''}")
    for name, agent in active.items():
        cycle = (agent.get("completion") or {}).get("cycle")
        if agent.get("state") == "done" and cycle:
            deadline = parse_timestamp(cycle["archive_by"])
            status = "overdue" if now > deadline else "due"
            notes.append(f"{markdown_text(name)}: logical archival {status} by {deadline.astimezone(zone).strftime('%Y-%m-%d %H:%M %Z')}; orchestrator must verify quiescence (PEW does not schedule it)")
    if notes:
        lines += ["", "## Notes", ""] + [f"- {note}" for note in notes]
    return "\n".join(lines) + "\n"


def checkout_root_for_state(cwd: Path, path: Path) -> Path | None:
    for directory in (path.parent, cwd):
        try:
            return sdlc_root(directory).parent
        except (OSError, ValueError):
            continue
    return None


def main(argv: list[str] | None = None, fetcher_factory: Callable[[Path], PRFetcher] = gh_pr_fetcher) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", type=Path, help="campaign ledger path; defaults to <main checkout>/.sdlc/campaign.json")
    parser.add_argument("--now", help="ISO-8601 time to render at, with a timezone")
    args = parser.parse_args(argv)
    cwd = Path(os.environ.get("BUILD_WORKING_DIRECTORY", os.getcwd()))
    try:
        if args.state is None:
            sdlc = sdlc_root(cwd)
            path, repo_root = sdlc / "campaign.json", sdlc.parent
        else:
            path = cwd / args.state
            repo_root = checkout_root_for_state(cwd, path)
        state = json.loads(path.read_text())
        if not isinstance(state, dict):
            raise ValueError("campaign ledger must be a JSON object")
        now = parse_timestamp(args.now) if args.now else datetime.now(timezone.utc)
        sys.stdout.write(render_pew(state, now, fetcher_factory(cwd), repo_root))
    except (OSError, ValueError, KeyError) as error:
        print(f"pew: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
