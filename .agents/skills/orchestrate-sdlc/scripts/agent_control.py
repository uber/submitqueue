#!/usr/bin/env python3
"""Record agent completion and logical archival; never stop workers or delete work."""

from __future__ import annotations

import argparse
import copy
from datetime import datetime, timedelta, timezone
import fcntl
import json
from pathlib import Path
import sys
import uuid

from agent_roles import canonical_agent_role
from watch_control import format_timestamp, parse_timestamp, write_ledger


def require(condition, message: str) -> None:
    if not condition:
        raise ValueError(message)


def current_facts(facts: dict | None, now: datetime) -> dict:
    require(isinstance(facts, dict), "a current --facts snapshot is required")
    observed, expires = parse_timestamp(facts["observed_at"]), parse_timestamp(facts["valid_until"])
    require(observed <= now <= expires, "facts snapshot is future-dated or expired")
    return facts


def dispatched_developer(item: dict, agents: dict) -> bool:
    if item.get("state") != "dispatched" or not item.get("ref"):
        return False
    developer = item.get("developer", item.get("implementer"))
    if "developer" in item and "implementer" in item and developer != item["implementer"]:
        return False
    return isinstance(developer, str) and canonical_agent_role((agents.get(developer) or {}).get("role")) == "developer"


def completion_verdict(state: dict, name: str, facts: dict) -> tuple[bool | None, str]:
    """None means insufficient evidence, not proof that an earlier done cycle ended."""
    agent = state["agents"][name]
    inventory = agent.get("completion_inventory")
    if not isinstance(inventory, dict) or inventory.get("complete") is not True:
        return None, "complete assignment inventory not recorded"
    if not isinstance(inventory.get("pending_work"), list):
        return None, "pending work inventory not recorded"
    if inventory["pending_work"]:
        return False, "follow-up work remains"
    recorded = parse_timestamp(inventory["at"])
    if parse_timestamp(facts["observed_at"]) < recorded:
        return None, "facts predate assignment inventory"
    assignment = agent.get("active_assignment") or {}
    if assignment.get("created_at") and parse_timestamp(assignment["created_at"]) > recorded:
        return False, "assignment added after inventory"
    role = canonical_agent_role(agent.get("role"))
    if role in ("developer", "reviewer"):
        changes = inventory.get("changes")
        if not isinstance(changes, list) or not changes or not all(isinstance(change, str) and change for change in changes):
            return None, "nonempty PR/diff inventory required"
        registered = {str(change) for change in (agent.get("prs") or []) + (agent.get("diffs") or [])}
        registered.update(str(change) for change, record in (state.get("prs") or {}).items() if record.get("owner") == name)
        if not registered <= set(changes):
            return None, "inventory omits registered PR/diff ownership"
        observations = [(facts.get("changes") or {}).get(change) for change in changes]
        if any(not isinstance(item, dict) or not item.get("ref") or item.get("state") not in ("MERGED", "CLOSED_UNMERGED", "OPEN") for item in observations):
            return None, "current PR/diff state unavailable"
        terminal = all(item["state"] in ("MERGED", "CLOSED_UNMERGED") for item in observations)
        return terminal, "all assigned PRs/diffs terminal" if terminal else "assigned PR/diff still open"
    if role == "investigator":
        items = inventory.get("spec_items")
        if not isinstance(items, dict) or not items:
            return None, "nonempty spec inventory required"
        registered = {issue for issue, record in (state.get("issues") or {}).items() if record.get("investigation_owner") == name}
        if not registered <= items.keys():
            return None, "inventory omits registered investigation items"
        for item in items.values():
            if not isinstance(item, dict):
                return None, "invalid spec item"
            if item.get("state") == "rejected" and item.get("ref"):
                continue
            if dispatched_developer(item, state["agents"]):
                continue
            return False, "spec item awaits implementation dispatch or user rejection"
        return True, "all spec items dispatched or user-rejected"
    return None, "role has no automatic completion rule; use explicit DONE"


def end_done_cycle(agent: dict, now: datetime, command: str, ref: str) -> None:
    completion = agent.setdefault("completion", {})
    cycle = completion.pop("cycle", None)
    if cycle:
        completion.setdefault("history", []).append({**cycle, "ended_at": format_timestamp(now), "ended_by": command, "end_ref": ref})
    agent["state"], agent["archived"] = "idle", False


def mark_done(agent: dict, now: datetime, command: str, ref: str, reason: str) -> None:
    completion = agent.setdefault("completion", {})
    if not completion.get("cycle"):
        completion["cycle"] = {
            "id": str(uuid.uuid4()),
            "done_at": format_timestamp(now),
            "archive_by": format_timestamp(now + timedelta(days=7)),
            "command": command,
            "ref": ref,
            "reason": reason,
        }
    agent["state"] = "done"


def record_override(completion: dict, mode: str | None, ref: str, now: datetime) -> None:
    if completion.get("override") == mode and completion.get("override_ref") == ref:
        return
    if completion.get("override_ref"):
        completion.setdefault("override_history", []).append({
            "override": completion.get("override"), "ref": completion["override_ref"], "at": completion["override_at"],
        })
    completion.update(override=mode, override_ref=ref, override_at=format_timestamp(now))


def archive_blocker(state: dict, name: str, facts: dict | None, now: datetime) -> str | None:
    agent = state["agents"][name]
    if agent.get("state") != "done" or not (agent.get("completion") or {}).get("cycle"):
        return "agent is not done"
    try:
        current_facts(facts, now)
    except (ValueError, KeyError, TypeError) as error:
        return str(error)
    if (agent.get("completion") or {}).get("override") != "done":
        verdict, reason = completion_verdict(state, name, facts)
        if verdict is not True:
            return f"automatic completion unverified: {reason}"
    receipt = (facts.get("agents") or {}).get(name)
    if not isinstance(receipt, dict) or receipt.get("quiescent") is not True or receipt.get("in_flight") != [] or not receipt.get("ref"):
        return "current quiescence receipt with empty in_flight required"
    cycle = agent["completion"]["cycle"]
    if parse_timestamp(facts["observed_at"]) < parse_timestamp(cycle["done_at"]):
        return "quiescence receipt predates current done cycle"
    return None


def deadline_status(state: dict, now: datetime, facts: dict | None = None) -> list[dict]:
    """Maintenance facts only: there is deliberately no scheduler or watch mutation."""
    results = []
    for name, agent in (state.get("agents") or {}).items():
        cycle = (agent.get("completion") or {}).get("cycle")
        if agent.get("state") != "done" or not cycle or agent.get("archived"):
            continue
        results.append({
            "agent": name, "cycle": cycle["id"], "archive_by": cycle["archive_by"],
            "overdue": now > parse_timestamp(cycle["archive_by"]),
            "archive_blocker": archive_blocker(state, name, facts, now),
        })
    return results


def control_agent(state: dict, name: str, command: str, now: datetime, ref: str, facts: dict | None = None, cycle_id: str | None = None) -> tuple[dict, str]:
    require(name in (state.get("agents") or {}), "unknown agent")
    require(isinstance(ref, str) and bool(ref.strip()), "an authorization/evidence --ref is required")
    result = copy.deepcopy(state)
    agent = result["agents"][name]
    completion = agent.setdefault("completion", {})
    if command == "DONE":
        record_override(completion, "done", ref, now)
        mark_done(agent, now, command, ref, "operator marked done")
        reason = "manual done; PRs and worker execution unchanged"
    elif command == "UNDONE":
        record_override(completion, "undone", ref, now)
        end_done_cycle(agent, now, command, ref)
        reason = "manual dormant; automatic completion held until AUTO"
    elif command in ("AUTO", "RECONCILE"):
        current_facts(facts, now)
        if command == "AUTO":
            if completion.get("override"):
                end_done_cycle(agent, now, command, ref)
            record_override(completion, None, ref, now)
        if completion.get("override"):
            return result, "manual override retained"
        verdict, reason = completion_verdict(result, name, facts)
        if verdict is True:
            mark_done(agent, now, command, ref, reason)
        elif verdict is False and agent.get("state") == "done":
            end_done_cycle(agent, now, command, ref)
        # Missing evidence never clears or refreshes an established automatic cycle.
    elif command == "ARCHIVE":
        cycle = completion.get("cycle") or {}
        require(cycle_id is not None and cycle_id == cycle.get("id"), "current --cycle ID required; stale archival refused")
        if agent.get("archived"):
            return result, "already logically archived"
        blocker = archive_blocker(result, name, facts, now)
        require(blocker is None, blocker or "")
        agent["archived"] = True
        cycle["archived_at"] = format_timestamp(now)
        cycle["archive_ref"] = ref
        cycle["quiescence"] = copy.deepcopy(facts)
        reason = "logically archived; records and worktree retained"
    else:
        raise ValueError("unknown agent command")
    if result != state:
        agent["last_update"] = format_timestamp(now)
        agent["last_action"] = f"{command}: {reason}"
    return result, reason


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", type=Path, required=True, help="absolute campaign ledger path; orchestrator is the sole writer")
    parser.add_argument("--facts", type=Path, help="scoped current states or quiescence receipts; never fetched by this helper")
    parser.add_argument("--ref", help="actual operator instruction or evidence reference")
    parser.add_argument("--cycle", help="current done-cycle ID for ARCHIVE")
    parser.add_argument("command", choices=("DONE", "UNDONE", "AUTO", "RECONCILE", "ARCHIVE", "DEADLINE"))
    parser.add_argument("agent", nargs="?")
    args = parser.parse_args(argv)
    if not args.state.is_absolute():
        parser.error("--state must be absolute")
    if args.command != "DEADLINE" and not args.agent:
        parser.error("agent name is required")
    try:
        facts = json.loads(args.facts.read_text()) if args.facts else None
        with args.state.with_name(args.state.name + ".lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            state = json.loads(args.state.read_text())
            now = datetime.now(timezone.utc)
            if args.command == "DEADLINE":
                receipt = {"deadlines": deadline_status(state, now, facts)}
            else:
                updated, reason = control_agent(state, args.agent, args.command, now, args.ref, facts, args.cycle)
                if updated != state:
                    write_ledger(args.state, updated)
                agent = updated["agents"][args.agent]
                receipt = {"agent": args.agent, "state": agent["state"], "archived": agent.get("archived", False), "completion": agent["completion"], "reason": reason}
        print(json.dumps(receipt, indent=2))
        return 0
    except (ValueError, KeyError, TypeError, OSError) as error:
        print(f"agent control: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
