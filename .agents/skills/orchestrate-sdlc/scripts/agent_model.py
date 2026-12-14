#!/usr/bin/env python3
"""Read an individually bound agent model from Codex or Claude Code runtime metadata."""

from __future__ import annotations

import argparse
from datetime import datetime
import json
import os
from pathlib import Path
import re
import sys
from uuid import UUID


METADATA_RECORD = re.compile(r'"type"\s*:\s*"(session_meta|turn_context)"')


def timestamp(value: str) -> datetime:
    if not isinstance(value, str):
        raise ValueError("runtime metadata timestamps must be strings")
    result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if result.tzinfo is None:
        raise ValueError("runtime metadata timestamps must include a timezone")
    return result


def session_matches_agent(payload: dict, thread_id: str, agent_path: str, parent_thread_id: str) -> bool:
    source = payload.get("source")
    subagent = source.get("subagent") if isinstance(source, dict) else None
    spawn = subagent.get("thread_spawn") if isinstance(subagent, dict) else None
    return (
        payload.get("id") == thread_id
        and isinstance(spawn, dict)
        and spawn.get("agent_path") == agent_path
        and spawn.get("parent_thread_id") == parent_thread_id
        and payload.get("parent_thread_id") in (None, parent_thread_id)
        and payload.get("agent_path") in (None, agent_path)
        and not payload.get("attached_thread")
        and payload.get("history_base") is None
    )


def read_agent_model(path: Path, thread_id: str, agent_path: str, parent_thread_id: str) -> dict:
    """Require the native file's own identity; inherited fork history is not its model."""
    if not path.name.endswith(f"-{thread_id}.jsonl"):
        raise ValueError("rollout filename does not match the requested thread")
    session = None
    history = []
    last_ordinal = -1
    with path.open() as records:
        for index, line in enumerate(records):
            if not METADATA_RECORD.search(line.partition('"payload"')[0]):
                if index == 0:
                    raise ValueError("rollout must start with native session metadata")
                continue
            record = json.loads(line)
            payload = record["payload"]
            if not isinstance(payload, dict):
                raise ValueError("native metadata payload must be an object")
            ordinal = record.get("ordinal")
            if not isinstance(ordinal, int) or isinstance(ordinal, bool) or ordinal <= last_ordinal:
                raise ValueError("native metadata needs increasing rollout ordinals")
            last_ordinal = ordinal
            if index == 0:
                if record["type"] != "session_meta" or not session_matches_agent(payload, thread_id, agent_path, parent_thread_id):
                    raise ValueError("session metadata does not bind the requested agent, thread and parent")
                session = payload
                boundary = session.get("subagent_history_start_ordinal")
                forked_from = session.get("forked_from_id")
                if boundary is None and forked_from is not None:
                    raise ValueError("no proven subagent own-history ordinal boundary is available")
                if boundary is not None and (not isinstance(boundary, int) or isinstance(boundary, bool) or boundary < ordinal):
                    raise ValueError("subagent own-history ordinal boundary is invalid")
            elif boundary is not None and ordinal < boundary:
                continue
            elif record["type"] == "session_meta":
                if (
                    not session_matches_agent(payload, thread_id, agent_path, parent_thread_id)
                    or payload.get("subagent_history_start_ordinal", boundary) != boundary
                    or payload.get("forked_from_id") != forked_from
                ):
                    raise ValueError("later own-history session metadata conflicts with the requested binding")
                session = payload
            elif record["type"] == "turn_context":
                timestamp(record["timestamp"])
                model = payload.get("model")
                if not isinstance(model, str) or not model.strip() or not payload.get("turn_id"):
                    raise ValueError("own turn context has no actual model or turn identity")
                entry = {"model": model, "turn_id": payload["turn_id"], "at": record["timestamp"], "ordinal": ordinal}
                if history and history[-1]["model"] == model:
                    history[-1] = entry
                else:
                    history.append(entry)
    if session is None or not history:
        raise ValueError("no actual own-turn model metadata is available")
    return {
        **history[-1],
        "thread_id": thread_id,
        "agent_path": agent_path,
        "parent_thread_id": parent_thread_id,
        "rollout": str(path.resolve()),
        "cli_version": session.get("cli_version"),
        "model_provider": session.get("model_provider"),
        "own_history_start_ordinal": boundary,
        "history_ownership": "subagent_ordinal_boundary" if boundary is not None else "fresh_unforked_thread",
        "model_history": history,
    }


def concrete_claude_model(value) -> str:
    aliases = {"auto", "default", "inherit", "unknown", "none", "null", "opusplan", "unavailable", "model?"}
    if (
        not isinstance(value, str)
        or not value
        or re.search(r"\s|[<>]", value)
        or value.lower() in aliases
        or re.fullmatch(r"(?:sonnet|opus|haiku)(?:\[[^\]]*\])?", value, re.IGNORECASE)
    ):
        raise ValueError("Claude Code execution metadata needs a concrete model ID, not an alias or placeholder")
    return value


def read_claude_agent_model(path: Path, agent_id: str, agent_path: str, parent_session_id: str, tool_use_id: str) -> dict:
    """Bind a registered agent to its exact parent session, tool call and returned agent ID."""
    event = json.loads(path.read_text())
    if not isinstance(event, dict) or event.get("hook_event_name") not in (None, "PostToolUse"):
        raise ValueError("Claude Code metadata must be an Agent result or PostToolUse receipt")
    response = event.get("tool_response")
    if not (
        agent_path and agent_id and parent_session_id and tool_use_id
        and event.get("session_id") == parent_session_id
        and event.get("tool_use_id") == tool_use_id
        and event.get("tool_name") in ("Agent", "Task")
        and isinstance(response, dict)
        and response.get("agentId") == agent_id
    ):
        raise ValueError("Claude Code metadata does not bind the requested parent session, tool call and child agent")
    tool_input = event.get("tool_input")
    named_agent = tool_input.get("name") if isinstance(tool_input, dict) else None
    if named_agent is not None and named_agent != agent_path:
        raise ValueError("Claude Code named agent conflicts with the registered agent")
    status = response.get("status")
    if status not in ("completed", "async_launched"):
        raise ValueError("Claude Code result has no successful model observation")
    resolved = concrete_claude_model(response.get("resolvedModel"))
    has_history = "modelsUsed" in response
    used = response["modelsUsed"] if has_history else []
    if not isinstance(used, list) or (has_history and status == "completed" and not used):
        raise ValueError("Claude Code modelsUsed must be actual execution-order model IDs")
    history = []
    for index, value in enumerate(used):
        model = concrete_claude_model(value)
        if not history or history[-1]["model"] != model:
            history.append({"model": model, "position": index})
    complete_history = status == "completed" and has_history
    observation = "completed_execution" if complete_history else "completed_start_model" if status == "completed" else "background_transition"
    return {
        "model": history[-1]["model"] if complete_history else resolved,
        "runtime": "claude-code",
        "agent_id": agent_id,
        "agent_path": agent_path,
        "parent_session_id": parent_session_id,
        "tool_use_id": tool_use_id,
        "result_path": str(path.resolve()),
        "resolved_model": resolved,
        "observation": observation,
        "models_used_complete": complete_history,
        "model_history": history,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime", choices=("codex", "claude-code"), default="codex")
    parser.add_argument("--agent-path", required=True)
    parser.add_argument("--parent-thread-id", help="Codex parent thread ID")
    parser.add_argument("--thread-id", default=os.environ.get("CODEX_THREAD_ID"))
    parser.add_argument("--rollout", type=Path, help="explicit registered agent's rollout; otherwise locate only this thread ID")
    parser.add_argument("--codex-home", type=Path, default=Path(os.environ.get("CODEX_HOME", Path.home() / ".codex")))
    parser.add_argument("--claude-result", type=Path, help="scoped Agent/Task result metadata or PostToolUse receipt")
    parser.add_argument("--agent-id", help="Claude Code child agent ID returned by this tool call")
    parser.add_argument("--parent-session-id", help="Claude Code parent session ID")
    parser.add_argument("--tool-use-id", help="Claude Code Agent/Task invocation ID")
    args = parser.parse_args(argv)
    try:
        if args.runtime == "claude-code":
            if not args.claude_result:
                raise ValueError("Claude Code recognition requires an explicitly captured result")
            result = read_claude_agent_model(args.claude_result, args.agent_id, args.agent_path, args.parent_session_id, args.tool_use_id)
            print(json.dumps(result, indent=2))
            return 0
        if not args.parent_thread_id:
            raise ValueError("a concrete Codex parent thread ID is required")
        if not args.thread_id or str(UUID(args.thread_id)) != args.thread_id.lower():
            raise ValueError("a concrete Codex thread UUID is required")
        path = args.rollout
        if path is None:
            matches = list((args.codex_home / "sessions").glob(f"**/rollout-*-{args.thread_id}.jsonl"))
            if len(matches) != 1:
                raise ValueError("own-thread rollout is missing or ambiguous; supply verified metadata explicitly")
            path = matches[0]
        result = read_agent_model(path, args.thread_id, args.agent_path, args.parent_thread_id)
    except (OSError, ValueError, KeyError, TypeError) as error:
        print(json.dumps({"model": None, "error": str(error)}))
        return 1
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
