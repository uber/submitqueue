#!/usr/bin/env python3
"""Read a bound Codex agent's actual turn model while decoding only metadata records."""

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


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--agent-path", required=True)
    parser.add_argument("--parent-thread-id", required=True)
    parser.add_argument("--thread-id", default=os.environ.get("CODEX_THREAD_ID"))
    parser.add_argument("--rollout", type=Path, help="explicit registered agent's rollout; otherwise locate only this thread ID")
    parser.add_argument("--codex-home", type=Path, default=Path(os.environ.get("CODEX_HOME", Path.home() / ".codex")))
    args = parser.parse_args(argv)
    try:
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
