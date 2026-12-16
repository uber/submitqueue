import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile

from web.test.testutil.compose import (
    compose_command,
    load_project_images,
    apply_schemas,
    published_port,
)


def run(command, env, **kwargs):
    return subprocess.run(command, env=env, check=True, text=True, **kwargs)


def exit_on_signal(signum, _frame):
    raise SystemExit(128 + signum)


def _pagination_fixture_sql() -> str:
    # Retained projections exercise pagination independently of the fake source's single HEAD.
    statements = []
    for i in range(1, 52):
        uri = f"git://web/pagination/{i}" + (
            "?file=src%2Fmain#fragment" if i == 51 else ""
        )
        state = "failed" if i == 51 else "succeeded"
        project_count, broken_project_count = (51, 2) if i == 51 else (0, 0)
        project_analysis_enabled = "TRUE" if i == 51 else "FALSE" if i == 50 else "NULL"
        statements.append(
            "INSERT INTO request_summary "
            "(queue,request_id,uri,base_uri,state,request_version,"
            "state_timestamp_ms,version,accepted_at_ms,outcome_reason,project_count,broken_project_count,project_analysis_enabled) "
            f"VALUES ('web/pagination','{i}','{uri}','','{state}',1,{1000+i},1,{1000+i},'',{project_count},{broken_project_count},{project_analysis_enabled});"
        )
        statements.append(
            f"INSERT INTO request_acceptance VALUES ('web/pagination',{1000+i},'{i}');"
        )
        if i in (49, 50):
            statements.append(
                "INSERT INTO request_log VALUES "
                f"('web/pagination','{i}','accepted',{1000+i},'accepted','',1,'','{{}}');"
            )
    statements.append(
        "INSERT INTO request_log VALUES ('web/pagination','51','accepted',1000,'accepted','',1,'','{}');"
    )
    history_details = [
        ("triggered", "", "build_triggered", {"build_id": "runner/build/51?attempt=2"}),
        ("finished", "", "build_finished", {"build_id": "runner/build/51?attempt=2"}),
        ("validation", "", "validation_fact_recorded", {"fact_degree": "0.25"}),
        ("green", "", "validation_fact_recorded", {"fact_degree": "0"}),
        ("projects", "", "project_facts_recorded", {"project_fact_count": "51", "broken_project_fact_count": "2"}),
        ("empty-projects", "", "project_facts_recorded", {"project_fact_count": "0", "broken_project_fact_count": "0"}),
        ("analysis-completed", "", "build_analysis_completed", {"build_id": "runner/build/51?attempt=2", "issue_count": "0"}),
        ("legacy-analysis", "", "build_analysis_completed", {"build_id": "runner/build/50"}),
        ("fix-submitted", "", "fix_submitted", {"build_id": "runner/build/51?attempt=2", "task_id": "buildtest", "unit_id": "//pkg:test", "executor_id": "repair", "fix_id": "fix/51?attempt=2"}),
        ("fix-dispatched", "", "fix_dispatched", {"executor_id": "repair", "fix_id": "fix/51?attempt=2"}),
        ("fix-available", "", "fix_available", {"executor_id": "repair", "fix_id": "fix/51?attempt=2", "change_url": "https://example.org/pull/13", "change_reused": "true"}),
        ("fix-skipped", "", "fix_submission_skipped", {"build_id": "runner/build/51?attempt=2", "task_id": "buildtest", "unit_id": "", "executor_id": "repair", "reason": "no_open_issue"}),
        ("fix-abandoned", "", "fix_submission_abandoned", {"build_id": "runner/build/51?attempt=2", "task_id": "buildtest", "unit_id": "//pkg:test", "executor_id": "repair", "reason": "acceptance_unknown"}),
        ("abandoned", "", "build_analysis_abandoned", {"build_id": "runner/build/51?attempt=2"}),
        ("failed", "failed", "", {"build_id": "runner/build/51?attempt=2"}),
    ]
    for index, (event_id, state, event, metadata) in enumerate(history_details):
        statements.append(
            "INSERT INTO request_log VALUES "
            f"('web/pagination','51','{event_id}',{1100+index},'{state}','{event}',1,'','{json.dumps(metadata)}');"
        )
    submitted = 1796688000000
    for i in range(1, 53):
        executor = "repair" if i <= 51 else "repair-secondary"
        fix_id = f"run/{i if i <= 51 else 1:02d}"
        received = submitted + 60000 if i in (1, 2) else 0
        available = submitted + 180000 if i == 1 else 0
        change_url = "https://example.test/pull/1" if available else ""
        statements.append(
            "INSERT INTO fix_summary (queue,request_id,executor_id,fix_id,submitted_at_ms,dispatched_at_ms,available_at_ms,change_url,version) "
            f"VALUES ('web/pagination','51','{executor}','{fix_id}',{submitted},{received},{available},'{change_url}',1);"
        )
    statements.append(
        "INSERT INTO fix_summary (queue,request_id,executor_id,fix_id,submitted_at_ms,dispatched_at_ms,available_at_ms,change_url,version) "
        f"VALUES ('web/pagination','49',X'612fff','old',{submitted},0,0,'',1),"
        f"('web/pagination','49','repair','retained',{submitted},{submitted+900000},0,'',1);"
    )
    uri = "git://web/pagination/51?file=src%2Fmain#fragment"
    statements.append(
        f"INSERT INTO validation_fact (queue,uri,project,degree,request_id,created_at) VALUES ('web/pagination','{uri}','',0.25,'51',2000);"
    )
    for i in range(1, 52):
        degree = 1.0 if i == 50 else 0.25 if i == 1 else 0
        statements.append(
            f"INSERT INTO request_log VALUES ('web/pagination','51','fact-{i}',{2000+i},'','validation_fact_recorded',1,'','{{}}');"
        )
        statements.append(
            f"INSERT INTO validation_fact (queue,uri,project,degree,request_id,created_at) VALUES ('web/pagination','{uri}','project-{i:02d}',{degree},'51',{2000+i});"
        )
        statements.append(
            f"INSERT INTO project_fact_by_degree VALUES ('web/pagination','{uri}',{degree},'project-{i:02d}');"
        )
    for i in range(53):
        task = "buildtest" if i < 52 else "expensive"
        unit = "" if i in (0, 52) else f"//packages/test-{i:02d}:go_default_test"
        statements.append(
            "INSERT INTO issue_summary "
            "(queue,task_id,unit_id,status,first_seen_build_id,request_id,build_id,changed_at_ms,version) "
            f"VALUES ('web/pagination','{task}','{unit}','open','web/build/51','51','web/build/51',1000,1);"
        )
        statements.append(
            f"INSERT INTO open_issue VALUES ('web/pagination','{task}','{unit}','web/build/51');"
        )
    for event in ("issue_tracking_started", "issues_reconciled"):
        metadata = {"build_id": "runner/build/51?attempt=2", "closure_mode": "suppressed_task_wide_issue"} if event == "issues_reconciled" else {}
        statements.append(
            f"INSERT INTO request_log VALUES ('web/pagination','51','{event}',3000,'','{event}',1,'','{json.dumps(metadata)}');"
        )
    statements.append(
        "INSERT INTO request_log VALUES ('web/pagination','50','tracking-abandoned',3000,'','issue_tracking_abandoned',0,'','{\"build_id\":\"runner/build/50\"}');"
    )
    for i in range(51):
        kind = ("open", "reported", "closed")[i % 3]
        unit = "" if i == 0 else f"//packages/test-{i:02d}:go_default_test"
        statements.append(
            "INSERT INTO request_issue_summary "
            "(queue,request_id,task_id,unit_id,kind,build_id,first_seen_build_id,version) "
            f"VALUES ('web/pagination','51','buildtest','{unit}','{kind}','web/build/51','web/build/50',1);"
        )
    statements.append(
        "INSERT INTO request_log VALUES ('web/pagination','51','project-issues',3001,'','project_issues_recorded',1,'','{}');"
    )
    for i in range(1, 52):
        for table in ("request_projects_by_issue", "request_issues_by_project"):
            statements.append(
                f"INSERT INTO {table} (queue,request_id,task_id,unit_id,project) "
                f"VALUES ('web/pagination','51','buildtest','//packages/test-01:go_default_test','project-{i:02d}');"
            )
    for i in range(50):
        for table in ("request_projects_by_issue", "request_issues_by_project"):
            statements.append(
                f"INSERT INTO {table} (queue,request_id,task_id,unit_id,project) "
                f"VALUES ('web/pagination','51','expensive','//packages/extra-{i:02d}:test','project-01');"
            )
    history_entries = set()
    for unit, count in (("", 51), ("//packages/test-01:go_default_test", 4)):
        opening_build = ""
        for i in range(count):
            request_id = 52 - count + i
            build = "web/build/51" if request_id == 51 else f"history/build/{request_id:02d}"
            if unit:
                event = ("open", "closed", "open", "reported")[i]
            else:
                event = "open" if i in (0, count - 1) else "closed" if i == count - 2 else "reported"
            if event == "open":
                opening_build = build
            if event in ("open", "closed"):
                current_request, current_build, current_time = request_id, build, 4000 + i
            statements.append(
                "INSERT INTO issue_log (queue,task_id,unit_id,build_id,event,timestamp_ms,first_seen_build_id) "
                f"VALUES ('web/pagination','buildtest','{unit}','{build}','{event}',{4000+i},'{opening_build}');"
            )
            history_entries.add(("buildtest", unit, 1000 + request_id, request_id))
            history_entries.add(("", "", 1000 + request_id, request_id))
            if request_id == 51:
                statements.append(
                    f"UPDATE request_issue_summary SET kind='{event}',build_id='{build}',first_seen_build_id='{opening_build}' "
                    f"WHERE queue='web/pagination' AND request_id='51' AND task_id='buildtest' AND unit_id='{unit}';"
                )
            else:
                statements.append(
                    "INSERT INTO request_issue_summary "
                    "(queue,request_id,task_id,unit_id,kind,build_id,first_seen_build_id,version) "
                    f"VALUES ('web/pagination','{request_id}','buildtest','{unit}','{event}','{build}','{opening_build}',1);"
                )
        statements.append(
            f"UPDATE issue_summary SET first_seen_build_id='{opening_build}',request_id='{current_request}',"
            f"build_id='{current_build}',changed_at_ms={current_time} "
            f"WHERE queue='web/pagination' AND task_id='buildtest' AND unit_id='{unit}';"
        )
        statements.append(
            f"UPDATE open_issue SET first_seen_build_id='{opening_build}' "
            f"WHERE queue='web/pagination' AND task_id='buildtest' AND unit_id='{unit}';"
        )
    for task, unit, accepted_at_ms, request_id in sorted(history_entries):
        statements.append(
            "INSERT INTO issue_log_by_acceptance (queue,task_id,unit_id,accepted_at_ms,request_id) "
            f"VALUES ('web/pagination','{task}','{unit}',{accepted_at_ms},'{request_id}');"
        )
    for i in range(1, 52):
        degree = 1 if i <= 25 or i >= 29 else 0
        source = {26: "baseline_unchanged", 27: "repository_green"}.get(i, "project_fact")
        opening = "29" if i >= 29 else "" if i == 28 else "1"
        broken_since = 1796688000000 if opening else 0
        statements.append(
            "INSERT INTO project_log VALUES "
            f"('web/pagination','project-01','{i}',{degree},{1796688000000+i*60000},'{source}','{opening}',{broken_since});"
        )
    statements.append(
        "INSERT INTO project_log VALUES ('web/pagination','//services/checkout:api?x=1&y=2#unit','51',1,1796774400000,'project_fact','1',1796688000000);"
    )
    statements.extend([
        "INSERT INTO project_log VALUES ('web/pagination','project-02','51',0,1796774400000,'project_fact','',0);",
        "INSERT INTO project_log VALUES ('web/pagination','project-50','51',1,1796774400000,'project_fact','1',1796688000000);",
    ])
    statements.extend([
        "INSERT INTO project_summary VALUES ('web/pagination','//services/analytics:api?foo=1&bar=2#unit',0,'51',1796688000000,'',0,1);",
        "INSERT INTO project_log VALUES ('web/pagination','//services/analytics:api?foo=1&bar=2#unit','51',0,1796688000000,'project_fact','',0);",
    ])
    statements.extend([
        "INSERT INTO project_log_by_acceptance (queue,project,accepted_at_ms,request_id) "
        "SELECT l.queue,l.project,r.accepted_at_ms,l.request_id FROM project_log l "
        "JOIN request_summary r ON r.queue=l.queue AND r.request_id=l.request_id;",
        "INSERT INTO project_log_by_acceptance (queue,project,accepted_at_ms,request_id) "
        "SELECT DISTINCT l.queue,'',r.accepted_at_ms,l.request_id FROM project_log l "
        "JOIN request_summary r ON r.queue=l.queue AND r.request_id=l.request_id;",
    ])
    closed_issue_count = 500
    for i in range(closed_issue_count + 1):
        closed = i < closed_issue_count
        task = "a-closed" if closed else "z-open"
        unit = f"unit-{i:03d}" if closed else ""
        status = "closed" if closed else "open"
        statements.append(
            "INSERT INTO issue_summary "
            "(queue,task_id,unit_id,status,first_seen_build_id,request_id,build_id,changed_at_ms,version) "
            f"VALUES ('web/empty','{task}','{unit}','{status}','web/build/1','1','web/build/1',1000,1);"
        )
        statements.append(
            f"INSERT INTO open_issue VALUES ('web/empty','{task}','{unit}','web/build/1');"
        )
    for queue, count in (("web/pagination", 51), ("web/empty", 501)):
        for i in range(count):
            stale = queue == "web/empty" and i < 500
            if queue == "web/empty":
                project = f"stale-{i:03d}" if stale else "tracked-project"
            else:
                project = "//services/checkout:api?x=1&y=2#unit" if i == 0 else f"project-{i:02d}"
            degree = 0 if stale else 1
            opening = "" if stale else "1"
            broken_since = 0 if stale else 1796688000000
            statements.append(
                "INSERT INTO project_summary "
                "(queue,project,request_id,degree,changed_at_ms,first_broken_request_id,broken_since_ms,version) "
                f"VALUES ('{queue}','{project}','51',{degree},1796774400000,'{opening}',{broken_since},1);"
            )
            statements.append(
                f"INSERT INTO broken_project VALUES ('{queue}','{project}','1');"
            )
    return "\n".join(statements)


def main():
    root = Path(os.environ["RUNFILES_DIR"]) / "_main"
    project = f"sq-test-e2e-stovepipe-web-{os.getpid()}"
    with tempfile.TemporaryDirectory(prefix="stovepipe-web-") as temporary:
        context = Path(temporary)
        env = dict(
            os.environ,
            REPO_ROOT=str(context),
            SQ_DOCKER_IMAGE_PREFIX=project,
            STOVEPIPE_WEB_IMAGE=f"{project}-web-service:latest",
            SQ_MYSQL_INITDB_SKIP_TZINFO="1",
            MQ_TENANTS="monorepo/main,web/pagination,web/empty",
        )
        env["STOVEPIPE_WEB_QUEUES"] = json.dumps(
            [
                {"name": "monorepo/main"},
                {"name": "web/pagination"},
                {"name": "web/empty"},
            ]
        )
        compose = [
            *compose_command(),
            "-p",
            project,
            "-f",
            str(root / "service/stovepipe/docker-compose.yml"),
            "-f",
            str(root / "web/service/stovepipe/docker-compose.yml"),
            "-f",
            str(root / "web/test/e2e/stovepipe/docker-compose.yml"),
        ]
        signal.signal(signal.SIGTERM, exit_on_signal)
        signal.signal(signal.SIGINT, exit_on_signal)
        try:
            load_project_images(
                [root / loader for loader in sys.argv[1:4]],
                {
                    "stovepipe-web-e2e-service:latest": f"{project}-stovepipe-service:latest",
                    "submitqueue-web-e2e-mysql:8.0": f"{project}-mysql:8.0",
                    "stovepipe-web-service:latest": f"{project}-web-service:latest",
                },
                env=env,
            )
            run(
                [
                    *compose,
                    "up",
                    "-d",
                    "--no-build",
                    "--pull",
                    "never",
                    "--wait",
                    "mysql-app",
                    "mysql-queue",
                ],
                env,
            )
            apply_schemas(
                [
                    (
                        root / "platform/extension/counter/mysql/schema",
                        f"{project}-mysql-app-1",
                    ),
                    (
                        root / "stovepipe/extension/storage/mysql/schema",
                        f"{project}-mysql-app-1",
                    ),
                    (
                        root / "platform/extension/messagequeue/mysql/schema",
                        f"{project}-mysql-queue-1",
                    ),
                ],
                env=env,
            )
            run(
                [
                    "docker",
                    "exec",
                    "-i",
                    f"{project}-mysql-app-1",
                    "mysql",
                    "-uroot",
                    "-proot",
                    "submitqueue",
                ],
                env,
                input=_pagination_fixture_sql(),
            )
            run([*compose, "up", "-d", "--no-build", "--pull", "never", "--wait"], env)
            for key, service, port in [
                ("STOVEPIPE_E2E_WEB_URL", "web-service", "3000"),
                ("STOVEPIPE_E2E_URL", "stovepipe-service", "8080"),
            ]:
                port_number = published_port(f"{project}-{service}-1", port, env=env)
                env[key] = "http://127.0.0.1:" + port_number
            env["JS_BINARY__PATCH_NODE_FS"] = "0"
            env["PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH"] = str(
                root / sys.argv[4] / "chrome-linux/chrome"
            )
            browser_context = context / "playwright"
            browser_context.mkdir()
            for name in ["package.json", "playwright.config.ts", "stovepipe.spec.ts"]:
                shutil.copy2(
                    root / "web/test/e2e/stovepipe" / name, browser_context / name
                )
            (browser_context / "node_modules").symlink_to(
                root / "web/test/e2e/stovepipe/node_modules", target_is_directory=True
            )
            run(
                [
                    str(root / sys.argv[5]),
                    "test",
                    "--config",
                    str(browser_context / "playwright.config.ts"),
                ],
                env,
            )
        finally:
            output = Path(os.environ["TEST_UNDECLARED_OUTPUTS_DIR"]) / "compose.log"
            with output.open("w") as logs:
                subprocess.run(
                    [*compose, "logs", "--no-color"],
                    env=env,
                    stdout=logs,
                    stderr=subprocess.STDOUT,
                )
            if env.get("SKIP_CLEANUP") != "true":
                subprocess.run(
                    [*compose, "down", "-v", "--remove-orphans"], env=env, check=False
                )
                subprocess.run(
                    [
                        "docker",
                        "image",
                        "rm",
                        "-f",
                        f"{project}-stovepipe-service:latest",
                        f"{project}-mysql:8.0",
                        f"{project}-web-service:latest",
                    ],
                    env=env,
                    check=False,
                )
            else:
                print(
                    f"Retained stack: {project}; web URL: {env.get('STOVEPIPE_E2E_WEB_URL', 'not started')}"
                )
    return 0


if __name__ == "__main__":
    sys.exit(main())
