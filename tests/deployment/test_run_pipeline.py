"""Healthcheck signalling of ops/run-pipeline.sh.

The deploy script is executed against stub ``docker``, ``git``, ``curl``,
``flock`` and ``sleep`` commands, so each deploy outcome can be produced
without a real stack. The stubbed ``curl`` records every healthcheck ping:
a run that started must ping ``<uuid>/0`` only when it truly succeeded and
``<uuid>/1`` when it did not, and a run that never started (lock
contention) must not ping at all.
"""

from dataclasses import dataclass
import os
from pathlib import Path
import subprocess

REPO_ROOT = Path(__file__).parents[2]
PIPELINE_SCRIPT = REPO_ROOT / "ops" / "run-pipeline.sh"
HEALTHCHECK_BASE_URL = "http://healthcheck.test/ping/deploy-uuid"

_GIT_STUB = """\
#!/usr/bin/env bash
case "$*" in
    "pull --ff-only") exit 0 ;;
    "rev-parse HEAD") echo "0123456789abcdef0123456789abcdef01234567" ;;
    "diff --quiet" | "diff --cached --quiet") exit 0 ;;
    *)
        echo "unexpected git invocation: $*" >&2
        exit 64
        ;;
esac
"""

_CURL_STUB = """\
#!/usr/bin/env bash
echo "${@: -1}" >>"${FAKE_CURL_LOG:?}"
"""

_FLOCK_STUB = """\
#!/usr/bin/env bash
if [[ ${FAKE_FLOCK_LOCKED:-0} == 1 ]]; then
    exit 1
fi
exit 0
"""

_SLEEP_STUB = """\
#!/usr/bin/env bash
exit 0
"""

_DOCKER_STUB = """\
#!/usr/bin/env bash
echo "docker $*" >>"${FAKE_DOCKER_LOG:?}"

if [[ ${1:-} != compose ]]; then
    echo "unexpected docker invocation: $*" >&2
    exit 64
fi
shift
while [[ ${1:-} == -f ]]; do
    shift 2
done

case ${1:-} in
    build | run | up)
        exit 0
        ;;
    exec)
        shift
        [[ ${1:-} == -T ]] && shift
        shift
        if [[ ${1:-} == python && ${2:-} == -c ]]; then
            if [[ ${FAKE_READINESS:-ok} == ok ]]; then
                exit 0
            fi
            echo "readiness probe failed" >&2
            exit 1
        fi
        if [[ ${1:-} == python && ${3:-} == analytics_api.scripts.refresh_cache ]]; then
            if [[ ${FAKE_REFRESH:-ok} == ok ]]; then
                echo "cache refreshed"
                exit 0
            fi
            echo "cache refresh failed" >&2
            exit 1
        fi
        echo "unexpected compose exec invocation: $*" >&2
        exit 64
        ;;
    *)
        echo "unexpected compose subcommand: ${1:-}" >&2
        exit 64
        ;;
esac
"""

_STUBS = {
    "curl": _CURL_STUB,
    "docker": _DOCKER_STUB,
    "flock": _FLOCK_STUB,
    "git": _GIT_STUB,
    "sleep": _SLEEP_STUB,
}

_PROJECT_SKELETON = (
    "docker/docker-compose.yml",
    "docker/docker-compose.qlever.yml",
    "docker/qlever/deploy-index.sh",
    "config/daily.yaml",
)


@dataclass
class PipelineRun:
    returncode: int
    log: str
    pings: list[str]
    compose_calls: list[str]


def _write_executable(path: Path, body: str) -> None:
    path.write_text(body)
    path.chmod(0o755)


def _run_pipeline(tmp_path: Path, **scenario: str) -> PipelineRun:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name, body in _STUBS.items():
        _write_executable(bin_dir / name, body)

    project_dir = tmp_path / "project"
    for relative in _PROJECT_SKELETON:
        path = project_dir / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        if relative.endswith(".sh"):
            _write_executable(path, "#!/usr/bin/env bash\nexit 0\n")
        else:
            path.touch()

    ping_log = tmp_path / "pings.log"
    compose_log = tmp_path / "compose.log"
    ping_log.touch()
    compose_log.touch()

    env = {
        **os.environ,
        "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
        "PROJECT_DIR": str(project_dir),
        # A nonexistent deploy.env keeps an untracked host-specific
        # ops/deploy.env from leaking into the run.
        "DEPLOY_ENV_FILE": str(tmp_path / "deploy.env"),
        "HEALTHCHECK_BASE_URL": HEALTHCHECK_BASE_URL,
        "LOCK_FILE": str(tmp_path / "deploy.lock"),
        "LOG_DIR": str(tmp_path / "logs"),
        "TRIPLESTORE": "qlever",
        "FAKE_CURL_LOG": str(ping_log),
        "FAKE_DOCKER_LOG": str(compose_log),
    }
    env.update({f"FAKE_{name.upper()}": value for name, value in scenario.items()})

    result = subprocess.run(  # noqa: S603
        ["/bin/bash", str(PIPELINE_SCRIPT)],
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    return PipelineRun(
        returncode=result.returncode,
        log=result.stdout,
        pings=ping_log.read_text().splitlines(),
        compose_calls=compose_log.read_text().splitlines(),
    )


def test_success_pings_healthcheck_zero(tmp_path: Path) -> None:
    run = _run_pipeline(tmp_path)

    assert run.returncode == 0
    assert run.pings == [
        f"{HEALTHCHECK_BASE_URL}/start",
        f"{HEALTHCHECK_BASE_URL}/0",
    ]
    assert "Analytics API cache refreshed successfully" in run.log
    assert "Deployment completed successfully" in run.log


def test_unready_analytics_api_fails_deploy_with_failure_ping(tmp_path: Path) -> None:
    run = _run_pipeline(tmp_path, readiness="fail")

    assert run.returncode != 0
    assert run.pings == [
        f"{HEALTHCHECK_BASE_URL}/start",
        f"{HEALTHCHECK_BASE_URL}/1",
    ]
    assert "Error: analytics API did not become ready" in run.log
    assert "Deployment completed successfully" not in run.log
    assert not any("refresh_cache" in call for call in run.compose_calls)


def test_failed_cache_refresh_fails_deploy_with_failure_ping(tmp_path: Path) -> None:
    run = _run_pipeline(tmp_path, refresh="fail")

    assert run.returncode != 0
    assert run.pings == [
        f"{HEALTHCHECK_BASE_URL}/start",
        f"{HEALTHCHECK_BASE_URL}/1",
    ]
    assert "Error: cache refresh failed with exit code 1" in run.log
    assert "refresh-cache: cache refresh failed" in run.log
    assert "Deployment completed successfully" not in run.log


def test_lock_contention_exits_without_pinging_healthcheck(tmp_path: Path) -> None:
    run = _run_pipeline(tmp_path, flock_locked="1")

    assert run.returncode != 0
    assert run.pings == []
    assert "Another instance is already running" in run.log
    assert "Script failed with exit code" not in run.log
    assert "Starting ClimateSense deployment process" not in run.log
    assert run.compose_calls == []
