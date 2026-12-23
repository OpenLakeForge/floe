from __future__ import annotations

import json
import os
import shlex
import subprocess
import threading
from collections.abc import Callable, Generator, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .events import render_log_event
from .manifest import ManifestExecution, ManifestRunnerDefinition, render_execution_args


@dataclass(frozen=True)
class RunResult:
    stdout: str
    stderr: str
    exit_code: int
    status: str | None = None
    failure_reason: str | None = None
    backend_metadata: dict[str, str | int | None] = field(default_factory=dict)
    logged: bool = False  # each event already went to the `log` callback, as it happened


def drain(gen: Generator[Any, None, RunResult]) -> RunResult:
    """Run a generator to its end and return its `return` value."""
    while True:
        try:
            next(gen)
        except StopIteration as stop:
            return stop.value


class Runner:
    def stream_floe_entities(
        self,
        config_uri: str,
        run_id: str | None,
        domain: str,
        entities: list[str],
        execution: ManifestExecution,
        runner_definition: ManifestRunnerDefinition,
        manifest_uri: str | None = None,
        dagster_run_id: str | None = None,
        dagster_job_name: str | None = None,
    ) -> Generator[dict[str, Any], None, RunResult]:
        """`run_floe_entities` that may also yield each Floe event while the run is in progress (default: none)."""
        yield from ()
        return self.run_floe_entities(
            config_uri,
            run_id,
            domain,
            entities,
            execution,
            runner_definition,
            manifest_uri,
            dagster_run_id,
            dagster_job_name,
        )

    def run_floe_entities(
        self,
        config_uri: str,
        run_id: str | None,
        domain: str,
        entities: list[str],
        execution: ManifestExecution,
        runner_definition: ManifestRunnerDefinition,
        manifest_uri: str | None = None,
        dagster_run_id: str | None = None,
        dagster_job_name: str | None = None,
    ) -> RunResult:
        """One run for several entities of `domain`, one after another (`job_scope: domain`)."""
        raise NotImplementedError

    def run_floe_entity(
        self,
        config_uri: str,
        run_id: str | None,
        entity: str,
        log_format: str = "json",
        execution: ManifestExecution | None = None,
        runner_definition: ManifestRunnerDefinition | None = None,
        manifest_uri: str | None = None,
        dagster_run_id: str | None = None,
        dagster_job_name: str | None = None,
        log: Callable[[str], None] | None = None,
    ) -> RunResult:
        """`log`, when given, may receive each event's log line while the run is in progress (then `logged` is set)."""
        raise NotImplementedError


class LocalRunner(Runner):
    def __init__(self, floe_bin: str = "floe", timeout: float | None = None) -> None:
        self._floe_cmd = shlex.split(floe_bin)
        self._timeout = timeout

    def run_floe_entities(
        self,
        config_uri: str,
        run_id: str | None,
        domain: str,
        entities: list[str],
        execution: ManifestExecution,
        runner_definition: ManifestRunnerDefinition,
        manifest_uri: str | None = None,
        dagster_run_id: str | None = None,
        dagster_job_name: str | None = None,
    ) -> RunResult:
        return drain(
            self.stream_floe_entities(
                config_uri,
                run_id,
                domain,
                entities,
                execution,
                runner_definition,
                manifest_uri,
                dagster_run_id,
                dagster_job_name,
            )
        )

    def stream_floe_entities(
        self,
        config_uri: str,
        run_id: str | None,
        domain: str,
        entities: list[str],
        execution: ManifestExecution,
        runner_definition: ManifestRunnerDefinition,
        manifest_uri: str | None = None,
        dagster_run_id: str | None = None,
        dagster_job_name: str | None = None,
    ) -> Generator[dict[str, Any], None, RunResult]:
        if runner_definition.runner_type != "kubernetes_job":
            raise NotImplementedError("job_scope: domain needs a kubernetes_job runner")
        # `--entities {entity_name}` takes a comma list, so the entity token renders them all
        args = [
            *self._floe_cmd,
            *render_execution_args(
                execution,
                config_uri=config_uri,
                entity_name=",".join(entities),
                run_id=run_id,
                manifest_uri=manifest_uri,
            ),
        ]
        from .kubernetes_runner import follow_kubernetes_job, sized_for

        return (
            yield from follow_kubernetes_job(
                args,
                entity=domain,
                runner=sized_for(runner_definition, dagster_job_name, domain),
                dagster_run_id=dagster_run_id,
                dagster_job_name=dagster_job_name,
            )
        )

    def run_floe_entity(
        self,
        config_uri: str,
        run_id: str | None,
        entity: str,
        log_format: str = "json",
        execution: ManifestExecution | None = None,
        runner_definition: ManifestRunnerDefinition | None = None,
        manifest_uri: str | None = None,
        dagster_run_id: str | None = None,
        dagster_job_name: str | None = None,
        log: Callable[[str], None] | None = None,
    ) -> RunResult:
        if runner_definition is not None and runner_definition.runner_type == "kubernetes_job":
            if execution is None:
                raise ValueError("execution contract is required for kubernetes_job runner")
            args = [*self._floe_cmd]
            args.extend(
                render_execution_args(
                    execution,
                    config_uri=config_uri,
                    entity_name=entity,
                    run_id=run_id,
                    manifest_uri=manifest_uri,
                )
            )
            from .kubernetes_runner import run_kubernetes_job, sized_for

            return run_kubernetes_job(
                args,
                entity=entity,
                runner=sized_for(runner_definition, dagster_job_name, None),
                dagster_run_id=dagster_run_id,
                dagster_job_name=dagster_job_name,
            )

        if runner_definition is not None and runner_definition.runner_type == "databricks_job":
            if execution is None:
                raise ValueError("execution contract is required for databricks_job runner")
            args = [*self._floe_cmd]
            args.extend(
                render_execution_args(
                    execution,
                    config_uri=config_uri,
                    entity_name=entity,
                    run_id=run_id,
                    manifest_uri=manifest_uri,
                )
            )
            from .databricks_runner import run_databricks_job

            return run_databricks_job(
                args,
                entity=entity,
                runner=runner_definition,
                dagster_run_id=dagster_run_id,
                dagster_job_name=dagster_job_name,
            )

        if runner_definition is not None and runner_definition.runner_type != "local_process":
            raise NotImplementedError(
                f"unsupported runner type for dagster-floe LocalRunner: {runner_definition.runner_type!r}"
            )

        if execution is not None:
            if execution.log_format != "json":
                raise ValueError(f"unsupported execution.log_format for LocalRunner: {execution.log_format}")
            if not execution.result_contract.run_finished_event:
                raise ValueError("execution.result_contract.run_finished_event must be true")
            args = [*self._floe_cmd]
            args.extend(
                render_execution_args(
                    execution,
                    config_uri=config_uri,
                    entity_name=entity,
                    run_id=run_id,
                    manifest_uri=manifest_uri,
                )
            )
            if run_id and not _contains_run_id_placeholder(execution):
                args.extend(["--run-id", run_id])
            cwd = _resolve_workdir(config_uri=config_uri, workdir=execution.defaults.workdir)
            env_overrides = execution.defaults.env
        else:
            args = [*self._floe_cmd, "run", "-c", config_uri, "--entities", entity]
            if run_id:
                args.extend(["--run-id", run_id])
            args.extend(["--log-format", log_format])
            cwd = None
            env_overrides = None
        return _run(
            args,
            cwd=cwd,
            env_overrides=env_overrides,
            dagster_job_name=dagster_job_name,
            timeout=self._timeout,
        )


# ponytail: `floe.set_observer` is process-global, so in-process runs are serialized; one
# run's events never reach another run's logs. Per-run observers in `floe.run_manifest` lift it.
_IN_PROCESS_LOCK = threading.Lock()


@contextmanager
def _scoped_environ(extra: Mapping[str, str]) -> Iterator[None]:
    """Set `extra` in `os.environ`, and put the whole environment back on exit, as the run may add to it."""
    saved = os.environ.copy()
    os.environ.update(extra)
    try:
        yield
    finally:
        os.environ.clear()
        os.environ.update(saved)


class InProcessRunner(LocalRunner):
    """Runs a local `floe run --manifest` (or `-c [-p]`) through the `floe` Python API; anything else as LocalRunner."""

    def run_floe_entity(
        self,
        config_uri: str,
        run_id: str | None,
        entity: str,
        log_format: str = "json",
        execution: ManifestExecution | None = None,
        runner_definition: ManifestRunnerDefinition | None = None,
        manifest_uri: str | None = None,
        dagster_run_id: str | None = None,
        dagster_job_name: str | None = None,
        log: Callable[[str], None] | None = None,
    ) -> RunResult:
        args = (
            render_execution_args(
                execution,
                config_uri=config_uri,
                entity_name=entity,
                run_id=run_id,
                manifest_uri=manifest_uri,
            )
            if execution is not None
            else []
        )
        # ponytail: a timeout, env, workdir or other flags fall back to the CLI subprocess (it can be
        # killed, gets its own env); an in-process cancel/timeout lifts the timeout case.
        known = {"--log-format", "json", "--quiet", "--entities", entity, "--full-refresh"}
        known |= {"--run-id", run_id} if run_id else set()
        # config mode (`manifest_from_config`): `run -c <config> [-p <profile>]`
        profile = args[4] if args[1:2] == ["-c"] and args[3:4] == ["-p"] else None
        head = 5 if profile else 3
        if (
            self._timeout is not None
            or execution is None
            or execution.defaults.env
            or execution.defaults.workdir
            or (runner_definition is not None and runner_definition.runner_type != "local_process")
            or args[:2] not in (["run", "--manifest"], ["run", "-c"])
            or len(args) < head
            or not set(args[head:]) <= known
            or args.count("--entities") != 1
            or args[args.index("--entities") + 1 :][:1] != [entity]  # it selects only `entity`
        ):
            return super().run_floe_entity(
                config_uri,
                run_id,
                entity,
                log_format,
                execution,
                runner_definition,
                manifest_uri,
                dagster_run_id,
                dagster_job_name,
            )
        import floe

        events: list[Mapping[str, object]] = []
        job = {"DAGSTER_JOB_NAME": dagster_job_name} if dagster_job_name else {}
        # the env the subprocess gets, for the lineage parent run; restored on exit
        with _IN_PROCESS_LOCK, _scoped_environ(job):

            def observe(event: Mapping[str, object]) -> None:
                events.append(event)
                if log is not None:  # live, as `_log_floe_output` renders it after a subprocess
                    log(render_log_event(event) or f"floe stdout | {json.dumps(event, ensure_ascii=False)}")

            floe.set_observer(observe)
            try:
                full_refresh = "--full-refresh" in args
                outcome = (
                    floe.run_manifest(args[2], entities=[entity], run_id=run_id, full_refresh=full_refresh)
                    if args[1] == "--manifest"
                    else floe.run(
                        args[2],
                        entities=[entity],
                        run_id=run_id,
                        full_refresh=full_refresh,
                        profile_path=profile,
                    )
                )
                stderr, exit_code = "", outcome.summary["run"]["exit_code"]
            except floe.FloeError as exc:  # as the CLI: the message on stderr, exit code 1
                stderr, exit_code = str(exc), 1
            finally:
                floe.clear_observer()
        stdout = "".join(json.dumps(e, ensure_ascii=False) + "\n" for e in events)
        return RunResult(stdout=stdout, stderr=stderr, exit_code=exit_code, logged=log is not None)


# Conventional exit code for a process killed by a timeout (matches timeout(1)).
_TIMEOUT_EXIT_CODE = 124


def _run(
    args: list[str],
    cwd: str | None = None,
    env_overrides: dict[str, str] | None = None,
    dagster_job_name: str | None = None,
    timeout: float | None = None,
) -> RunResult:
    env = os.environ.copy()
    if env_overrides:
        env.update(env_overrides)
    if dagster_job_name:
        env["DAGSTER_JOB_NAME"] = dagster_job_name
    if "-p" not in args and "--profile" not in args and "FLOE_PROFILE" not in (env_overrides or {}):
        env["FLOE_PROFILE"] = ""  # empty: no profile, not the worker's own; execution env wins (#1652)
    try:
        proc = subprocess.run(
            args,
            cwd=cwd,
            env=env,
            text=True,
            capture_output=True,
            timeout=timeout,
        )
    except subprocess.TimeoutExpired as exc:
        # Surface the timeout as a failed RunResult (non-zero exit) rather than
        # raising, so the asset layer turns it into a clean Dagster Failure with
        # the reason in metadata — mirroring how the k8s/databricks runners
        # report failures and keeping runner.py free of any dagster imports.
        return RunResult(
            stdout=_as_text(exc.stdout),
            stderr=_as_text(exc.stderr),
            exit_code=_TIMEOUT_EXIT_CODE,
            status="timeout",
            failure_reason=f"floe run exceeded the {timeout}s timeout and was terminated",
        )
    return RunResult(stdout=proc.stdout, stderr=proc.stderr, exit_code=proc.returncode)


def _as_text(value: str | bytes | None) -> str:
    if value is None:
        return ""
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return value


def _contains_run_id_placeholder(execution: ManifestExecution) -> bool:
    return any("{run_id}" in token for token in execution.base_args) or any(
        "{run_id}" in token for token in execution.per_entity_args
    )


def _resolve_workdir(config_uri: str, workdir: str | None) -> str | None:
    if not workdir:
        return None

    workdir_path = Path(workdir)
    if workdir_path.is_absolute():
        return str(workdir_path)

    if "://" not in config_uri:
        return str((Path(config_uri).resolve().parent / workdir_path).resolve())

    return str(workdir_path.resolve())
