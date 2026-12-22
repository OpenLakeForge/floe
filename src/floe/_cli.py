import argparse
import json
import os
import re
import sys
from dataclasses import asdict, is_dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import NoReturn, cast

import yaml
from pydantic import BaseModel, SecretStr

from floe import __version__, build_manifest
from floe._cli_output import Console, run_output
from floe.add_entity import add_entity
from floe.config.profile import (
    API_VERSION,
    KIND,
    ProfileConfig,
    active_profile,
    entity_workers,
    list_profiles,
    load_config_with_profile,
    named_profile,
    parse_profile,
    resolve_profile,
    use_profile,
    validate_runners,
)
from floe.config.project import RootConfig
from floe.config.types import EntityConfig
from floe.config.validate import REMOTE_URIS, validate_config
from floe.config.vars import config_env_sources
from floe.config.yaml import load_yaml, yaml_hash
from floe.contract.diff import diff_entity, render_diff
from floe.contract.importer import run_import
from floe.errors import FloeConfigError, FloeError, FloeIoError
from floe.lineage.observer import run_with_lineage
from floe.maintain import FLOOR_DAYS, FLOOR_SNAPSHOTS, ORPHAN_DELAY_DAYS, maintain
from floe.manifest_run import load_manifest, shown
from floe.run import domain_entities, select_entities
from floe.run.incremental import state_uri
from floe.run.local import localize
from floe.run.sources import resolve_source
from floe.state import EntityState, dump_state, forget, read_state, reset
from floe.storage.partitioning import partition_date, source_root, window
from floe.storage.paths import normalize_local_path
from floe.storage.resolve import write_object
from floe.storage.types import StorageClient


def _realpath(path: str) -> Path:
    if path.startswith("s3://"):
        raise FloeConfigError(
            f"{path}: a config must be a local path; download it first",
            code="config_invalid_value",
        )
    try:
        return Path(os.path.realpath(path, strict=True))
    except OSError as e:
        raise FloeIoError(
            f"{e.strerror} (os error {e.errno})", code="io_read_error"
        ) from e


def _profile(location: str | None) -> ProfileConfig | None:
    if not location:
        return None
    return parse_profile(location if location.startswith((*REMOTE_URIS, "env:")) else _realpath(location))  # fmt: skip


def _load(
    path: Path, profile: ProfileConfig | None, *, check_runners: bool = True
) -> RootConfig:
    root = load_config_with_profile(path, profile)
    if check_runners:
        validate_runners(root, profile)
    return root


def _warn_archive(entities: list[EntityConfig], profile: ProfileConfig | None) -> None:
    """Floe cannot tell whether profiles share a source, and an archive deletes the files it moves."""
    if profile is None:
        return
    for e in entities:
        if e.sink.archive is not None:
            print(f"warn: entity.name={e.name} sink.archive deletes source files under profile {profile.name}; turn it off when the source is shared or read-only", file=sys.stderr)  # fmt: skip


def _validate(args: argparse.Namespace) -> int:
    profile = _profile(args.profile)
    if args.config is None:
        if profile is None:
            raise FloeConfigError(
                "floe validate requires --config unless --profile is provided",
                code="config_missing_key",
            )
        print(f"Profile valid: {profile.name}")
        print(f"Schema: {API_VERSION}/{KIND}")
        print(f"Catalogs: {len(profile.catalogs.definitions) if profile.catalogs else 0}")  # fmt: skip
        return 0
    path = _realpath(args.config)
    root = _load(path, profile)
    validate_config(root)
    _warn_archive(select_entities(root, args.entities), profile)
    print(f"Config valid: {path}")
    print(f"Version: {root.version}")
    print(f"Report: {root.report.path}")
    print(f"Entities: {len(root.entities)}")
    for e in root.entities:
        print(f"Entity: {e.name}")
        print(f"  Source: {e.source.format} ({e.source.path})")
        print(f"  Sink accepted: {e.sink.accepted.format} ({e.sink.accepted.path})")
        if e.sink.rejected:
            print(f"  Sink rejected: {e.sink.rejected.format} ({e.sink.rejected.path})")  # fmt: skip
        print(f"  Severity: {e.policy.severity}")
    profile_arg = ""
    if args.profile:
        profile_arg = f" -p {args.profile if args.profile.startswith((*REMOTE_URIS, 'env:')) else os.path.realpath(args.profile)}"  # fmt: skip
    print(f"Next: floe run -c {path}{profile_arg}")
    return 0


def _selectors(root: RootConfig, args: argparse.Namespace) -> list[str]:
    if not args.domain:
        return args.entities
    if args.entities:
        raise FloeConfigError(
            "--domain cannot be combined with --entities", code="config_conflict"
        )
    return domain_entities(root, args.domain)


def _env_pair(token: str) -> tuple[str, str]:
    key, sep, value = token.partition("=")
    if not sep or not key:
        raise argparse.ArgumentTypeError(f"expected KEY=VALUE, got '{token}'")
    return key, value


def _run(args: argparse.Namespace) -> int:
    run_id = args.run_id or datetime.now(UTC).strftime("%Y-%m-%dT%H-%M-%S.%fZ")
    console = Console(args.log_format, run_id)
    profile: ProfileConfig | None = None
    if args.manifest is not None:
        try:  # a manifest that fails to load is logged after a `run_started`
            root, observed, path = load_manifest(args.manifest)
        except FloeIoError as e:  # a bare io error, logged with code `error`
            console.failed(FloeError(str(e), code=e.code), args.manifest)
            raise
        except FloeError as e:
            console.failed(e, args.manifest)
            raise
        config_uri = shown(args.manifest)  # as typed
        job = ""  # the lineage job is named `floe-run` (or `job_name`)
    elif args.config is None:
        raise FloeConfigError(
            "one of --config or --manifest is required", code="config_missing_key"
        )
    else:
        profile = _profile(args.profile)
        try:  # a missing config is logged without `run_started`
            path = _realpath(args.config)
        except FloeError as e:
            console.failed(e, None)
            raise
        try:
            root = _load(path, profile)
        except FloeError as e:
            console.failed(e, str(path))
            raise
        observed, job, config_uri = root.entities, str(path), None
    try:
        selectors = _selectors(root, args)
        if args.local is not None:
            # the configured contract, before the rewrite drops what it checks
            if args.manifest is None:
                validate_config(root)
            sample = args.input and Path(os.path.abspath(args.input))
            root = localize(root, selectors, Path(os.path.abspath(args.local)), sample)
            for setting in root.local or ():
                print(f"Local run: {setting}", file=sys.stderr)
        _warn_archive([e for e in root.entities if not selectors or {e.id, e.name} & set(selectors)], profile)  # fmt: skip
        outcome = run_with_lineage(
            path, root, observed, job, console, validate=args.manifest is None,
            run_id=run_id, entities=selectors, dry_run=args.dry_run, full_refresh=args.full_refresh,
            config_uri=config_uri,
        )  # fmt: skip
    except FloeError as e:
        console.failed(e, config_uri or str(path))
        raise
    mode = "quiet" if args.quiet else "verbose" if args.verbose else "default"
    out = run_output(outcome, root.entities, mode, console.timings)
    print(out, file=sys.stderr if args.log_format == "json" else sys.stdout)
    return 0 if args.dry_run else outcome.summary["run"]["exit_code"]


_CREDENTIAL_KEYS = ("token", "secret", "password", "key", "credential", "credentials", "auth")  # fmt: skip


def _plain(value: object, secret: bool = False) -> object:
    """Profile data as plain values: unset fields dropped, literals under credential-like keys `***`."""
    if isinstance(value, BaseModel):
        value = value.model_dump(exclude_none=True, by_alias=True)
    elif is_dataclass(value) and not isinstance(value, type):
        value = asdict(value)
    if isinstance(value, SecretStr):
        value = value.get_secret_value()
    if isinstance(value, dict):
        return {
            str(k): _plain(v, str(k).lower().endswith(_CREDENTIAL_KEYS))
            for k, v in cast("dict[object, object]", value).items()
            if v is not None
        }  # fmt: skip
    if isinstance(value, list):
        return [_plain(v, secret) for v in cast("list[object]", value)]
    # a `${NAME}` reference names a value without holding it
    if secret and isinstance(value, str) and not re.fullmatch(r"\$\{[^}]*\}", value):
        return "***"
    return value


def _profile_and_config(
    profile: ProfileConfig | None, config: Path
) -> dict[str, object]:
    """Which side sets each variable and block, as written, never resolved."""
    from_file, from_vars = config_env_sources(config)
    # in `resolve_vars` precedence order, lowest first
    sides = {
        "profile": dict(profile.variables) if profile else {},
        "config_env_file": from_file,
        "config_env_vars": from_vars,
    }
    plain = {side: cast("dict[str, str]", _plain(values)) for side, values in sides.items()}  # fmt: skip
    variables: dict[str, object] = {}
    for name in sorted({n for values in sides.values() for n in values}):
        found = {side: values[name] for side, values in sides.items() if name in values}  # fmt: skip
        theirs = {v for side, v in found.items() if side != "profile"}
        variables[name] = {side: plain[side][name] for side in found} | {
            "wins": list(found)[-1],
            "conflict": "profile" in found and bool(theirs - {found["profile"]}),
        }
    docs = load_yaml(config)
    raw = yaml_hash(docs[0], "root") if docs else {}
    blocks: dict[str, object] = {}
    for name in ("catalogs", "storages", "lineage", "report"):
        theirs = _plain(raw.get(name))
        ours = _plain(getattr(profile, name, None))
        if name == "report" and ours:
            blocks[name] = {"source": "profile+config", "value": {"profile": ours, "config": theirs}}  # fmt: skip
        elif ours:
            blocks[name] = {"source": "profile", "value": ours}
        elif theirs:
            blocks[name] = {"source": "config", "value": theirs}
    if profile and profile.orchestration:
        blocks["entity_workers"] = {"source": "profile", "value": entity_workers(profile.orchestration)}  # fmt: skip
    return {"variables": variables, "blocks": blocks}


def _profile_show(args: argparse.Namespace) -> int:
    if args.profile is None and args.config is None:
        raise FloeConfigError(
            "no profile selected: pass -p, set FLOE_PROFILE or run `floe profile use <name>`",
            code="config_missing_key",
        )
    profile = parse_profile(args.profile) if args.profile else None
    blocks = ("variables", "catalogs", "storages", "lineage", "report", "runner", "runners", "orchestration")  # fmt: skip
    shown = {b: _plain(getattr(profile, b)) for b in blocks if profile and getattr(profile, b)}  # fmt: skip
    head: dict[str, object] = {
        "name": profile and profile.name,
        "location": args.profile,
    }
    if args.config:
        head["config"] = str(_realpath(args.config))
        shown = _profile_and_config(profile, Path(str(head["config"])))
    if args.json:
        print(json.dumps(head | {"profile": shown}))
    else:
        print("\n".join(f"{k}: {v}" for k, v in head.items()))
        print(yaml.safe_dump(shown, sort_keys=False), end="")
    return 0


def _profile_command(args: argparse.Namespace) -> int:
    if args.profile_command == "use":
        use_profile(args.name)
        return 0
    if args.profile_command == "show":
        return _profile_show(args)
    active = active_profile()
    for name, file in list_profiles():
        # `FLOE_PROFILE` may hold a location instead of a name
        mark = active and (active[0] == name or Path(active[0]).resolve() == file.resolve())  # fmt: skip
        print(f"{'*' if mark else ' '} {name}  {file}")
    return 0


def _manifest(args: argparse.Namespace) -> int:
    remote = "://" in args.output
    manifest = build_manifest(
        args.config, args.profile, deterministic=args.deterministic,
        manifest_name=args.manifest_name, default_domain=args.default_domain,
        path_mode=args.manifest_path_mode, runtime=args.runtime,
        manifest_uri=args.output if remote else None,  # a remote `-o` is where the manifest is deployed
        entities=args.entities,
    )  # fmt: skip
    text = json.dumps(manifest, indent=2, ensure_ascii=False)
    if args.output == "-":
        print(text)
        return 0
    if (
        remote
    ):  # one PutObject: readers see the old or the new manifest, never a partial one
        write_object(args.output, text.encode())
    else:
        out = Path(args.output)
        out.parent.mkdir(parents=True, exist_ok=True)
        tmp = out.with_name(f".{out.name}.tmp")
        tmp.write_text(text)
        tmp.replace(out)
    print(f"Manifest written: {args.output}")
    return 0


def _add_entity(args: argparse.Namespace) -> int:
    config = (
        args.config if not os.path.exists(args.config) else str(_realpath(args.config))
    )
    added = add_entity(
        config, args.input, args.format, args.name, args.domain,
        args.source_ref, args.resource, args.output, args.dry_run,
    )  # fmt: skip
    if added.rendered is not None:
        print(f"# add-entity dry run (no file written)\n# entity: {added.name}")
        for note in added.notes:
            print(f"# note: {note}")
        print(added.rendered)
    else:
        print(f"Entity added: {added.name} (format={added.format}, columns={added.columns})")  # fmt: skip
        print(f"Config written: {added.output}")
        for note in added.notes:
            print(f"Note: {note}")
    return 0


def _contract(args: argparse.Namespace) -> int:
    if args.contract_command == "import":
        return run_import(args.workbook, args.output_dir, args.domain, args.dry_run, args.check, args.accept_breaking, args.config)  # fmt: skip
    path = _realpath(args.config)
    [entity] = select_entities(_load(path, _profile(args.profile), check_runners=False), [args.entity])  # fmt: skip
    changes = diff_entity(entity, Path(args.input))
    print(render_diff(entity.name, args.input, changes, args.format))
    return int(any(c.kind == "breaking" for c in changes))


def _forget(args: argparse.Namespace, entity: EntityConfig, root: RootConfig, path: Path, uri: str, client: StorageClient) -> int:  # fmt: skip
    if entity.incremental_mode != "file":
        raise FloeConfigError(
            f"entity.name={entity.name} state forget needs incremental_mode: file (is {entity.incremental_mode})",
            code="config_invalid_value",
        )  # fmt: skip
    p, config_dir = entity.source.partitioning, normalize_local_path(path.parent)
    src_root = source_root(resolve_source(entity, config_dir, root.storages)[0])

    def unlisted(state: EntityState, u: str) -> bool:
        start, day = p and window(p, entity.name, src_root, state), p and partition_date(p, entity.name, src_root, u)  # fmt: skip
        return bool(start and day and day < start)

    removed = forget(client, uri, entity.name, args.file, unlisted)
    print(f"Entity: {entity.name}\nState path: {uri}")
    for u, f in removed.items():
        print(
            f"Forgot: {u} (size={f.size}, mtime={f.mtime}, processed_at={f.processed_at})"
        )
    mode = entity.sink.write_mode
    if mode == "append":
        print("Note: old rows stay: duplicated, or rejected by the unique key, unless you removed them")  # fmt: skip
    elif mode != "overwrite":
        print("Note: re-sent rows become current over newer files' values")
    return 0


def _state(args: argparse.Namespace) -> int:
    if args.state_command in ("reset", "forget") and not args.yes:
        raise FloeConfigError(
            f"state {args.state_command} is destructive, rerun with --yes to confirm",
            code="config_invalid_value",
        )
    profile = _profile(args.profile)
    path = _realpath(args.config)
    root = _load(path, profile, check_runners=False)
    [entity] = select_entities(root, [args.entity])
    uri, client = state_uri(entity, normalize_local_path(path.parent), root.storages)
    if args.state_command == "forget":
        return _forget(args, entity, root, path, uri, client)
    if args.state_command == "reset":
        removed = reset(client, uri, entity.name)
        print(f"Entity: {entity.name}\nState path: {uri}")
        print(f"State reset: {'removed state object' if removed else 'no state object found'}")  # fmt: skip
        return 0
    state = read_state(client, uri, entity.name)
    print(f"Entity: {entity.name}\nIncremental mode: {entity.incremental_mode}\nState path: {uri}")  # fmt: skip
    if state is None:
        print("State exists: no\nTracked files: 0\nActive claims: 0")
        return 0
    print(f"State exists: yes\nTracked files: {len(state.files)}\nActive claims: {len(state.claims)}")  # fmt: skip
    print(f"Updated at: {state.updated_at or '(unknown)'}\n")
    print(dump_state(state).decode())
    return 0


def _maintain(args: argparse.Namespace) -> int:
    profile = _profile(args.profile)
    path = _realpath(args.config)
    results = maintain(
        path, _load(path, profile), args.entities, args.older_than_days, args.retain_last,
        args.orphan_delay_days, args.dry_run, args.compact, args.experimental,
    )  # fmt: skip
    expired, removed = ("to expire", "to remove") if args.dry_run else ("expired", "removed")  # fmt: skip
    for r in results:
        print(f"Entity: {r['entity']}\n  Table: {r['table']}")
        if c := r["compaction"]:
            print(f"  Compaction: {c['rewritten_data_files']} data files and {c['removed_delete_files']} delete files rewritten into {c['added_data_files']} data file(s)")  # fmt: skip
        print(f"  Snapshots {expired}: {r['expired_snapshots']}, kept: {r['kept_snapshots']}")  # fmt: skip
        print(f"  Orphan files {removed}: {len(r['orphan_files'])} ({r['orphan_bytes']} bytes)")  # fmt: skip
        for uri in r["orphan_files"] if args.dry_run else ():
            print(f"    {uri}")
    return 0


EX_USAGE = 64  # sysexits.h; argparse's 2 is the code of a run aborted by policy


class _Parser(argparse.ArgumentParser):
    """Subcommand parsers are built from this class too (`add_subparsers` uses the parent's type)."""

    def error(self, message: str) -> NoReturn:
        self.print_usage(sys.stderr)
        self.exit(EX_USAGE, f"{self.prog}: error: {message}\n")


def _parser() -> argparse.ArgumentParser:
    parser = _Parser(prog="floe")
    parser.add_argument("--version", action="version", version=f"floe {__version__}")
    commands = parser.add_subparsers(dest="command", required=True)
    validate = commands.add_parser("validate")
    run = commands.add_parser("run")
    run_source = run.add_mutually_exclusive_group()
    run_source.add_argument("-c", "--config")
    run_source.add_argument("--manifest")
    run.add_argument("--domain", action="extend", type=lambda s: s.split(","), default=[])  # fmt: skip
    run.add_argument("--run-id")
    run.add_argument("-F", "--full-refresh", action="store_true")
    run.add_argument("--dry-run", action="store_true")
    run.add_argument("--log-format", choices=("off", "text", "json"), default="off")
    run.add_argument("--env", action="append", type=_env_pair, default=[])
    run.add_argument("--local")
    run.add_argument("--input")
    verbosity = run.add_mutually_exclusive_group()
    verbosity.add_argument("--quiet", action="store_true")
    verbosity.add_argument("--verbose", action="store_true")
    validate.add_argument("-c", "--config")
    for command in (validate, run):
        command.add_argument("--entities", action="extend", type=lambda s: s.split(","), default=[])  # fmt: skip
        command.add_argument("-p", "--profile")
    generate = (
        commands.add_parser("manifest")
        .add_subparsers(dest="manifest_command", required=True)
        .add_parser("generate")
    )
    generate.add_argument("-c", "--config", required=True)
    generate.add_argument("-o", "--output", required=True)
    generate.add_argument("-p", "--profile")
    generate.add_argument("--deterministic", action="store_true")
    generate.add_argument("--manifest-name")
    generate.add_argument("--default-domain")
    generate.add_argument("--manifest-path-mode", default="default")
    generate.add_argument("--runtime", choices=("image", "cli"))
    generate.add_argument(
        "--entities", action="extend", default=[], type=lambda v: v.split(",")
    )
    profile = commands.add_parser("profile").add_subparsers(dest="profile_command", required=True)  # fmt: skip
    profile.add_parser("list")
    show = profile.add_parser("show")
    show.add_argument("-p", "--profile")
    show.add_argument("-c", "--config")
    show.add_argument("--json", action="store_true")
    use = profile.add_parser("use")
    use.add_argument("name", nargs="?")
    use.add_argument("--unset", action="store_true")
    add = commands.add_parser("add-entity")
    add.add_argument("-c", "--config", required=True)
    add.add_argument("--input", required=True)
    add.add_argument("--format", choices=("csv", "json", "parquet", "xlsx"))
    for flag in ("--name", "--domain", "--resource", "--output"):
        add.add_argument(flag)
    add.add_argument("--source", dest="source_ref")
    add.add_argument("--dry-run", action="store_true")
    contract = commands.add_parser("contract").add_subparsers(dest="contract_command", required=True)  # fmt: skip
    imp = contract.add_parser("import")
    imp.add_argument("workbook")
    imp.add_argument("--output-dir", required=True)
    imp.add_argument("--domain")
    imp.add_argument("-c", "--config")
    for flag in ("--dry-run", "--check", "--accept-breaking"):
        imp.add_argument(flag, action="store_true")
    diff = contract.add_parser("diff")
    diff.add_argument("-c", "--config", required=True)
    diff.add_argument("-p", "--profile")
    diff.add_argument("--entity", required=True)
    diff.add_argument("--input", required=True)
    diff.add_argument("--format", choices=("text", "json"), default="text")
    state = commands.add_parser("state").add_subparsers(dest="state_command", required=True)  # fmt: skip
    for name in ("inspect", "reset", "forget"):
        command = state.add_parser(name)
        command.add_argument("-c", "--config", required=True)
        command.add_argument("--entity", required=True)
        command.add_argument("-p", "--profile")
        if name != "inspect":
            command.add_argument("--yes", action="store_true")
        if name == "forget":
            command.add_argument("--file", action="append", required=True)
    maintain = commands.add_parser("maintain")
    maintain.add_argument("-c", "--config", required=True)
    maintain.add_argument("-p", "--profile")
    maintain.add_argument("--entities", action="extend", type=lambda s: s.split(","), default=[])  # fmt: skip
    maintain.add_argument("--older-than-days", type=int, default=FLOOR_DAYS)
    maintain.add_argument("--retain-last", type=int, default=FLOOR_SNAPSHOTS)
    maintain.add_argument("--orphan-delay-days", type=int, default=ORPHAN_DELAY_DAYS)
    maintain.add_argument("--dry-run", action="store_true")
    maintain.add_argument("--compact", action="store_true")
    maintain.add_argument("--experimental", action="store_true")
    return parser


def main() -> int:
    parser = _parser()
    args, extra = parser.parse_known_args()
    if args.command == "run" and args.manifest is not None and args.profile is not None:
        parser.error(
            "argument -p/--profile: not allowed with argument --manifest (the manifest is already compiled)"
        )
    if args.command == "profile" and args.profile_command == "use" and (args.name is None) == (not args.unset):  # fmt: skip
        parser.error("profile use: give a profile name or --unset, not both")
    if args.command == "run" and args.input is not None and args.local is None:
        parser.error("argument --input: requires --local")
    if extra:  # clap's wording for an unknown flag
        print(f"error: unexpected argument '{extra[0]}' found\n\nFor more information, try '--help'.", file=sys.stderr)  # fmt: skip
        return EX_USAGE
    try:
        # `run --env` first: it can set where a profile name is looked up
        os.environ.update(getattr(args, "env", []))
        if hasattr(args, "profile"):  # every command with `-p`: a name becomes its file
            # a compiled or deployed artifact never picks up a personal profile
            implicit = args.profile is None and not (
                args.command == "manifest"
                or getattr(args, "manifest", None) is not None
            )
            chosen = active_profile() if implicit else None
            if chosen:
                print(f"Using profile {chosen[0]} (from {chosen[1]})", file=sys.stderr)
                args.profile = chosen[0]
            saved = chosen[0] if chosen and chosen[1] == ".floe/active" else None
            try:
                # a saved name never falls back to a file of that name in the cwd
                args.profile = named_profile(saved) if saved else resolve_profile(args.profile)  # fmt: skip
            except FloeConfigError as e:
                if saved:
                    raise FloeConfigError(f"{e} (named by .floe/active)", code=e.code) from e  # fmt: skip
                raise
        if args.command == "profile":
            return _profile_command(args)
        if args.command == "manifest":
            return _manifest(args)
        if args.command == "add-entity":
            return _add_entity(args)
        if args.command == "contract":
            return _contract(args)
        if args.command == "state":
            return _state(args)
        if args.command == "maintain":
            return _maintain(args)
        return _run(args) if args.command == "run" else _validate(args)
    except FloeError as e:
        print(f"Error: {e}", file=sys.stderr)
        return 1
