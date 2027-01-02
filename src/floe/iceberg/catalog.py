"""Polaris REST catalog access, ported from `io/write/iceberg/rest.rs` and `iceberg/schema.rs`."""

import os
import re
import shutil
import tempfile
import threading
import weakref
from collections.abc import Generator, Sequence
from contextlib import contextmanager, suppress
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

import polars as pl
import pyiceberg.exceptions
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.exceptions import (
    NamespaceAlreadyExistsError,
    NoSuchNamespaceError,
    NoSuchTableError,
)
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.transforms import parse_transform
from pyiceberg.types import NestedField

from floe.config.storage import CatalogDefinition, StorageDefinition
from floe.config.types import SchemaEvolutionMode
from floe.errors import ErrorCode, FloeConfigError, FloeError, FloeRunError
from floe.extras import missing

if TYPE_CHECKING:
    import duckdb

# (column, transform) pairs, as in the entity's `sink.accepted.partition_spec`;
# a bucket is `bucket[N]` (PyIceberg's notation) with N its `num_buckets`
PartitionFields = Sequence[tuple[str, str]]

_TRANSFORMS = frozenset({"identity", "year", "month", "day", "hour"})
# first id of a partition field, as in the Iceberg spec
_PARTITION_FIELD_ID_START = 1000
DUCKDB_CATALOG = "floe_catalog"
# the ADR's limits (python-core-for-olf.md, "Supported limits"); DuckDB's own default is 80% of the
# host's RAM, not the cgroup limit, so a Kubernetes pod is OOM-killed instead of spilling.
# Size pods at the memory limit + 2 GiB. The spill bound fails a runaway merge before it fills the disk.
DUCKDB_MEMORY_LIMIT = "4GB"
DUCKDB_MAX_TEMP_DIRECTORY_SIZE = "50GB"


def transform_name(field: PartitionField) -> str:
    return str(field.transform)  # pyright: ignore[reportUnknownMemberType, reportUnknownArgumentType] -- PyIceberg leaves Transform unparametrized


# PyIceberg has no common base exception: take every class its exceptions module defines
_PYICEBERG_ERRORS = tuple(
    c
    for c in vars(pyiceberg.exceptions).values()
    if isinstance(c, type) and issubclass(c, Exception) and c.__module__ == pyiceberg.exceptions.__name__
)
try:
    from botocore.exceptions import BotoCoreError, ClientError

    _s3_errors: tuple[type[Exception], ...] = (BotoCoreError, ClientError)
except ImportError:  # no s3 extra: nothing here raises them
    _s3_errors = ()
try:
    from duckdb import Error as DuckDBError

    _merge_errors: tuple[type[Exception], ...] = (DuckDBError,)
except ImportError:  # no merge extra: nothing here raises it
    _merge_errors = ()
# ValueError: PyIceberg and Arrow reject bad data and schemas with it. A TypeError, KeyError or
# AttributeError is a bug in Floe and propagates.
_RUN_ERRORS: tuple[type[Exception], ...] = (
    OSError,
    ValueError,
    pl.exceptions.PolarsError,
    *_merge_errors,
    *_s3_errors,
    *_PYICEBERG_ERRORS,
)


@contextmanager
def run_error(context: str, *, code: ErrorCode = "run_catalog_error") -> Generator[None]:
    try:
        yield
    except FloeError:  # already worded for the user, e.g. raised by the stream a write reads
        raise
    except _RUN_ERRORS as e:
        raise FloeRunError(f"{context}: {e}", code=code) from e


def _expand_env_part(part: str, catalog: str) -> str:
    if not part.startswith("${"):
        return part
    if not part.endswith("}"):
        raise FloeRunError(
            f"rest iceberg catalog {catalog} credential has unclosed env placeholder",
            code="run_invalid_setup",
        )
    name = part[2:-1]
    if not name or "{" in name or "}" in name:
        raise FloeRunError(
            f"rest iceberg catalog {catalog} credential has invalid env placeholder",
            code="run_invalid_setup",
        )
    value = os.environ.get(name)
    if value is None:
        raise FloeRunError(
            f"rest iceberg catalog {catalog} credential references env var {name} which is not set",
            code="run_invalid_setup",
        )
    return value


def _credential_props(catalog: str, credential: str) -> dict[str, str]:
    """`token:<v>` is a bearer token; `client_credentials:<id>:<secret>` and a plain value are OAuth2."""
    if "${" in credential:
        credential = ":".join(_expand_env_part(p, catalog) for p in credential.split(":"))
    if credential.startswith("token:"):
        return {"token": credential.removeprefix("token:")}
    return {"credential": credential.removeprefix("client_credentials:")}


_CATALOGS: dict[tuple[CatalogDefinition, StorageDefinition | None], Catalog] = {}
_CATALOGS_LOCK = threading.Lock()


def clear_catalogs() -> None:
    """Called when a run starts: a catalog is reused within a run only, never across runs."""
    with _CATALOGS_LOCK:
        _CATALOGS.clear()


def open_catalog(definition: CatalogDefinition, storage: StorageDefinition | None = None) -> Catalog:
    """One catalog per definition and storage until `clear_catalogs`, so the REST init (config, OAuth token) happens once.

    Safe to call from several threads (one init per key). PyIceberg 0.12 refetches an expired OAuth token
    itself: its REST calls retry once on a 401 after a new client-credentials request; a static `token:` has
    nothing to refetch, as with a freshly opened catalog. A failed init is not kept.
    """
    key = (definition, storage)
    with _CATALOGS_LOCK:
        if key not in _CATALOGS:
            _CATALOGS[key] = _open_catalog(definition, storage)
        return _CATALOGS[key]


_ADLS_KEY, _ADLS_SAS = "AZURE_STORAGE_ACCOUNT_KEY", "AZURE_STORAGE_SAS_TOKEN"
_ADLS_PRINCIPAL = {
    "adls.tenant-id": "AZURE_TENANT_ID",
    "adls.client-id": "AZURE_CLIENT_ID",
    "adls.client-secret": "AZURE_CLIENT_SECRET",
}


def _adls_props(storage: StorageDefinition) -> dict[str, str]:
    """FileIO props; credentials come from the environment, never from config."""
    props = {"adls.account-name": storage.account or ""}
    for prop, env in (("adls.account-key", _ADLS_KEY), ("adls.sas-token", _ADLS_SAS)):
        if value := os.environ.get(env):
            props[prop] = value
    principal = {prop: os.environ.get(env) for prop, env in _ADLS_PRINCIPAL.items()}
    if all(principal.values()):  # PyIceberg raises on a partial trio
        props |= {k: v for k, v in principal.items() if v}
    # a path-style service such as Azurite
    if storage.endpoint is not None and (connection := _azure_connection_string(storage)):
        props["adls.connection-string"] = connection
    return props


def _azure_connection_string(storage: StorageDefinition) -> str | None:
    """Account key or SAS from the environment; None means identity-based auth."""
    key, sas = os.environ.get(_ADLS_KEY), os.environ.get(_ADLS_SAS)
    if not (key or sas):
        return None
    endpoint = (storage.endpoint or f"https://{storage.account}.blob.core.windows.net").rstrip("/")
    parts = [f"AccountName={storage.account}", f"BlobEndpoint={endpoint}"]
    parts.append(f"AccountKey={key}" if key else f"SharedAccessSignature={(sas or '').lstrip('?')}")
    return ";".join(parts)


def _mask_secrets(text: str) -> str:
    for env in (_ADLS_KEY, _ADLS_SAS):
        if value := os.environ.get(env):
            text = text.replace(value, "***")
    return text


def _refuse_profile(storage: StorageDefinition, library: str, *unread: str) -> None:
    """Stop if the credentials come from a profile of a kind in `unread` (botocore's names), which `library` skips: it
    would sign as the machine's own role, or not at all. Environment keys win over a profile, so they pass."""
    try:
        import botocore.session
    except ImportError:  # no s3 extra
        return
    session = botocore.session.get_session()
    with run_error(f"aws credentials for storage {storage.name} failed"):
        # any other profile is read by every library, and without one botocore may ask the instance metadata service
        if not session.get_scoped_config().keys() & {"role_arn", "sso_session", "sso_start_url"}:
            return
        found = session.get_credentials()
    if found is not None and found.method in unread:
        name = session.profile or "default"
        kind = "signs in with SSO" if found.method == "sso" else "assumes a role"
        raise FloeRunError(
            f"iceberg on s3 storage {storage.name}: AWS profile {name} {kind}, which {library} does not support; set AWS_PROFILE to "
            f"a profile with `credential_process = aws configure export-credentials --profile {name}`",
            code="run_not_supported",
        )


def _open_catalog(definition: CatalogDefinition, storage: StorageDefinition | None) -> Catalog:
    """Credentials for S3 and Glue come from the environment; the catalog never vends them."""
    props = {
        "type": "rest",
        "uri": definition.uri,
        "header.X-Iceberg-Access-Delegation": "",
    }
    if definition.type == "glue":
        props = {"type": "glue", "glue.region": definition.region or ""}
    if definition.warehouse is not None:
        props["warehouse"] = definition.warehouse
    if definition.credential is not None:
        props.update(_credential_props(definition.name, definition.credential.get_secret_value()))
    if definition.oauth2_server_uri is not None:
        props["oauth2-server-uri"] = definition.oauth2_server_uri
    if definition.scope is not None:
        props["scope"] = definition.scope
    if storage is not None and storage.type == "adls":
        # PyArrowFileIO reads abfss://<container>@<account> as a path (InvalidResourceName); adlfs takes that form
        props["py-io-impl"] = "pyiceberg.io.fsspec.FsspecFileIO"
    elif storage is not None and storage.type == "gcs":
        # gs defaults to fsspec (gcsfs); pin PyArrow, which needs no extra package
        props["py-io-impl"] = "pyiceberg.io.pyarrow.PyArrowFileIO"
    if storage is not None and storage.type == "adls":
        props |= _adls_props(storage)
    elif storage is not None and storage.type == "gcs":
        if storage.endpoint is not None:  # fake-gcs-server; otherwise ADC
            props["gcs.service.host"] = storage.endpoint
    elif storage is not None:
        _refuse_profile(storage, "PyArrow", "assume-role")
        # PyArrow's AWS SDK asks for response checksums, which OVHcloud refuses; S3Client turns them off the same way
        os.environ.setdefault("AWS_RESPONSE_CHECKSUM_VALIDATION", "when_required")
        if storage.endpoint is not None:
            props["s3.endpoint"] = storage.endpoint
        if storage.region is not None:
            props["s3.region"] = storage.region
        if storage.path_style_access is not None:
            props["s3.force-virtual-addressing"] = str(not storage.path_style_access).lower()
    with run_error(f"{definition.type} catalog init failed"):
        return load_catalog(definition.name, **props)


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _sql_options(options: dict[str, str]) -> str:
    return ", ".join(f"{k} {_sql_literal(v)}" for k, v in options.items())


def _duckdb_setup(definition: CatalogDefinition, storage: StorageDefinition | None) -> list[str]:
    """Secrets, then the ATTACH; S3 credentials come from the AWS chain, as for PyIceberg."""
    statements: list[str] = []
    auth: dict[str, str] = {}
    if definition.credential is not None:
        props = _credential_props(definition.name, definition.credential.get_secret_value())
        if "token" in props:
            auth["TOKEN"] = props["token"]
        else:
            client_id, colon, secret = props["credential"].partition(":")
            if not colon:  # PyIceberg sends it as a secret alone; DuckDB requires a client id
                raise FloeConfigError(
                    f"rest iceberg catalog {definition.name} credential needs client_id:client_secret "
                    "for merges (DuckDB has no secret-only OAuth2)",
                    code="config_invalid_value",
                )
            auth |= {
                "CLIENT_ID": client_id,
                "CLIENT_SECRET": secret,
                "OAUTH2_SERVER_URI": definition.oauth2_server_uri or f"{definition.uri.rstrip('/')}/v1/oauth/tokens",
            }
            if definition.scope is not None:
                auth["OAUTH2_SCOPE"] = definition.scope
    if storage is not None and storage.type == "gcs":
        raise FloeConfigError(
            f"iceberg merges and compaction are not supported on gcs storage {storage.name} "
            "(DuckDB's GCS secret takes HMAC keys only, no ADC)",
            code="config_not_supported",
        )
    if storage is not None and storage.type == "adls":
        connection = _azure_connection_string(storage)
        azure = (
            {"CONNECTION_STRING": connection}
            if connection
            else {"PROVIDER": "credential_chain", "ACCOUNT_NAME": storage.account or ""}
        )
        statements.append(f"CREATE SECRET (TYPE azure, {_sql_options(azure)})")
    if storage is not None and storage.type == "s3":
        _refuse_profile(storage, "DuckDB (merges and compaction)", "assume-role", "sso")
        # without REFRESH, DuckDB keeps the first key of the chain for the whole connection
        s3 = {"PROVIDER": "credential_chain", "REFRESH": "auto"}
        if storage.region is not None:
            s3["REGION"] = storage.region
        if storage.endpoint is not None:
            endpoint = urlsplit(storage.endpoint)
            s3["ENDPOINT"] = endpoint.netloc or endpoint.path
            s3["USE_SSL"] = str(endpoint.scheme != "http").lower()
        if storage.path_style_access:
            s3["URL_STYLE"] = "path"
        statements.append(f"CREATE SECRET (TYPE s3, {_sql_options(s3)})")
    # no access delegation, as in `open_catalog`
    attach = {"TYPE": "iceberg", "ENDPOINT": definition.uri, "ACCESS_DELEGATION_MODE": "none"}
    if auth:
        statements.append(f"CREATE SECRET floe_auth (TYPE iceberg, {_sql_options(auth)})")
        attach["SECRET"] = "floe_auth"
    else:
        attach["AUTHORIZATION_TYPE"] = "none"
    warehouse = _sql_literal(definition.warehouse or "")
    statements.append(f"ATTACH {warehouse} AS {DUCKDB_CATALOG} ({_sql_options(attach)})")
    return statements


def open_duckdb(definition: CatalogDefinition, storage: StorageDefinition | None = None) -> "duckdb.DuckDBPyConnection":
    """DuckDB with the catalog attached as `DUCKDB_CATALOG`."""
    try:
        import duckdb
    except ImportError:
        raise missing("merge", "iceberg merges and compaction") from None
    # validation rejects Glue merges; compaction lands here too
    if definition.type != "rest":
        raise FloeConfigError(
            f"iceberg catalog {definition.name}: merges and compaction require a rest catalog (got {definition.type})",
            code="config_not_supported",
        )
    statements = _duckdb_setup(definition, storage)
    with run_error("duckdb catalog attach failed"):
        spill = tempfile.mkdtemp(prefix="floe-duckdb-")
        con = duckdb.connect(
            config={
                "memory_limit": DUCKDB_MEMORY_LIMIT,
                "temp_directory": spill,
                "max_temp_directory_size": DUCKDB_MAX_TEMP_DIRECTORY_SIZE,
            }
        )
        # the spill directory lives as long as the connection (also on `with` exit and at interpreter exit)
        weakref.finalize(con, shutil.rmtree, spill, True)
        for statement in statements:
            try:
                con.execute(statement)
            except _RUN_ERRORS as e:  # DuckDB may echo the statement, secrets included
                raise FloeRunError(
                    f"duckdb catalog attach failed: {_mask_secrets(str(e))}", code="run_catalog_error"
                ) from None
    return con


def build_partition_spec(schema: Schema, fields: PartitionFields, entity: str) -> PartitionSpec:
    spec_fields: list[PartitionField] = []
    for index, (column, transform) in enumerate(fields):
        column = column.strip()
        try:
            source = schema.find_field(column)
        except ValueError:
            raise FloeRunError(
                f"entity.name={entity} iceberg partition_spec column {column} was not found in runtime schema",
                code="run_invalid_input",
            ) from None
        transform = transform.strip().lower()
        bucket = re.fullmatch(r"bucket\[[1-9][0-9]*\]", transform)
        if bucket is None and transform not in _TRANSFORMS:
            raise FloeRunError(
                f"entity.name={entity} iceberg partition_spec column {column} has unsupported runtime transform {transform}",
                code="run_not_supported",
            )
        spec_fields.append(
            PartitionField(
                source_id=source.field_id,
                field_id=_PARTITION_FIELD_ID_START + index,
                transform=parse_transform(transform),
                name=column if transform == "identity" else f"{column}_{'bucket' if bucket else transform}",
            )
        )
    return PartitionSpec(*spec_fields)


def _describe_field(field: NestedField) -> str:
    required = "required" if field.required else "optional"
    return f"{field.name}:{field.field_type}:{required}"


def check_schema_matches(existing: Schema, expected: Schema, entity: str) -> None:
    """Strict schema evolution: any difference fails."""
    if len(existing.fields) != len(expected.fields):
        raise FloeRunError(
            f"entity.name={entity} iceberg schema evolution is not supported "
            f"(column count differs: existing={len(existing.fields)}, incoming={len(expected.fields)})",
            code="run_schema_evolution",
        )
    for index, (old, new) in enumerate(zip(existing.fields, expected.fields, strict=True)):
        if (old.name, old.required, old.field_type) != (
            new.name,
            new.required,
            new.field_type,
        ):
            raise FloeRunError(
                f"entity.name={entity} iceberg schema evolution is not supported "
                f"(column {index} differs: existing={_describe_field(old)} incoming={_describe_field(new)})",
                code="run_schema_evolution",
            )


def additive_columns(existing: Schema, expected: Schema, entity: str) -> list[NestedField]:
    """`add_columns`: only new columns are allowed; existing ones must keep their type and not become nullable."""
    incoming = {f.name: f for f in expected.fields}
    incompatible: list[str] = []
    for old in existing.fields:
        new = incoming.get(old.name)
        if new is None:
            incompatible.append(f"missing existing column {old.name}")
            continue
        if new.field_type != old.field_type:
            incompatible.append(f"column {old.name} type changed from {old.field_type} to {new.field_type}")
        if old.required and not new.required:
            incompatible.append(f"column {old.name} nullability changed from non-nullable to nullable")
    if incompatible:
        raise FloeRunError(
            f"entity.name={entity} iceberg schema evolution failed: add_columns supports additive changes only; "
            f"incompatible changes detected: {'; '.join(incompatible)}",
            code="run_schema_evolution",
        )
    known = {f.name for f in existing.fields}
    return [f for f in expected.fields if f.name not in known]


def _describe_spec(spec: PartitionSpec) -> str:
    if not spec.fields:
        return "unpartitioned"
    return ",".join(f"{f.source_id}:{f.name}:{transform_name(f).capitalize()}" for f in spec.fields)


def _key(spec: PartitionSpec) -> list[tuple[int, str, str]]:
    return [(f.source_id, f.name, transform_name(f)) for f in spec.fields]


def check_partition_spec_matches(existing: PartitionSpec, expected: PartitionSpec | None, entity: str) -> None:
    if expected is None:
        return
    if _key(existing) != _key(expected):
        raise FloeRunError(
            f"entity.name={entity} iceberg partition spec evolution is not supported "
            f"(existing={_describe_spec(existing)} incoming={_describe_spec(expected)})",
            code="run_schema_evolution",
        )


def ensure_table(
    catalog: Catalog,
    namespace: str,
    name: str,
    schema: Schema,
    entity: str,
    location: str | None = None,
    partition_fields: PartitionFields | None = None,
    schema_evolution: SchemaEvolutionMode = "strict",
    create_namespace: bool = True,
    merge_key: Sequence[str] = (),
) -> tuple[Table, list[str]]:
    """Create the namespace (unless `create_namespace` is off) and table if missing; otherwise check the table matches.

    With `add_columns`, columns new in `schema` are added as optional and returned by name; partition changes stay rejected.
    An existing table must already hold the `merge_key` columns.
    """
    identifier = (namespace, name)
    with run_error("rest catalog load_table failed"):
        try:
            table = catalog.load_table(identifier)
        except (
            NoSuchTableError,
            NoSuchNamespaceError,
        ):
            # a missing namespace raises either, per catalog
            table = None
    if table is None:
        ident = (namespace,)
        with run_error("rest catalog namespace_exists check failed"):
            namespace_exists = catalog.namespace_exists(ident)
        if not namespace_exists:
            if not create_namespace:
                raise FloeRunError(
                    f"entity.name={entity} iceberg namespace {namespace} does not exist and create_database_if_missing is false",
                    code="run_invalid_setup",
                )
            # another entity or process created it first
            with (
                run_error("rest catalog namespace create failed"),
                suppress(NamespaceAlreadyExistsError),
            ):
                catalog.create_namespace(ident)
        spec = None if partition_fields is None else build_partition_spec(schema, partition_fields, entity)
        with run_error("rest catalog create_table failed"):
            created = catalog.create_table(  # pyright: ignore[reportUnknownMemberType] -- PyIceberg's `schema` is `Schema | Unknown`
                identifier,
                schema,
                location=location,
                partition_spec=spec if spec is not None else PartitionSpec(),
            )
        return created, []
    if missing := [k for k in merge_key if k not in table.schema().column_names]:
        raise FloeRunError(
            f"entity.name={entity} iceberg schema evolution failed: merge key columns cannot be added: {', '.join(missing)}",
            code="run_schema_evolution",
        )
    added: list[NestedField] = []
    if schema_evolution == "add_columns":
        added = additive_columns(table.schema(), schema, entity)
        # field ids of `schema` may differ from the table's once columns are added
        check_schema = table.schema()
    else:
        check_schema_matches(table.schema(), schema, entity)
        check_schema = schema
    check_partition_spec_matches(
        table.spec(),
        None if partition_fields is None else build_partition_spec(check_schema, partition_fields, entity),
        entity,
    )
    if added:
        with run_error("rest catalog update_schema failed"):
            with table.update_schema() as update:
                for field in added:
                    update.add_column(field.name, field.field_type, required=False)
            table.refresh()
    return table, [f.name for f in added]
