"""Storage and catalog definitions, ported from `config/parse.rs` (`parse_storages`, `parse_catalogs_with_context`)."""

from typing import Literal, NamedTuple

from pydantic import BaseModel, ConfigDict, Field, SecretStr

from floe.config.types import NO_ICEBERG, EntityConfig, catalog_ident
from floe.config.yaml import (
    get_string,
    opt_bool,
    opt_string,
    validate_known_keys,
    yaml_array,
    yaml_hash,
)
from floe.errors import FloeConfigError

Hash = dict[object, object]


class _Model(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class StorageDefinition(_Model):
    name: str
    type: str
    bucket: str | None
    region: str | None
    account: str | None
    container: str | None
    prefix: str | None
    endpoint: str | None
    path_style_access: bool | None


class StoragesConfig(_Model):
    default: str | None
    definitions: list[StorageDefinition]


class CatalogDefinition(_Model):
    """An Iceberg REST or AWS Glue catalog, or a Unity Catalog for external Delta tables."""

    name: str
    type: Literal["rest", "glue", "unity"] = "rest"
    # REST only
    uri: str = ""
    credential: SecretStr | None = None
    warehouse: str | None = None
    oauth2_server_uri: str | None = None
    scope: str | None = None
    warehouse_storage: str | None
    warehouse_prefix: str | None
    # Glue only; `allow_takeover` is accepted and ignored
    region: str | None = None
    database: str | None = None
    create_database_if_missing: bool = True
    # Unity only; `token` is an env reference like the REST `credential`, expanded when the table is registered
    host: str | None = None
    catalog: str | None = None
    # `schema` shadows a BaseModel attribute, so the field is `schema_` and the key stays `schema`.
    schema_: str | None = Field(default=None, alias="schema")
    token: SecretStr | None = None
    create_schema_if_missing: bool = True


class CatalogsConfig(_Model):
    default: str | None
    definitions: list[CatalogDefinition]


class IcebergName(NamedTuple):
    catalog: CatalogDefinition | None  # None: the reference is unknown, which validation refuses
    folder: str  # the namespace part of a table location
    namespace: str  # where the table is: the Glue database when there is one, else `folder`
    table: str


def iceberg_name(
    catalogs: CatalogsConfig | None, entity: EntityConfig, kind: Literal["accepted", "rejected"]
) -> IcebergName:
    """The table an Iceberg sink writes. A rejected sink's table defaults to `<entity>_rejected`."""
    sink = entity.sink.accepted if kind == "accepted" else entity.sink.rejected
    options = (sink and sink.iceberg) or NO_ICEBERG
    name = options.catalog or (catalogs and catalogs.default)
    catalog = next((c for c in (catalogs.definitions if catalogs else []) if c.name == name), None)
    # what `{domain}` in the database stands for (validated: set when the database has the token)
    scope = options.namespace or entity.domain
    database = catalog and catalog.database
    if database is not None:
        database = database.replace("{domain}", catalog_ident(scope or ""))
    folder = catalog_ident(scope or database or "default")
    table = catalog_ident(options.table or (entity.name if kind == "accepted" else f"{entity.name}_rejected"))
    return IcebergName(catalog, folder, folder if database is None else database, table)


def _items(value: object, context: str) -> tuple[Hash, list[object]]:
    """The `default` + `definitions` shape shared by `storages` and `catalogs`."""
    hash = yaml_hash(value, context)
    validate_known_keys(hash, context, ("default", "definitions"))
    if "definitions" not in hash:
        raise FloeConfigError(f"missing required field {context}.definitions", code="config_missing_key")
    return hash, yaml_array(hash["definitions"], f"{context}.definitions")


_STORAGE_KEYS = (
    "name",
    "type",
    "bucket",
    "region",
    "account",
    "container",
    "prefix",
    "endpoint",
    "path_style_access",
)
_CATALOG_KEYS = (
    "name",
    "type",
    "uri",
    "credential",
    "warehouse",
    "oauth2_server_uri",
    "scope",
    "warehouse_storage",
    "warehouse_prefix",
    "region",
    "database",
    "create_database_if_missing",
    "allow_takeover",
    "host",
    "catalog",
    "schema",
    "token",
    "create_schema_if_missing",
)


def _storage(value: object, ctx: str) -> StorageDefinition:
    hash = yaml_hash(value, ctx)
    validate_known_keys(hash, ctx, _STORAGE_KEYS)
    definition = StorageDefinition(
        name=get_string(hash, "name", ctx),
        type=get_string(hash, "type", ctx),
        bucket=opt_string(hash, "bucket", ctx),
        region=opt_string(hash, "region", ctx),
        account=opt_string(hash, "account", ctx),
        container=opt_string(hash, "container", ctx),
        prefix=opt_string(hash, "prefix", ctx),
        endpoint=opt_string(hash, "endpoint", ctx),
        path_style_access=opt_bool(hash, "path_style_access", ctx),
    )
    return definition


def _catalog(value: object, ctx: str) -> CatalogDefinition:
    hash = yaml_hash(value, ctx)
    validate_known_keys(hash, ctx, _CATALOG_KEYS)
    name = get_string(hash, "name", ctx)
    catalog_type = get_string(hash, "type", ctx)
    if catalog_type == "unity":
        return CatalogDefinition(
            name=name,
            type="unity",
            host=get_string(hash, "host", ctx),
            catalog=get_string(hash, "catalog", ctx),
            schema=get_string(hash, "schema", ctx),  # pyright: ignore[reportCallIssue] -- the field is `schema_`, set by its alias
            token=SecretStr(get_string(hash, "token", ctx)),
            create_schema_if_missing=opt_bool(hash, "create_schema_if_missing", ctx) is not False,
            warehouse_storage=None,
            warehouse_prefix=None,
        )
    if catalog_type == "glue":
        return CatalogDefinition(
            name=name,
            type="glue",
            region=get_string(hash, "region", ctx),
            database=get_string(hash, "database", ctx),
            create_database_if_missing=opt_bool(hash, "create_database_if_missing", ctx) is not False,
            warehouse_storage=opt_string(hash, "warehouse_storage", ctx),
            warehouse_prefix=opt_string(hash, "warehouse_prefix", ctx),
        )
    if catalog_type != "rest":
        raise FloeConfigError(
            f"{ctx} name={name} has unsupported type={catalog_type} (supported: glue, rest)",
            code="config_invalid_value",
        )
    uri = get_string(hash, "uri", ctx)
    credential = opt_string(hash, "credential", ctx)
    return CatalogDefinition(
        name=name,
        uri=uri,
        credential=None if credential is None else SecretStr(credential),
        warehouse=opt_string(hash, "warehouse", ctx),
        oauth2_server_uri=opt_string(hash, "oauth2_server_uri", ctx),
        scope=opt_string(hash, "scope", ctx),
        warehouse_storage=opt_string(hash, "warehouse_storage", ctx),
        warehouse_prefix=opt_string(hash, "warehouse_prefix", ctx),
    )


def parse_storages(value: object, context: str = "storages") -> StoragesConfig:
    hash, items = _items(value, context)
    definitions: list[StorageDefinition] = []
    for index, item in enumerate(items):
        try:
            definitions.append(_storage(item, f"{context}.definitions"))
        except FloeConfigError as e:
            raise FloeConfigError(f"{context}.definitions[{index}]: {e}", code=e.code) from e
    return StoragesConfig(default=opt_string(hash, "default", context), definitions=definitions)


def parse_catalogs(value: object, context: str = "catalogs") -> CatalogsConfig:
    hash, items = _items(value, context)
    definitions: list[CatalogDefinition] = []
    for index, item in enumerate(items):
        try:
            definitions.append(_catalog(item, f"{context}.definitions"))
        except FloeConfigError as e:
            raise FloeConfigError(f"{context}.definitions[{index}]: {e}", code=e.code) from e
    return CatalogsConfig(default=opt_string(hash, "default", context), definitions=definitions)
