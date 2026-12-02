import logging
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple, Union
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

from clickhouse_driver import Client
from clickhouse_driver.util.helpers import parse_url

from clickhouse_migrations.connection import (
    CLICKHOUSE_CONNECT,
    CLICKHOUSE_DRIVER,
    DEFAULT_PORT,
    ClickhouseConnectConnection,
    ClickhouseDriverConnection,
    Connection,
    TransportOptions,
    import_clickhouse_connect,
    normalize_db_url,
    transport_kwargs,
)
from clickhouse_migrations.defaults import (
    DB_HOST,
    DB_PASSWORD,
    DB_USER,
    LOCK,
    LOCK_TIMEOUT,
    LOCK_TTL,
    MIGRATIONS_TABLE,
    MIGRATIONS_TABLE_ENGINE,
)
from clickhouse_migrations.exceptions import MigrationException
from clickhouse_migrations.lock import KeeperMapLock, LockHeartbeat, LockHolder
from clickhouse_migrations.migration import (
    Migration,
    MigrationStorage,
    matches_migration,
)
from clickhouse_migrations.migrator import (
    STATUS_APPLIED,
    STATUS_PENDING,
    Migrator,
    StatusRow,
)
from clickhouse_migrations.schema_diff import (
    DbObject,
    SchemaDiff,
    TargetStatement,
    build_object,
    diff_schemas,
    prepare_target,
)
from clickhouse_migrations.schema_dump import (
    INNER_TABLE_PREFIXES,
    LOCK_TABLE,
    normalize_statement,
    render_dump,
    server_dependencies,
    sort_by_dependency,
)
from clickhouse_migrations.substitution import resolve_variables
from clickhouse_migrations.util import (
    format_table_reference,
    quote_identifier,
    quote_string,
    split_table_reference,
)


def _short_error(exc: BaseException) -> str:
    """A server error on one line, without the server stack trace."""
    message = str(exc).split("Stack trace", maxsplit=1)[0]
    return " ".join(message.split()) or repr(exc)


class ClickhouseCluster:  # pylint: disable=too-many-instance-attributes
    def __init__(  # pylint: disable=too-many-locals
        self,
        db_host: str = DB_HOST,
        db_user: str = DB_USER,
        db_password: str = DB_PASSWORD,
        db_port: Optional[str] = None,
        db_url: Optional[str] = None,
        db_name: Optional[str] = None,
        secure: bool = False,
        driver: str = CLICKHOUSE_DRIVER,
        migrations_table: str = MIGRATIONS_TABLE,
        migrations_table_engine: Optional[str] = MIGRATIONS_TABLE_ENGINE,
        ca_cert: Optional[str] = None,
        cert: Optional[str] = None,
        key: Optional[str] = None,
        verify: Optional[bool] = None,
        connect_timeout: Optional[float] = None,
        query_timeout: Optional[float] = None,
        settings: Optional[Dict[str, Any]] = None,
        **kwargs,
    ):
        """Connection parameters of a ClickHouse server or cluster.

        ``ca_cert``, ``cert``, ``key``, ``verify``, ``connect_timeout``,
        ``query_timeout`` and ``settings`` work the same with both drivers and
        with ``db_url`` (see ``connection.TRANSPORT_PARAMETERS`` for the driver
        parameter each one becomes); ``None`` keeps the driver's default.
        ``settings`` are sent with every statement. Other ``kwargs`` are passed
        to ``clickhouse_driver.Client`` as is; where both name the same driver
        parameter, the explicit parameter wins.
        """
        self.db_url: Optional[str] = None
        self.default_db_name: Optional[str] = db_name
        self.secure: bool = secure
        self.driver: str = driver
        self.migrations_table: str = migrations_table
        self.migrations_table_engine: Optional[str] = migrations_table_engine
        self.connection_kwargs = kwargs
        self.transport = TransportOptions(
            ca_cert, cert, key, verify, connect_timeout, query_timeout, settings
        )
        self.transport.validate()
        self._parsed_url = None
        is_tls = secure

        if db_url:
            parsed = urlparse(normalize_db_url(db_url, driver, secure))
            path_db = parsed.path.lstrip("/")
            if path_db:
                self.default_db_name = path_db

            query = dict(parse_qsl(parsed.query))
            if secure and driver == CLICKHOUSE_DRIVER:
                query.setdefault("secure", "true")
            is_tls = parsed.scheme in ("clickhouses", "https") or (
                query.get("secure", "").lower() in ("1", "true", "yes", "on")
            )

            # Keep the base URL without a database in the path; connection()
            # re-adds the database as a proper path segment so it never lands
            # after the query string.
            self._parsed_url = parsed._replace(path="", query=urlencode(query))
            self.db_url = urlunparse(self._parsed_url)
            if driver == CLICKHOUSE_CONNECT:
                # Never log the URL itself: it may carry the password.
                logging.info(
                    "clickhouse-connect will use %s://%s:%s (HTTP interface)",
                    parsed.scheme,
                    parsed.hostname,
                    parsed.port or (8443 if parsed.scheme == "https" else 8123),
                )
        else:
            self.db_host = db_host
            self.db_port = db_port
            self.db_user = db_user
            self.db_password = db_password

        self._warn_about_tls(is_tls)

    def _warn_about_tls(self, is_tls: bool) -> None:
        if self.transport.verify is False:
            logging.warning(
                "TLS certificate verification is disabled (--no-verify): "
                "the identity of the server is not checked"
            )
        if self.transport.has_tls_files() and not is_tls:
            logging.warning(
                "--ca-cert/--cert/--key have no effect on a plain connection; "
                "use --secure or a clickhouses:// or https:// db_url"
            )

    def _resolved_port(self):
        if self.db_port is not None:
            return self.db_port
        return DEFAULT_PORT[self.driver]

    def connection(self, db_name: Optional[str] = None) -> Connection:
        db_name = db_name if db_name is not None else self.default_db_name

        if self.driver == CLICKHOUSE_CONNECT:
            return ClickhouseConnectConnection(self._connect_client(db_name))

        if self._parsed_url is not None:
            parsed = self._parsed_url
            if db_name:
                parsed = parsed._replace(path="/" + db_name)
            host, kwargs = parse_url(urlunparse(parsed))
        else:
            host = self.db_host
            kwargs = {
                "port": self._resolved_port(),
                "user": self.db_user,
                "password": self.db_password,
                "database": db_name,
                "secure": self.secure,
            }
        # URL query < **kwargs < explicit transport options; settings merge.
        kwargs.update(self.connection_kwargs)
        transport = transport_kwargs(self.transport, CLICKHOUSE_DRIVER)
        settings = {**kwargs.get("settings", {}), **transport.pop("settings", {})}
        kwargs.update(transport)
        if settings:
            kwargs["settings"] = settings
        if self.transport.settings:
            # Fail on a misspelled setting like HTTP does, instead of the
            # server silently ignoring it.
            kwargs.setdefault("settings_is_important", True)
        return ClickhouseDriverConnection(Client(host, **kwargs))

    def _connect_client(self, db_name: Optional[str]):
        clickhouse_connect = import_clickhouse_connect()
        transport = transport_kwargs(self.transport, CLICKHOUSE_CONNECT)
        if self._parsed_url is not None:
            # get_client lets DSN query parameters override its keyword
            # arguments, so the explicit options are removed from the DSN.
            query = [
                (name, value)
                for name, value in parse_qsl(self._parsed_url.query)
                if name not in transport
            ]
            # The scheme is passed as ``interface`` because get_client
            # ignores the DSN scheme; user, password, host, port and
            # query settings come from the DSN itself.
            return clickhouse_connect.get_client(
                dsn=urlunparse(self._parsed_url._replace(query=urlencode(query))),
                interface=self._parsed_url.scheme,
                database=db_name or None,
                **transport,
            )
        return clickhouse_connect.get_client(
            host=self.db_host,
            port=int(self._resolved_port()),
            username=self.db_user,
            password=self.db_password,
            database=db_name or None,
            secure=self.secure,
            **transport,
        )

    def _migrator(
        self,
        conn: Connection,
        dryrun: bool = False,
        migration_log_format: str = "full",
    ) -> Migrator:
        return Migrator(
            conn,
            dryrun,
            migration_log_format=migration_log_format,
            migrations_table=self.migrations_table,
            migrations_table_engine=self.migrations_table_engine,
        )

    def _is_initialized(self, db_name: Optional[str]) -> bool:
        """Whether the bookkeeping table already exists.

        The table may live in another database than the migrated one, so the
        probe respects the database part of a "db.table" value.
        """
        table_db, table_name = split_table_reference(self.migrations_table)
        if table_db is None:
            table_db = db_name

        with self.connection("") as conn:
            return bool(
                conn.query(
                    "SELECT count() AS n FROM system.tables "
                    f"WHERE database = {quote_string(table_db)} "
                    f"AND name = {quote_string(table_name)}"
                )[0]["n"]
            )

    def create_db(
        self, db_name: Optional[str] = None, cluster_name: Optional[str] = None
    ):
        db_name = db_name if db_name is not None else self.default_db_name

        with self.connection("") as conn:
            if cluster_name is None:
                conn.command(
                    f"CREATE DATABASE IF NOT EXISTS {quote_identifier(db_name)}"
                )
            else:
                conn.command(
                    f"CREATE DATABASE IF NOT EXISTS {quote_identifier(db_name)} "
                    f"ON CLUSTER {quote_identifier(cluster_name)}"
                )

    def init_schema(
        self, db_name: Optional[str] = None, cluster_name: Optional[str] = None
    ):
        db_name = db_name if db_name is not None else self.default_db_name

        with self.connection(db_name) as conn:
            migrator = self._migrator(conn)
            migrator.init_schema(cluster_name)

    def show_tables(self, db_name):
        db_name = db_name if db_name is not None else self.default_db_name

        with self.connection(db_name) as conn:
            return [row["name"] for row in conn.query("SHOW TABLES")]

    def _excluded_from_dump(self, db_name: str) -> Set[str]:
        """Bookkeeping tables of this tool that a schema dump must not contain."""
        table_db, table_name = split_table_reference(self.migrations_table)
        if table_db not in (None, db_name):
            return {LOCK_TABLE}
        return {table_name, LOCK_TABLE, f"{table_name}_lock"}

    def _dump_candidates(
        self, known: Set[str], db_name: str, include_migrations_table: bool
    ) -> Set[str]:
        excluded = (
            set() if include_migrations_table else self._excluded_from_dump(db_name)
        )
        return {
            name
            for name in known
            if not name.startswith(INNER_TABLE_PREFIXES) and name not in excluded
        }

    def dump(
        self,
        db_name: Optional[str] = None,
        tables: Optional[List[str]] = None,
        keep_replicated_paths: bool = False,
        include_migrations_table: bool = False,
    ) -> str:
        """Return the definition of the database objects as portable SQL.

        Tables, views, materialized views and dictionaries, ordered so that
        every object comes after the ones it reads from, one ``;`` terminated
        statement each. Strictly read-only: nothing is created. ``tables``
        limits the dump to those objects (a warning is logged for a listed
        object that depends on an unlisted one). See ``schema_dump`` for the
        normalisation rules.
        """
        db_name = db_name if db_name is not None else self.default_db_name
        if not db_name:
            raise MigrationException("A database name is required to dump the schema.")

        with self.connection("") as conn:
            if not conn.query(
                f"SELECT 1 AS n FROM system.databases WHERE name = {quote_string(db_name)}"
            ):
                raise MigrationException(f"Database {db_name!r} does not exist.")

            rows = conn.query(
                "SELECT * FROM system.tables "
                f"WHERE database = {quote_string(db_name)} AND NOT is_temporary "
                "ORDER BY name"
            )
            known = {row["name"] for row in rows}
            names = self._dump_candidates(known, db_name, include_migrations_table)
            dependencies = server_dependencies(rows, db_name, names)
            selected = self._select_dump_objects(names, tables, db_name)
            statements = {}
            for name in selected:
                normalized = normalize_statement(
                    self._show_create(conn, db_name, name),
                    db_name,
                    known,
                    keep_replicated_paths,
                )
                statements[name] = normalized.text
                dependencies[name] |= normalized.references

        self._warn_about_unlisted(selected, dependencies, names)
        order = sort_by_dependency(
            {name: dependencies[name] - {name} for name in selected}
        )
        return render_dump([statements[name] for name in order])

    def diff_plan(self, schema_sql: str, db_name: Optional[str] = None) -> SchemaDiff:
        """Compare ``db_name`` with the schema file text ``schema_sql``.

        The file (``dump`` output or an equivalent: CREATE statements with
        database-less names) is replayed into a throwaway scratch database,
        then both databases are read back from the system tables and compared.
        The scratch database is always dropped, also on errors and Ctrl-C.
        Nothing in ``db_name`` is ever changed. Needs the CREATE DATABASE /
        DROP DATABASE privileges for the scratch database.
        """
        db_name = db_name if db_name is not None else self.default_db_name
        if not db_name:
            raise MigrationException("A database name is required to diff the schema.")

        prepared = prepare_target(schema_sql)
        excluded = self._excluded_from_dump(db_name)
        with self.connection("") as conn:
            if not conn.query(
                f"SELECT 1 AS n FROM system.databases WHERE name = {quote_string(db_name)}"
            ):
                raise MigrationException(f"Database {db_name!r} does not exist.")
            live, live_order = self._introspect(conn, db_name, excluded)

        scratch = f"_chm_diff_{uuid.uuid4().hex}"
        try:
            with self.connection("") as conn:
                conn.command(
                    f"CREATE DATABASE {quote_identifier(scratch)} ENGINE = Atomic"
                )
            self._replay_target(scratch, prepared)
            with self.connection("") as conn:
                target, target_order = self._introspect(conn, scratch, excluded)
        finally:
            self._drop_scratch(scratch)

        prefixes = {statement.name: statement.engine_prefix for statement in prepared}
        target = {
            name: obj._replace(engine_prefix=prefixes.get(name, obj.engine_prefix))
            for name, obj in target.items()
        }
        return diff_schemas(live, target, live_order, target_order)

    def diff(
        self,
        schema_sql: str,
        db_name: Optional[str] = None,
        allow_destructive: bool = False,
    ) -> str:
        """The migration SQL that turns ``db_name`` into ``schema_sql`` ("" if equal).

        See ``diff_plan``; refused changes are listed in the header comment
        only, destructive statements are commented out unless
        ``allow_destructive``. Write it with ``schema_diff.write_diff_migration``.
        """
        return self.diff_plan(schema_sql, db_name).render(allow_destructive)

    def _replay_target(self, scratch: str, prepared: List[TargetStatement]) -> None:
        with self.connection(scratch) as conn:
            for number, statement in enumerate(prepared, start=1):
                try:
                    conn.command(statement.sql)
                except Exception as exc:  # pylint: disable=broad-exception-caught
                    raise MigrationException(
                        f"The schema file does not apply: statement {number} "
                        f"({statement.kind} {statement.name}) failed: "
                        f"{_short_error(exc)}"
                    ) from exc

    def _drop_scratch(self, scratch: str) -> None:
        # A fresh connection: the one that failed (or was interrupted) may be
        # unusable. A failure here must not hide the original error.
        try:
            with self.connection("") as conn:
                conn.command(
                    f"DROP DATABASE IF EXISTS {quote_identifier(scratch)} SYNC"
                )
        except Exception as exc:  # pylint: disable=broad-exception-caught
            logging.error(
                "Could not drop the scratch database %s, drop it by hand: %s",
                scratch,
                exc,
            )

    @staticmethod
    def _rows_by_table(
        conn: Connection, query: str, names: Set[str]
    ) -> Dict[str, List[Dict]]:
        grouped: Dict[str, List[Dict]] = {name: [] for name in names}
        for row in conn.query(query):
            grouped.get(row["table"], []).append(row)
        return grouped

    def _introspect(
        self, conn: Connection, db_name: str, excluded: Set[str]
    ) -> Tuple[Dict[str, DbObject], List[str]]:
        """The models of the objects of ``db_name`` and their dependency order."""
        where = f"WHERE database = {quote_string(db_name)}"
        rows = conn.query(
            f"SELECT * FROM system.tables {where} AND NOT is_temporary ORDER BY name"
        )
        known = {row["name"] for row in rows}
        names = {
            name
            for name in known
            if not name.startswith(INNER_TABLE_PREFIXES) and name not in excluded
        }
        columns = self._rows_by_table(
            conn,
            "SELECT table, name, position, type, default_kind, default_expression, "
            f"compression_codec, comment FROM system.columns {where}",
            names,
        )
        indices = self._rows_by_table(
            conn,
            "SELECT table, name, expr, type_full, granularity "
            f"FROM system.data_skipping_indices {where}",
            names,
        )

        dependencies = server_dependencies(rows, db_name, names)
        objects: Dict[str, DbObject] = {}
        for row in (row for row in rows if row["name"] in names):
            objects[row["name"]] = build_object(
                row,
                self._show_create(conn, db_name, row["name"]),
                columns[row["name"]],
                indices[row["name"]],
                db_name,
                known,
            )
            dependencies[row["name"]] |= objects[row["name"]].references
        order = sort_by_dependency(
            {name: deps - {name} for name, deps in dependencies.items()}
        )
        return objects, order

    @staticmethod
    def _show_create(conn: Connection, db_name: str, name: str) -> str:
        # Tables, views and dictionaries alike; the single column is named
        # "statement", but take the first one to not depend on it.
        rows = conn.query(f"SHOW CREATE TABLE {format_table_reference(db_name, name)}")
        return str(next(iter(rows[0].values())))

    @staticmethod
    def _warn_about_unlisted(selected, dependencies, names) -> None:
        for name in selected:
            missing = sorted((dependencies[name] & names) - set(selected))
            if missing:
                logging.warning(
                    "%s depends on %s, which is not part of the dump",
                    name,
                    ", ".join(missing),
                )

    @staticmethod
    def _select_dump_objects(
        names: Set[str], tables: Optional[List[str]], db_name: str
    ) -> List[str]:
        if not tables:
            return sorted(names)

        unknown = sorted(set(tables) - names)
        if unknown:
            raise MigrationException(
                f"Not found in database {db_name!r} (or excluded from the dump): "
                + ", ".join(unknown)
            )
        return sorted(set(tables))

    def migrate(  # pylint: disable=too-many-locals
        self,
        db_name: Optional[str],
        migration_path: Union[Path, str],
        cluster_name: Optional[str] = None,
        create_db_if_no_exists: bool = True,
        multi_statement: bool = True,
        dryrun: bool = False,
        explicit_migrations: Optional[List[str]] = None,
        fake: bool = False,
        migration_log_format: str = "full",
        to_version: Optional[int] = None,
        lock: bool = LOCK,
        lock_timeout: int = LOCK_TIMEOUT,
        lock_ttl: int = LOCK_TTL,
        variables: Optional[Dict[str, str]] = None,
        substitute_env: bool = False,
    ):
        """Apply the pending migrations of ``migration_path``.

        ``variables`` and/or ``substitute_env`` enable ``${NAME}`` substitution
        in the migration files (see resolve_variables); without them the files
        run byte for byte.
        """
        db_name = db_name if db_name is not None else self.default_db_name

        if to_version is not None and explicit_migrations:
            raise MigrationException(
                "to_version and explicit_migrations are mutually exclusive."
            )

        storage = MigrationStorage(migration_path)
        migrations = storage.migrations()
        filenames = storage.migration_filenames()
        selected_versions = None
        if explicit_migrations:
            selected_versions = {
                v
                for v, name in filenames.items()
                if matches_migration(name, explicit_migrations)
            }

        return self.apply_migrations(
            db_name,
            migrations,
            cluster_name=cluster_name,
            create_db_if_no_exists=create_db_if_no_exists,
            multi_statement=multi_statement,
            dryrun=dryrun,
            fake=fake,
            migration_log_format=migration_log_format,
            to_version=to_version,
            lock=lock,
            lock_timeout=lock_timeout,
            lock_ttl=lock_ttl,
            variables=variables,
            substitute_env=substitute_env,
            migration_files=filenames,
            selected_versions=selected_versions,
        )

    def status(
        self,
        db_name: Optional[str],
        migration_path: Union[Path, str],
        explicit_migrations: Optional[List[str]] = None,
    ) -> List[StatusRow]:
        db_name = db_name if db_name is not None else self.default_db_name

        storage = MigrationStorage(migration_path)
        incoming = storage.migrations(explicit_migrations)
        down_versions = set(storage.down_scripts())

        # Read-only: never create the database or the schema table. If the
        # schema table is missing, nothing has been applied yet.
        if not self._is_initialized(db_name):
            return [
                StatusRow(
                    m.version,
                    STATUS_PENDING,
                    m.md5,
                    None,
                    m.version in down_versions,
                )
                for m in incoming
            ]

        with self.connection(db_name) as conn:
            return self._migrator(conn).migration_status(incoming, down_versions)

    def rollback(  # pylint: disable=too-many-locals
        self,
        db_name: Optional[str],
        migration_path: Union[Path, str],
        steps: int = 1,
        to_version: Optional[int] = None,
        dryrun: bool = False,
        multi_statement: bool = True,
        lock: bool = LOCK,
        lock_timeout: int = LOCK_TIMEOUT,
        lock_ttl: int = LOCK_TTL,
        variables: Optional[Dict[str, str]] = None,
        substitute_env: bool = False,
    ) -> List[int]:
        db_name = db_name if db_name is not None else self.default_db_name

        storage = MigrationStorage(migration_path)
        down_scripts = storage.down_scripts()
        resolved = resolve_variables(variables, substitute_env)

        # Read-only pre-check: if the schema table is missing, nothing has been
        # applied yet, so there is nothing to roll back.
        if not self._is_initialized(db_name):
            return []

        # A dry run changes nothing, so it never blocks a real run.
        with self.migration_lock(
            db_name,
            lock=lock,
            lock_timeout=lock_timeout,
            lock_ttl=lock_ttl,
            enabled=not dryrun,
        ):
            with self.connection(db_name) as conn:
                migrator = self._migrator(conn, dryrun)
                return migrator.rollback_migration(
                    down_scripts,
                    steps=steps,
                    to_version=to_version,
                    multi_statement=multi_statement,
                    variables=resolved,
                    sources=storage.down_filenames(),
                )

    def baseline(
        self,
        db_name: Optional[str],
        migration_path: Union[Path, str],
        to_version: int,
        cluster_name: Optional[str] = None,
        create_db_if_no_exists: bool = True,
        dryrun: bool = False,
        lock: bool = LOCK,
        lock_timeout: int = LOCK_TIMEOUT,
        lock_ttl: int = LOCK_TTL,
    ) -> List[StatusRow]:
        """Adopt an existing database: record migrations up to ``to_version``.

        Every local migration with a version <= ``to_version`` is recorded as
        applied (md5 and script, like ``fake``) without executing anything.
        Refused unless the bookkeeping table is absent or empty. With
        ``dryrun`` nothing at all is created or written. Returns the status
        the database has (with ``dryrun``: would have) afterwards.
        """
        db_name = db_name if db_name is not None else self.default_db_name

        storage = MigrationStorage(migration_path)
        migrations = storage.migrations()
        down_versions = set(storage.down_scripts())
        # Validate the target before touching the server at all.
        Migrator.baseline_migrations(migrations, to_version)

        if dryrun:
            return self._baseline_dry_run(
                db_name, migrations, to_version, down_versions
            )

        if create_db_if_no_exists:
            self.create_db(db_name, cluster_name)

        with self.migration_lock(
            db_name, lock=lock, lock_timeout=lock_timeout, lock_ttl=lock_ttl
        ):
            with self.connection(db_name) as conn:
                migrator = self._migrator(conn)
                migrator.init_schema(cluster_name)
                migrator.baseline(migrations, to_version)
                return migrator.migration_status(migrations, down_versions)

    def _baseline_dry_run(
        self,
        db_name: Optional[str],
        migrations: List[Migration],
        to_version: int,
        down_versions: Set[int],
    ) -> List[StatusRow]:
        # Read-only: the history check only runs if the table already exists.
        if self._is_initialized(db_name):
            with self.connection(db_name) as conn:
                selected = self._migrator(conn, dryrun=True).baseline(
                    migrations, to_version
                )
        else:
            selected = Migrator.baseline_migrations(migrations, to_version)
            logging.info(
                "Dry run mode, would record migrations %s as applied",
                ", ".join(str(m.version) for m in selected),
            )

        recorded = {m.version for m in selected}
        return [
            StatusRow(
                m.version,
                STATUS_APPLIED if m.version in recorded else STATUS_PENDING,
                m.md5,
                None,
                m.version in down_versions,
            )
            for m in migrations
        ]

    def repair(
        self,
        db_name: Optional[str],
        migration_path: Union[Path, str],
        versions: Optional[List[int]] = None,
        write: bool = False,
        prune: bool = False,
        lock: bool = LOCK,
        lock_timeout: int = LOCK_TIMEOUT,
        lock_ttl: int = LOCK_TTL,
    ) -> List[StatusRow]:
        """Report, or with ``write`` fix, applied migrations out of sync.

        See ``Migrator.repair``. Without ``write`` it is read-only and never
        creates anything; the lock is only taken with ``write``.
        """
        db_name = db_name if db_name is not None else self.default_db_name
        if prune and not write:
            raise MigrationException("prune only works together with write.")

        storage = MigrationStorage(migration_path)
        incoming = storage.migrations()
        down_versions = set(storage.down_scripts())

        # Without a bookkeeping table nothing is applied, so nothing can be
        # out of sync (but a requested version is still validated).
        if not self._is_initialized(db_name):
            return Migrator.select_repair_rows(
                [StatusRow(m.version, STATUS_PENDING, m.md5, None) for m in incoming],
                versions,
            )

        with self.migration_lock(
            db_name,
            lock=lock,
            lock_timeout=lock_timeout,
            lock_ttl=lock_ttl,
            enabled=write,
        ):
            with self.connection(db_name) as conn:
                return self._migrator(conn).repair(
                    incoming,
                    versions=versions,
                    write=write,
                    prune=prune,
                    down_versions=down_versions,
                )

    def apply_migrations(  # pylint: disable=too-many-locals
        self,
        db_name: str,
        migrations: List[Migration],
        dryrun: bool = False,
        cluster_name: Optional[str] = None,
        create_db_if_no_exists: bool = True,
        multi_statement: bool = True,
        fake: bool = False,
        migration_log_format: str = "full",
        to_version: Optional[int] = None,
        lock: bool = LOCK,
        lock_timeout: int = LOCK_TIMEOUT,
        lock_ttl: int = LOCK_TTL,
        variables: Optional[Dict[str, str]] = None,
        substitute_env: bool = False,
        migration_files: Optional[Dict[int, str]] = None,
        selected_versions: Optional[Set[int]] = None,
    ) -> List[Migration]:
        # migration_files (version -> file name) only names files in errors.
        resolved = resolve_variables(variables, substitute_env)

        if dryrun and fake:
            return self._migrator(None, dryrun, migration_log_format).apply_migration(
                migrations,
                multi_statement,
                fake=True,
                to_version=to_version,
                selected_versions=selected_versions,
            )

        if create_db_if_no_exists:
            if cluster_name is None:
                self.create_db(db_name)
            else:
                self.create_db(db_name, cluster_name)

        # A dry run executes nothing, so it never blocks a real run.
        with self.migration_lock(
            db_name,
            lock=lock,
            lock_timeout=lock_timeout,
            lock_ttl=lock_ttl,
            enabled=not dryrun,
        ):
            with self.connection(db_name) as conn:
                migrator = self._migrator(
                    conn, dryrun, migration_log_format=migration_log_format
                )
                migrator.init_schema(cluster_name)
                return migrator.apply_migration(
                    migrations,
                    multi_statement,
                    fake=fake,
                    to_version=to_version,
                    variables=resolved,
                    sources=migration_files,
                    selected_versions=selected_versions,
                )

    def _lock(
        self,
        conn: Connection,
        db_name: Optional[str],
        lock_timeout: int = LOCK_TIMEOUT,
        lock_ttl: int = LOCK_TTL,
    ) -> KeeperMapLock:
        return KeeperMapLock(
            conn,
            db_name,
            migrations_table=self.migrations_table,
            timeout=lock_timeout,
            ttl=lock_ttl,
        )

    @contextmanager
    def migration_lock(
        self,
        db_name: Optional[str] = None,
        lock: bool = LOCK,
        lock_timeout: int = LOCK_TIMEOUT,
        lock_ttl: int = LOCK_TTL,
        enabled: bool = True,
        heartbeat_interval: Optional[float] = None,
    ):
        """Hold the migration lock of ``db_name`` for the duration of the block.

        Locking is opt-in: without ``lock`` nothing lock-related touches the
        database at all, and the run behaves exactly as it did before the lock
        existed. With it, the lock uses its own connection so releasing it does
        not depend on the state of the connection that ran the migrations, and
        a heartbeat thread keeps it fresh over a third connection (the default
        interval is ``lock_ttl / 3``, at least 1s).
        """
        db_name = db_name if db_name is not None else self.default_db_name

        if not enabled or not lock:
            yield None
            return

        with (
            self.connection(db_name) as lock_conn,
            # The heartbeat refreshes the lock from its own thread: a client
            # must not be shared between threads.
            self.connection(db_name) as heartbeat_conn,
        ):
            migration_lock = self._lock(lock_conn, db_name, lock_timeout, lock_ttl)
            heartbeat = LockHeartbeat(
                migration_lock.bound_to(heartbeat_conn), heartbeat_interval
            )
            migration_lock.acquire()
            try:
                heartbeat.start()
                yield migration_lock
            finally:
                # Also covers a failing migration and KeyboardInterrupt: a
                # lock we never took is never released, and only our own
                # row goes. The heartbeat stops first so it cannot refresh
                # a released lock, and a failure to stop it never prevents
                # the release.
                try:
                    heartbeat.stop()
                except Exception as exc:  # pylint: disable=broad-exception-caught
                    logging.warning(
                        "Failed to stop the migration lock heartbeat: %s", exc
                    )
                migration_lock.release()

    def force_unlock(self, db_name: Optional[str] = None) -> Optional[LockHolder]:
        """Force-release the migration lock of a database ("unlock")."""
        db_name = db_name if db_name is not None else self.default_db_name

        with self.connection(db_name) as conn:
            return self._lock(conn, db_name).force_release()
