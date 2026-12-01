import { Data, Effect } from "effect";
import type { SqlClient } from "effect/sql/SqlClient";
import type { SourceAssumption } from "./planner.js";

export class CatalogError extends Data.TaggedError("CatalogError")<{
  readonly source: string;
  readonly path: readonly string[];
  readonly message: string;
}> {}

interface CatalogColumn {
  readonly name: string;
  readonly type: string | null;
  readonly required: boolean;
  readonly defaultCollation?: boolean;
  readonly constraintId: string | null;
}

// Checking the relation by schema and name also avoids relying on search_path.
const postgresColumns = `
  SELECT a.attname AS name, CASE WHEN t.typnamespace = 'pg_catalog'::pg_catalog.regnamespace
              THEN t.typname END AS type,
         a.attnotnull AND NOT EXISTS (
           SELECT 1 FROM pg_catalog.pg_constraint nn
           WHERE nn.conrelid = c.oid AND nn.contype = 'n'
             AND a.attnum = ANY(nn.conkey) AND NOT nn.convalidated
         ) AS required,
         a.attcollation = 'pg_catalog."default"'::pg_catalog.regcollation AS "defaultCollation",
         k.oid::text AS "constraintId"
  FROM pg_catalog.pg_class c
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
  JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid
  JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
  LEFT JOIN pg_catalog.pg_constraint k ON k.conrelid = c.oid
    AND a.attnum = ANY(k.conkey)
    AND k.contype IN ('p', 'u') AND k.convalidated AND NOT k.condeferrable
    AND (c.relkind = 'p' OR NOT EXISTS (
      SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhparent = c.oid
    ))
  WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind IN ('r', 'p')
    AND a.attnum > 0 AND NOT a.attisdropped
`;

const duckdbColumns = `
  SELECT c.column_name AS name,
         CASE c.data_type
           WHEN 'INTEGER' THEN 'int4' WHEN 'BIGINT' THEN 'int8'
           WHEN 'BOOLEAN' THEN 'bool' WHEN 'VARCHAR' THEN 'text'
           ELSE CASE WHEN c.data_type LIKE 'DECIMAL(%' THEN 'numeric' END
         END AS type,
         NOT c.is_nullable AS required, k.constraint_index::VARCHAR AS "constraintId"
  FROM system.main.duckdb_tables() t
  JOIN system.main.duckdb_columns() c USING (database_oid, schema_oid, table_oid)
  LEFT JOIN system.main.duckdb_constraints() k
    ON k.database_oid = t.database_oid AND k.schema_oid = t.schema_oid
    AND k.table_oid = t.table_oid AND k.constraint_type IN ('PRIMARY KEY', 'UNIQUE')
    AND system.main.list_contains(k.constraint_column_indexes, c.column_index - 1)
  WHERE t.database_name = system.main.current_database()
    AND t.schema_name = $1 AND t.table_name = $2 AND NOT t.internal
`;

const catalogQueries = {
  postgres: {
    endpoint: `SELECT pg_catalog.current_database() AS name,
                      pg_catalog.current_setting('transaction_read_only') AS "readOnly"`,
    columns: postgresColumns,
  },
  duckdb: {
    endpoint: `SELECT database_name AS name, CASE WHEN readonly THEN 'on' ELSE 'off' END AS "readOnly",
                      system.main.current_setting('default_collation') AS collation
               FROM system.main.duckdb_databases()
               WHERE database_name = system.main.current_database() AND type = 'duckdb' AND NOT internal`,
    columns: duckdbColumns,
  },
};

function mismatch(source: SourceAssumption, message: string) {
  return new CatalogError({
    source: `${source.domain}/${source.table.join(".")}`,
    path: source.path,
    message,
  });
}

function checkColumns(
  source: SourceAssumption,
  columns: readonly CatalogColumn[],
) {
  if (!columns.length)
    return mismatch(source, "Table or supported columns missing");
  const byName = new Map(columns.map((column) => [column.name, column]));
  for (const [name, field] of Object.entries(source.fields)) {
    const column = byName.get(name);
    const type = field.sqlType === "boolean" ? "bool" : field.sqlType;
    if (type === "text" && column?.defaultCollation === false) {
      return mismatch(
        source,
        `Text column ${name} must use the database default collation for fixture-compatible comparisons and ordering`,
      );
    }
    if (column?.type !== type || (!field.nullable && !column.required)) {
      return mismatch(
        source,
        `Column ${name} must be ${field.sqlType}${field.nullable ? "" : " NOT NULL"}`,
      );
    }
  }

  const unique = new Map<string, CatalogColumn[]>();
  for (const column of columns) {
    if (column.constraintId === null) continue;
    const key = unique.get(column.constraintId) ?? [];
    key.push(column);
    unique.set(column.constraintId, key);
  }
  for (const declared of source.keys) {
    const witnessed = Array.from(unique.values()).some((key) =>
      key.every((column) => column.required && declared.includes(column.name)),
    );
    if (!witnessed)
      return mismatch(
        source,
        `Missing non-null unique key (${declared.join(", ")})`,
      );
  }
}

export const validateCatalog = (
  client: SqlClient,
  database: string,
  sources: readonly SourceAssumption[],
  dialect: keyof typeof catalogQueries = "postgres",
) =>
  Effect.gen(function* () {
    const sql = client.withoutTransforms();
    const queries = catalogQueries[dialect];
    const [endpoint] = yield* sql.unsafe<{
      name: string;
      readOnly: string;
      collation?: string;
    }>(queries.endpoint);
    if (endpoint?.name !== database) {
      return yield* new CatalogError({
        source: database,
        path: [],
        message: `Expected database ${database}, connected to ${String(endpoint?.name)}`,
      });
    }
    if (
      endpoint.collation !== undefined &&
      !["", "binary", "c", "posix"].includes(endpoint.collation.toLowerCase())
    ) {
      return yield* new CatalogError({
        source: database,
        path: [],
        message:
          "DuckDB requires binary default collation for fixture key comparisons",
      });
    }
    const observations = new Map<string, readonly CatalogColumn[]>();
    for (const source of sources) {
      if (source.access === "write" && endpoint.readOnly !== "off") {
        return yield* mismatch(
          source,
          dialect === "postgres"
            ? "The connected PostgreSQL transaction is read-only"
            : "The connected DuckDB database is read-only",
        );
      }
      if (source.database !== database) {
        return yield* mismatch(
          source,
          `Source belongs to database ${source.database}, compute serves ${database}`,
        );
      }
      const name = JSON.stringify(source.table);
      let columns = observations.get(name);
      if (!columns) {
        columns = yield* sql.unsafe<CatalogColumn>(
          queries.columns,
          source.table,
        );
        observations.set(name, columns);
      }
      const error = checkColumns(source, columns);
      if (error) return yield* error;
    }
  });
