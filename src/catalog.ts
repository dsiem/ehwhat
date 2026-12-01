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
  readonly defaultCollation: boolean;
  readonly constraintId: string | null;
}

// Checking the relation by schema and name also avoids relying on search_path.
const describeTable = `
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
    if (type === "text" && column && !column.defaultCollation) {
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
) =>
  Effect.gen(function* () {
    const sql = client.withoutTransforms();
    const [endpoint] = yield* sql.unsafe<{ name: string; readOnly: string }>(
      `SELECT pg_catalog.current_database() AS name,
            pg_catalog.current_setting('transaction_read_only') AS "readOnly"`,
    );
    if (endpoint?.name !== database) {
      return yield* new CatalogError({
        source: database,
        path: [],
        message: `Expected database ${database}, connected to ${String(endpoint?.name)}`,
      });
    }
    const observations = new Map<string, readonly CatalogColumn[]>();
    for (const source of sources) {
      if (source.access === "write" && endpoint.readOnly !== "off") {
        return yield* mismatch(
          source,
          "The connected PostgreSQL transaction is read-only",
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
        columns = yield* sql.unsafe<CatalogColumn>(describeTable, source.table);
        observations.set(name, columns);
      }
      const error = checkColumns(source, columns);
      if (error) return yield* error;
    }
  });
