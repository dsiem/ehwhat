import { fixedDecimals } from "./numeric.js";
import type { AggregateCall, SqlType } from "./ir.js";
import { fail, type Dialect, type Path } from "./planner-contracts.js";

export const dialectName = {
  spark: "Spark",
  duckdb: "DuckDB",
  postgres: "PostgreSQL",
} satisfies Record<Dialect, string>;

const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { ignoreBOM: true });

export function identifier(dialect: Dialect, name: string, path: Path): string {
  const utf8 = encoder.encode(name);
  if (
    name.length === 0 ||
    name.includes("\0") ||
    // Spark expands variables before parsing even a backtick-delimited name.
    (dialect === "spark" && name.includes("${")) ||
    (dialect === "postgres" && utf8.length > 63) ||
    decoder.decode(utf8) !== name
  ) {
    fail(
      "InvalidIdentifier",
      path,
      `Invalid ${dialectName[dialect]} identifier: ${JSON.stringify(name)}`,
    );
  }
  const quote = dialect === "spark" ? "`" : '"';
  return quote + name.replaceAll(quote, quote + quote) + quote;
}

const typeNames = {
  // PostgreSQL resolves these SQL type keywords to built-ins regardless of
  // search_path. The name text needs an explicit schema.
  postgres: {
    text: "pg_catalog.text",
    int4: "int",
    int8: "bigint",
    numeric: "numeric",
    boolean: "boolean",
  },
  duckdb: {
    text: "VARCHAR",
    int4: "INTEGER",
    int8: "BIGINT",
    numeric: fixedDecimals.duckdb.sqlType,
    boolean: "BOOLEAN",
  },
  spark: {
    text: "STRING",
    int4: "INT",
    int8: "BIGINT",
    numeric: fixedDecimals.spark.sqlType,
    boolean: "BOOLEAN",
  },
} satisfies Record<Dialect, Record<SqlType, string>>;

export function sqlTypeName(
  dialect: Dialect,
  type: SqlType,
  path: Path = [],
): string {
  const types = typeNames[dialect];
  if (!Object.hasOwn(types, type))
    fail(
      "InvalidExpression",
      path,
      `Unknown ${dialectName[dialect]} scalar type`,
    );
  return types[type];
}

export function cast(
  dialect: Dialect,
  value: string,
  type: SqlType,
  path: Path,
): string {
  const name = sqlTypeName(dialect, type, path);
  return dialect === "postgres"
    ? `${value}::${name}`
    : `CAST(${value} AS ${name})`;
}

export function marker(
  dialect: Dialect,
  index: number,
  type: SqlType,
  path: Path,
): string {
  if (dialect === "postgres" && index >= 65535) {
    fail(
      "InvalidExpression",
      path,
      "PostgreSQL supports at most 65535 bind parameters",
    );
  }
  return cast(
    dialect,
    dialect === "spark" ? `:${sparkParameterName(index)}` : `$${index + 1}`,
    type,
    path,
  );
}

export function sparkParameterName(index: number): string {
  return `p${index + 1}`;
}

const { scale } = fixedDecimals.duckdb;
export const duckdbDecimalZero = `CAST(0 AS DECIMAL(${scale},${scale}))`;

export function aggregateSql(
  dialect: Dialect,
  name: AggregateCall["name"],
  argument: string,
  type?: SqlType,
): string {
  if (dialect === "postgres") return `pg_catalog.${name}(${argument})`;
  if (dialect === "duckdb") {
    if (name === "avg") {
      // decimal_average keeps its input scale. Adding decimal zero widens
      // integer and low-scale inputs while preserving higher-scale decimals.
      return `system.main.decimal_average(${argument} + ${duckdbDecimalZero})`;
    }
    if (name === "sum" && type === "int8")
      return `CAST(system.main.sum(${argument}) AS DECIMAL(38,0))`;
    const aggregate = `system.main.${name}(${argument})`;
    return name === "sum" && type === "int4"
      ? `CAST(${aggregate} AS BIGINT)`
      : aggregate;
  }
  // Spark sums BIGINT into BIGINT and averages integral inputs as DOUBLE.
  if (type === "int8" && name === "sum")
    return `sum(CAST(${argument} AS DECIMAL(38,0)))`;
  if ((type === "int4" || type === "int8") && name === "avg")
    return `avg(CAST(${argument} AS DECIMAL(34,14)))`;
  return `${name}(${argument})`;
}

// DuckDB rounds when an INSERT coerces a wider DECIMAL.
export function exactDuckDBDecimal(value: string, typeWitness: string): string {
  const narrowed = `system.main.cast_to_type(${value}, ${typeWitness})`;
  return `CASE WHEN system.main.cast_to_type(${narrowed}, ${value}) IS DISTINCT FROM ${value} THEN system.main.error('Inexact decimal conversion') ELSE ${narrowed} END`;
}

// Addition infers a DECIMAL with the larger scale. Only the type of the
// sum is used, so even two maximum-width values can share a representation.
export function alignDuckDBDecimal(value: string, other: string): string {
  return `system.main.cast_to_type(${value}, ${value} + ${other})`;
}
