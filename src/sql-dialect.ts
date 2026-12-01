import { duckdbDecimalPrecision, duckdbDecimalScale } from "./numeric.js";
import type { AggregateCall, SqlType } from "./ir.js";
import {
  fail,
  postgresTypeName,
  type Dialect,
  type Path,
} from "./planner-contracts.js";

const dialectName = {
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

const sparkTypes = {
  text: "STRING",
  int4: "INT",
  int8: "BIGINT",
  numeric: "DECIMAL(38,18)",
  boolean: "BOOLEAN",
} satisfies Record<SqlType, string>;

const duckdbTypes = {
  text: "VARCHAR",
  int4: "INTEGER",
  int8: "BIGINT",
  numeric: `DECIMAL(${duckdbDecimalPrecision},${duckdbDecimalScale})`,
  boolean: "BOOLEAN",
} satisfies Record<SqlType, string>;

export function sparkTypeName(type: SqlType, path: Path = []): string {
  if (!Object.hasOwn(sparkTypes, type))
    fail("InvalidExpression", path, "Unknown Spark scalar type");
  return sparkTypes[type];
}

export function cast(
  dialect: Dialect,
  value: string,
  type: SqlType,
  path: Path,
): string {
  if (dialect === "postgres")
    return `${value}::${postgresTypeName(type, path)}`;
  if (dialect === "duckdb") {
    if (!Object.hasOwn(duckdbTypes, type))
      fail("InvalidExpression", path, "Unknown DuckDB scalar type");
    return `CAST(${value} AS ${duckdbTypes[type]})`;
  }
  return `CAST(${value} AS ${sparkTypeName(type, path)})`;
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
      const zero = `CAST(0 AS DECIMAL(${duckdbDecimalScale},${duckdbDecimalScale}))`;
      return `system.main.decimal_average(${argument} + ${zero})`;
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
