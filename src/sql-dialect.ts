import type { AggregateCall, SqlType } from "./ir.js";
import {
  fail,
  postgresTypeName,
  type Dialect,
  type Path,
} from "./planner-contracts.js";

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
      `Invalid ${dialect === "spark" ? "Spark" : "PostgreSQL"} identifier: ${JSON.stringify(name)}`,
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
  // Spark sums BIGINT into BIGINT and averages integral inputs as DOUBLE.
  if (type === "int8" && name === "sum")
    return `sum(CAST(${argument} AS DECIMAL(38,0)))`;
  if ((type === "int4" || type === "int8") && name === "avg")
    return `avg(CAST(${argument} AS DECIMAL(34,14)))`;
  return `${name}(${argument})`;
}
