import type { Column, ScalarOperator, SqlType } from "./ir.js";
import { duckdbDecimalScale } from "./numeric.js";
import type { Dialect } from "./planner-contracts.js";
import { alignDuckDBDecimal } from "./sql-dialect.js";
import * as Scalar from "./scalar.js";

type Operator = ScalarOperator | "eq";
type Storage = Pick<Column, "sqlType" | "representation" | "nullable">;
type Family = "boolean" | "comparison" | "text" | "numeric";
interface Policy {
  readonly family: Family;
  readonly min: number;
  readonly max: number;
  readonly render: (
    values: readonly string[],
    dialect: Dialect,
    resultType: SqlType,
  ) => string;
}
type BinarySymbol =
  | "="
  | "<>"
  | "<"
  | "<="
  | ">"
  | ">="
  | "~~"
  | "+"
  | "-"
  | "*"
  | "/"
  | "%";
function binary(
  family: "comparison" | "numeric" | "text",
  symbol: BinarySymbol,
): Policy {
  return {
    family,
    min: 2,
    max: 2,
    render: ([left = "", right = ""], dialect, resultType) => {
      if (dialect === "postgres")
        return `(${left} OPERATOR(pg_catalog.${symbol}) ${right})`;
      if (dialect === "duckdb") {
        if (symbol === "~~") return `(${left} LIKE ${right} ESCAPE '\\')`;
        // DuckDB falls back to DOUBLE for some mixed-width DECIMAL remainders.
        if (symbol === "%" && resultType === "numeric") {
          return `(${alignDuckDBDecimal(left, right)} % ${alignDuckDBDecimal(right, left)})`;
        }
        if (symbol === "/" && resultType === "numeric") {
          // decimal_division needs room for the denominator's scale plus
          // the result scale, including when a SUM exposes 38-digit storage.
          const zero = `CAST(0 AS DECIMAL(${duckdbDecimalScale},${duckdbDecimalScale}))`;
          const numerator = `${left} + (${right} * ${zero})`;
          return `system.main.decimal_division(${numerator}, ${right}, ${duckdbDecimalScale})`;
        }
        if (symbol === "/") return `(${left} // ${right})`;
      }
      if (symbol === "/" && (resultType === "int4" || resultType === "int8")) {
        const quotient = `(${left} DIV ${right})`;
        return resultType === "int4" ? `CAST(${quotient} AS INT)` : quotient;
      }
      return `(${left} ${symbol === "~~" ? "LIKE" : symbol} ${right})`;
    },
  };
}
function logical(keyword: "AND" | "OR"): Policy {
  return {
    family: "boolean",
    min: 2,
    max: Infinity,
    render: (values) => `(${values.join(` ${keyword} `)})`,
  };
}
const policies = {
  and: logical("AND"),
  or: logical("OR"),
  not: {
    family: "boolean",
    min: 1,
    max: 1,
    render: ([value]) => `(NOT ${value})`,
  },
  eq: binary("comparison", "="),
  ne: binary("comparison", "<>"),
  lt: binary("comparison", "<"),
  lte: binary("comparison", "<="),
  gt: binary("comparison", ">"),
  gte: binary("comparison", ">="),
  between: {
    family: "comparison",
    min: 3,
    max: 3,
    render: ([value, lower, upper], dialect) =>
      dialect !== "postgres"
        ? `(${value} BETWEEN ${lower} AND ${upper})`
        : `((${value} OPERATOR(pg_catalog.>=) ${lower}) AND (${value} OPERATOR(pg_catalog.<=) ${upper}))`,
  },
  inList: {
    family: "comparison",
    min: 1,
    max: Infinity,
    render: (values, dialect) => {
      if (values.length === 1) return `(${values[0]} IS NULL AND FALSE)`;
      const choices = values.slice(1).join(", ");
      return dialect !== "postgres"
        ? `(${values[0]} IN (${choices}))`
        : `(${values[0]} OPERATOR(pg_catalog.=) ANY(ARRAY[${choices}]))`;
    },
  },
  like: binary("text", "~~"),
  add: binary("numeric", "+"),
  subtract: binary("numeric", "-"),
  multiply: binary("numeric", "*"),
  divide: binary("numeric", "/"),
  mod: binary("numeric", "%"),
} satisfies Record<Operator, Policy>;

const numericColumns = {
  int4: Scalar.int4,
  int8: Scalar.int8,
  numeric: Scalar.numeric,
};
const nullableColumns = {
  boolean: Scalar.nullable(Scalar.bool),
  int4: Scalar.nullable(Scalar.int4),
  int8: Scalar.nullable(Scalar.int8),
  numeric: Scalar.nullable(Scalar.numeric),
};
export type BooleanResult<C extends Column> = true extends C["nullable"]
  ? typeof nullableColumns.boolean
  : typeof Scalar.bool;
export type NumericType = keyof typeof numericColumns;
type Promoted<
  A extends NumericType,
  B extends NumericType,
> = A extends "numeric"
  ? "numeric"
  : B extends "numeric"
    ? "numeric"
    : A extends "int8"
      ? "int8"
      : B extends "int8"
        ? "int8"
        : "int4";
type NumericStorage = Storage & { readonly sqlType: NumericType };
export type NumericResult<
  A extends NumericStorage,
  B extends NumericStorage,
> = true extends A["nullable"] | B["nullable"]
  ? (typeof nullableColumns)[Promoted<A["sqlType"], B["sqlType"]>]
  : (typeof numericColumns)[Promoted<A["sqlType"], B["sqlType"]>];

export function isCanonicalNumeric(column: Storage): column is NumericStorage {
  return (
    column.sqlType === column.representation &&
    Object.hasOwn(numericColumns, column.sqlType)
  );
}

export const sumColumns = {
  int4: nullableColumns.int8,
  int8: nullableColumns.numeric,
  numeric: nullableColumns.numeric,
} satisfies Record<NumericType, Column>;

export const averageColumn = nullableColumns.numeric;

export function operatorIssue(
  operator: Operator,
  operands: readonly Storage[],
): string | undefined {
  if (!Object.hasOwn(policies, operator)) return "Unknown scalar operator";
  const policy = policies[operator];
  if (operands.length < policy.min || operands.length > policy.max)
    return `${operator} received an invalid number of operands`;
  const first = operands[0];
  if (!first) return `${operator} requires an operand`;
  switch (policy.family) {
    case "boolean":
      return operands.every(
        (c) => c.sqlType === "boolean" && c.representation === "boolean",
      )
        ? undefined
        : `${operator} requires the SQL boolean representation`;
    case "text":
      return operands.every(
        (c) => c.sqlType === "text" && c.representation === "text",
      )
        ? undefined
        : `${operator} requires the SQL text representation`;
    case "comparison":
      return operands.every(
        (c) =>
          c.sqlType === first.sqlType &&
          c.representation === first.representation,
      )
        ? undefined
        : `${operator} requires a shared SQL type and storage representation`;
    case "numeric":
      return operands.every(isCanonicalNumeric)
        ? undefined
        : `${operator} requires canonical int4, int8, or numeric operands`;
  }
}

export function operatorOutput(
  operator: Operator,
  operands: readonly Storage[],
): Column {
  const nullable =
    !(operator === "inList" && operands.length === 1) &&
    operands.some((c) => c.nullable);
  if (policies[operator].family === "numeric") {
    const type = operands.some((c) => c.sqlType === "numeric")
      ? "numeric"
      : operands.some((c) => c.sqlType === "int8")
        ? "int8"
        : "int4";
    return nullable ? nullableColumns[type] : numericColumns[type];
  }
  return nullable ? nullableColumns.boolean : Scalar.bool;
}

export function operatorSql(
  operator: Operator,
  values: readonly string[],
  dialect: Dialect,
  resultType: SqlType,
): string {
  return policies[operator].render(values, dialect, resultType);
}
