import type { Fields, SetOperator } from "./ir.js";
import { fail, type Dialect, type Path } from "./planner-contracts.js";
import { alignDuckDBDecimal, cast, identifier } from "./sql-dialect.js";

export interface Value {
  readonly sql: string;
  // A column reference already has this SQL output label.
  readonly label?: string;
}

export type Columns = ReadonlyMap<string, Value>;

interface Sort {
  readonly value: Value;
  readonly direction: "ASC" | "DESC";
}

export interface Select {
  readonly dialect: Dialect;
  readonly from: string;
  readonly columns: Columns;
  readonly where: readonly string[];
  readonly aggregate?: {
    readonly groupBy: readonly string[];
    readonly having: readonly string[];
  };
  readonly order: readonly Sort[];
  readonly limit?: string;
}

export function scan(dialect: Dialect, from: string, columns: Columns): Select {
  return { dialect, from, columns, where: [], order: [] };
}

export function references(
  alias: string,
  labels: ReadonlyMap<string, string>,
): Columns {
  return new Map(
    Array.from(labels, ([field, label]) => [
      field,
      { sql: `${alias}.${label}`, label },
    ]),
  );
}

function selectItem(value: Value, label: string): string {
  return value.label === label ? value.sql : `${value.sql} AS ${label}`;
}

export function columnValue(
  columns: Columns | undefined,
  field: string,
  path: Path,
): Value {
  return (
    columns?.get(field) ??
    fail("InvalidExpression", path, `Missing relational output field ${field}`)
  );
}

export function resultItems(
  dialect: Dialect,
  fields: Fields,
  columns: Columns,
  path: Path,
): string[] {
  return Object.entries(fields).map(([field, column]) => {
    const origin = [...path, field];
    const value = columnValue(columns, field, origin);
    const output =
      column.sqlType === "int8" || column.sqlType === "numeric"
        ? { sql: cast(dialect, value.sql, "text", origin) }
        : value;
    return selectItem(output, identifier(dialect, field, origin));
  });
}

function clause(
  keyword: string,
  expressions: readonly string[],
  separator: string,
): string {
  return expressions.length ? ` ${keyword} ${expressions.join(separator)}` : "";
}

export function selectList(items: readonly string[]): string {
  return items.length ? items.join(", ") : "1 AS unit";
}

export function statement(
  query: Select,
  items: readonly string[],
  order = query.order,
  distinct = false,
): string {
  const sorts = order.map(({ value, direction }) => {
    if (query.dialect !== "postgres")
      return `${value.sql} ${direction} NULLS ${direction === "DESC" ? "FIRST" : "LAST"}`;
    return direction === "DESC" ? `${value.sql} DESC` : value.sql;
  });
  const globalSpark =
    query.dialect === "spark" && query.aggregate?.groupBy.length === 0;
  // A projection may drop every aggregate. Keep the global group even on empty input.
  const having = globalSpark
    ? ["count(*) >= 0", ...(query.aggregate?.having ?? [])]
    : (query.aggregate?.having ?? []);
  return [
    `SELECT${distinct ? " DISTINCT" : ""} ${selectList(items)} FROM ${query.from}`,
    clause("WHERE", query.where, " AND "),
    query.aggregate && !globalSpark
      ? ` GROUP BY ${query.aggregate.groupBy.join(", ") || "()"}`
      : "",
    clause("HAVING", having, " AND "),
    clause("ORDER BY", sorts, ", "),
    query.limit === undefined ? "" : ` LIMIT ${query.limit}`,
  ].join("");
}

// A derived table and a shared CTE expose the same storage columns. Sort keys
// dropped by a projection need private labels so a consumer can restore order.
export function stored(query: Select, withMatch = false) {
  const byExpression = new Map<string, string>();
  const items: string[] = [];
  function labelFor(value: Value): string {
    const existing = byExpression.get(value.sql);
    if (existing !== undefined) return existing;
    const label = `c${items.length}`;
    byExpression.set(value.sql, label);
    items.push(selectItem(value, label));
    return label;
  }
  const labels = new Map(
    Array.from(query.columns, ([field, value]) => [field, labelFor(value)]),
  );
  const sorts = query.order.map(({ value, direction }) => ({
    label: labelFor(value),
    direction,
  }));
  if (withMatch) items.push("1 AS match");
  return {
    sql:
      statement(query, items, query.limit === undefined ? [] : query.order) +
      (withMatch ? " OFFSET 0" : ""),
    read(from: string, alias: string): Select {
      return {
        ...scan(query.dialect, `${from} ${alias}`, references(alias, labels)),
        order: sorts.map(({ label, direction }) => ({
          value: { sql: `${alias}.${label}`, label },
          direction,
        })),
      };
    },
  };
}

export function derived(query: Select, alias: () => string): Select {
  const source = stored(query);
  return source.read(`(${source.sql})`, alias());
}

function outputColumns(query: Select, fields: Iterable<string>) {
  const labels = new Map(
    Array.from(fields, (field, index) => [field, `c${index}`]),
  );
  const items = Array.from(labels, ([field, label]) =>
    selectItem(columnValue(query.columns, field, [field]), label),
  );
  return { labels, items };
}

export function distinctRows(
  input: Select,
  fields: Fields,
  alias: () => string,
): Select {
  // Store hidden sort expressions before excluding them from row equality.
  const query = derived(input, alias);
  const { labels, items } = outputColumns(query, Object.keys(fields));
  const name = alias();
  return scan(
    query.dialect,
    `(${statement(query, items, [], true)}) ${name}`,
    references(name, labels),
  );
}

export function combineRows(
  operator: SetOperator,
  fields: Fields,
  left: Select,
  right: Select,
  alias: () => string,
): Select {
  const lhs = derived(left, alias);
  const rhs = derived(right, alias);
  const { labels, items } = outputColumns(lhs, Object.keys(fields));
  const rightItems = outputColumns(rhs, Object.keys(fields)).items;
  if (
    lhs.dialect === "duckdb" &&
    Object.values(fields).some((column) => column.sqlType === "numeric")
  ) {
    const l = alias();
    const r = alias();
    const read = (source: string, other: string) => {
      const items = Array.from(labels, ([field, label]) => {
        const value = `${source}.${label}`;
        if (fields[field]?.sqlType !== "numeric") return value;
        const peer = `(SELECT ${label} FROM ${other} LIMIT 0)`;
        return `${alignDuckDBDecimal(value, peer)} AS ${label}`;
      });
      return `SELECT ${items.join(", ")} FROM ${source}`;
    };
    const name = alias();
    const sql = `WITH ${l} AS (${statement(lhs, items, [])}), ${r} AS (${statement(rhs, rightItems, [])}) ${read(l, r)} ${operator.toUpperCase()} ${read(r, l)}`;
    return scan(lhs.dialect, `(${sql}) ${name}`, references(name, labels));
  }
  const name = alias();
  return scan(
    lhs.dialect,
    `((${statement(lhs, items, [])}) ${operator.toUpperCase()} (${statement(rhs, rightItems, [])})) ${name}`,
    references(name, labels),
  );
}

export function fullJoinInput(query: Select, alias: () => string) {
  // OFFSET prevents constant folding from erasing the hashable FULL JOIN key.
  const source = stored(query, true);
  const name = alias();
  return {
    query: source.read(`(${source.sql})`, name),
    match: `${name}.match`,
  };
}

type Consumer = "Select" | "Where" | "Join" | "Aggregate" | "Order" | "Take";

function needsSubquery(query: Select, next: Consumer): boolean {
  // A projection may follow a limit in place. Other operators must consume
  // the chosen rows before applying their own clauses.
  if (query.limit !== undefined && next !== "Select") return true;
  // Keep computed outputs addressable. Inlining can duplicate an expression
  // at every use, and discarding it can remove a typed placeholder.
  const computed = Array.from(query.columns.values()).some(
    (value) => value.label === undefined,
  );
  const computedSort = query.order.some(
    ({ value }) => value.label === undefined,
  );
  switch (next) {
    case "Select":
      return computed;
    case "Where":
      return !query.aggregate && computed;
    case "Join":
    case "Aggregate":
      return query.aggregate !== undefined || computed || computedSort;
    case "Order":
      return computedSort;
    case "Take":
      return false;
  }
}

export function inputFor(
  query: Select,
  next: Consumer,
  alias: () => string,
): Select {
  return needsSubquery(query, next) ? derived(query, alias) : query;
}
