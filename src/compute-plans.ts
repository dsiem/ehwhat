import { Data, Effect, Schema } from "effect";
import {
  compile,
  PlanningError,
  type CompiledQuery,
  type Explanation,
  type PlanOptions,
  type SqlTarget,
  type SourceAssumption,
} from "./planner.js";
import type { CatalogError } from "./catalog.js";
import type { Fields } from "./ir.js";
import { dialectName, sqlTypeName } from "./sql-dialect.js";
import { encodeFixedDecimal, numericKey, numericPattern } from "./numeric.js";
import {
  isStatement,
  type Command,
  type Input,
  type Query,
  type Returning,
  type Row,
  type Services,
  type Statement,
} from "./query.js";

export class ExecutionError extends Data.TaggedError("ExecutionError")<{
  readonly reason:
    | "Input"
    | "Decode"
    | "WrongTarget"
    | "Operation"
    | "SessionConflict";
  readonly message: string;
  readonly cause?: unknown;
}> {}
export class CardinalityError extends Data.TaggedError("CardinalityError")<{
  readonly actual: number;
}> {}

export function decodeExactlyOne<A, E, R>(
  rows: readonly object[],
  decodeRow: (row: unknown) => Effect.Effect<A, E, R>,
): Effect.Effect<A, E | CardinalityError, R> {
  return rows.length === 1
    ? decodeRow(rows[0])
    : Effect.fail(new CardinalityError({ actual: rows.length }));
}

export type SqlValue = string | number | boolean | null;

declare const planBrand: unique symbol;
declare const targetBrand: unique symbol;
export interface TargetPlan<
  Q extends Statement,
  Target extends string,
  Info extends object,
> {
  readonly [planBrand]: Q;
  readonly [targetBrand]: (target: Target) => Target;
  readonly kind: Q["kind"];
  readonly sql: string;
  readonly explanation: Explanation &
    Info & {
      readonly access: SqlTarget["access"];
    };
}
type ClosedStatement = Statement<Fields, never, never>;
type ClosedRead = Query<Fields, never, never>;
type RunInput<Q extends ClosedRead> = keyof Input<Q> extends never
  ? [input?: Input<Q>]
  : [input: Input<Q>];

type PlanStatement<
  Target extends string,
  Info extends object,
  E,
  S extends Statement,
> = <Q extends S>(
  query: Q,
  options?: PlanOptions,
) => Effect.Effect<
  TargetPlan<Q, Target, Info>,
  PlanningError | CatalogError | E
>;

export interface Operations<
  Target extends string,
  Info extends object,
  E,
  Supported extends Statement = Query | Command,
> {
  readonly plan: PlanStatement<
    Target,
    Info,
    E,
    Extract<ClosedStatement, Supported>
  >;
  readonly planDynamic: PlanStatement<Target, Info, E, Statement>;
  readonly run: <Q extends ClosedRead>(
    query: Q,
    ...args: RunInput<NoInfer<Q>>
  ) => Effect.Effect<
    ReadonlyArray<Row<Q>>,
    PlanningError | CatalogError | ExecutionError | E,
    Services<Q>
  >;
  readonly execute: <Q extends Extract<Supported, Query | Returning>>(
    plan: TargetPlan<Q, Target, Info>,
    input: NoInfer<Input<Q>>,
  ) => Effect.Effect<ReadonlyArray<Row<Q>>, ExecutionError | E, Services<Q>>;
  readonly exactlyOne: <Q extends Extract<Supported, Query | Returning>>(
    plan: TargetPlan<Q, Target, Info>,
    input: NoInfer<Input<Q>>,
  ) => Effect.Effect<
    Row<Q>,
    CardinalityError | ExecutionError | E,
    Services<Q>
  >;
  readonly write: <Q extends Command>(
    plan: TargetPlan<Q, Target, Info>,
    input: NoInfer<Input<Q>>,
  ) => Effect.Effect<void, ExecutionError | E, Services<Q>>;
}

export const invalid = (
  message: string,
  cause?: unknown,
  reason: ExecutionError["reason"] = "Input",
) => new ExecutionError({ reason, message, cause });

const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { ignoreBOM: true });

const validSqlValue = (
  type: string,
  nullable: boolean,
  value: unknown,
): value is SqlValue => {
  if (value === null) return nullable;
  switch (type) {
    case "text":
      return (
        typeof value === "string" &&
        !value.includes("\0") &&
        decoder.decode(encoder.encode(value)) === value
      );
    case "boolean":
      return typeof value === "boolean";
    case "int4":
      return (
        typeof value === "number" &&
        Number.isInteger(value) &&
        value >= -2147483648 &&
        value <= 2147483647
      );
    case "int8": {
      if (typeof value !== "string" || !/^-?\d+$/.test(value)) return false;
      const n = BigInt(value);
      return n >= -(2n ** 63n) && n <= 2n ** 63n - 1n;
    }
    case "numeric":
      return typeof value === "string" && numericPattern.test(value);
    default:
      return false;
  }
};

const encode = (compiled: CompiledQuery, input: unknown) =>
  Effect.gen(function* () {
    if (typeof input !== "object" || input === null)
      return yield* Effect.fail(invalid("Parameters must be an object"));
    const { dialect } = compiled.explanation;
    const values = yield* Effect.forEach(compiled.arguments, (arg) => {
      if (arg._tag === "Param" && !Object.hasOwn(input, arg.name))
        return Effect.fail(invalid(`Missing parameter ${arg.name}`));
      const value =
        arg._tag === "Param" ? Reflect.get(input, arg.name) : arg.value;
      return Schema.encodeUnknownEffect(arg.column.schema)(value).pipe(
        Effect.mapError((cause) =>
          invalid(
            `Invalid ${arg._tag === "Param" ? `parameter ${arg.name}` : "literal"}`,
            cause,
          ),
        ),
        Effect.flatMap((encoded) => {
          if (
            !validSqlValue(arg.column.sqlType, arg.column.nullable, encoded)
          ) {
            return Effect.fail(
              invalid("Encoded value is incompatible with its SQL type"),
            );
          }
          if (
            dialect !== "postgres" &&
            arg.column.sqlType === "numeric" &&
            typeof encoded === "string"
          ) {
            const decimal = encodeFixedDecimal(encoded, dialect);
            return decimal === undefined
              ? Effect.fail(
                  invalid(
                    `Value must fit ${dialectName[dialect]} ${sqlTypeName(dialect, "numeric")} exactly`,
                  ),
                )
              : Effect.succeed(decimal);
          }
          if (
            dialect === "spark" &&
            arg.nonnegative &&
            Number(encoded) > 2147483647
          ) {
            return Effect.fail(
              invalid("Spark LIMIT must fit a signed 32-bit integer"),
            );
          }
          if (arg.nonnegative && Number(encoded) < 0) {
            return Effect.fail(invalid("LIMIT must be a non-negative integer"));
          }
          return Effect.succeed(encoded);
        }),
      );
    });
    for (const key of compiled.fixtureKeys) {
      const seen = new Set<string>();
      for (const indices of key.rows) {
        const tuple = indices.map((index) => {
          const value = values[index];
          const type = compiled.arguments[index]?.column.sqlType;
          if (typeof value !== "string") return value;
          if (type === "int8") return BigInt(value).toString();
          if (type === "numeric") return numericKey(value);
          return value;
        });
        if (tuple.some((value) => value === undefined || value === null)) {
          return yield* Effect.fail(
            invalid("Fixture key contains null or missing value"),
          );
        }
        const fingerprint = JSON.stringify(tuple);
        if (seen.has(fingerprint))
          return yield* Effect.fail(
            invalid(`Duplicate fixture key: ${key.fields.join(", ")}`),
          );
        seen.add(fingerprint);
      }
    }
    return values;
  });

const decode = (compiled: CompiledQuery, row: unknown) =>
  Effect.gen(function* () {
    if (typeof row !== "object" || row === null)
      return yield* Effect.fail(
        invalid("Driver returned a non-object row", undefined, "Decode"),
      );
    const entries: Array<readonly [string, unknown]> = [];
    for (const [name, column] of Object.entries(compiled.fields)) {
      const value: unknown = Reflect.get(row, name);
      if (!Object.hasOwn(row, name))
        return yield* Effect.fail(
          invalid(`Missing result field ${name}`, undefined, "Decode"),
        );
      const decoded = yield* Schema.decodeUnknownEffect(column.schema)(
        value,
      ).pipe(
        Effect.mapError((cause) =>
          invalid(`Invalid result field ${name}`, cause, "Decode"),
        ),
      );
      entries.push([name, decoded]);
    }
    return Object.fromEntries(entries);
  });

function freezeExplanation<T>(value: T): T {
  if (typeof value === "object" && value !== null && !Object.isFrozen(value)) {
    for (const child of Object.values(value)) freezeExplanation(child);
    Object.freeze(value);
  }
  return value;
}

export type TargetDialect<T extends SqlTarget> = T extends {
  readonly dialect: infer D extends Explanation["dialect"];
}
  ? D
  : "postgres";

export function makePlans<
  const Id extends string,
  const Target extends SqlTarget,
  const Metadata extends object,
  E,
>(
  configured: Target & { readonly id: Id },
  metadata: Metadata,
  validate: (sources: readonly SourceAssumption[]) => Effect.Effect<void, E>,
) {
  type Info = Metadata & { readonly dialect: TargetDialect<Target> };
  const target = {
    ...configured,
    domains: configured.domains.map((domain) => ({ ...domain })),
    capabilities: [...configured.capabilities],
  };
  const plans = new WeakMap<object, CompiledQuery>();
  // The instance registry is heterogeneous. Its private plan key restores the
  // row codec and service types checked when this specific plan was compiled.
  const checked = <Q extends Statement>(
    plan: TargetPlan<Q, Id, Info>,
    ...kinds: readonly Statement["kind"][]
  ) => {
    const compiled = plans.get(plan);
    if (!compiled)
      return Effect.fail(
        invalid(
          "Plan belongs to a different compute instance. Execute it on the instance that planned it, or plan the query again here.",
          undefined,
          "WrongTarget",
        ),
      );
    if (!kinds.includes(plan.kind))
      return Effect.fail(
        invalid(
          `Cannot use a ${plan.kind} plan for this operation`,
          undefined,
          "Operation",
        ),
      );
    return Effect.succeed({
      sql: compiled.sql,
      encode: (input: unknown) =>
        encode(compiled, input) as Effect.Effect<
          ReadonlyArray<SqlValue>,
          ExecutionError,
          Services<Q>
        >,
      decode: (row: unknown) =>
        decode(compiled, row) as Effect.Effect<
          Row<Q>,
          ExecutionError,
          Services<Q>
        >,
    });
  };
  const planDynamic = <Q extends Statement>(query: Q, options?: PlanOptions) =>
    Effect.gen(function* () {
      if (!isStatement(query))
        return yield* Effect.fail(
          new PlanningError({
            reason: "InvalidExpression",
            path: [],
            message: "Query was not created by this package",
          }),
        );
      const result = compile(query.node, target, options);
      if (result._tag === "Failure") return yield* Effect.fail(result.failure);
      const compiled = result.success;
      yield* validate(compiled.sources);
      const plan = Object.freeze({
        kind: query.kind,
        sql: compiled.sql,
        explanation: freezeExplanation({
          ...compiled.explanation,
          ...metadata,
          access: target.access,
        }),
      }) as TargetPlan<Q, Id, Info>;
      plans.set(plan, compiled);
      return plan;
    });
  return { checked, planDynamic };
}
