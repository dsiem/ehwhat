import {
  type Context,
  Data,
  Effect,
  Exit,
  Scope,
  Layer,
  Option,
  Schema,
  Semaphore,
  Stream,
} from "effect";
import { SqlClient } from "effect/sql";
import type { SqlError } from "effect/sql/SqlError";
import {
  compile,
  type CompiledQuery,
  type Explanation,
  type PlanOptions,
  type PostgresTarget,
  PlanningError,
} from "./planner.js";
import type { Fields } from "./ir.js";
import { validateCatalog, type CatalogError } from "./catalog.js";
import { postgresTypeName } from "./planner-contracts.js";
import { numericKey, numericPattern } from "./numeric.js";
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
    | "Closed"
    | "WrongTarget"
    | "Protocol"
    | "Operation"
    | "SessionConflict";
  readonly message: string;
  readonly cause?: unknown;
}> {}
export class CardinalityError extends Data.TaggedError("CardinalityError")<{
  readonly actual: number;
}> {}
export type ComputeError = ExecutionError | SqlError;

const planBrand: unique symbol = Symbol("Plan");
declare const targetBrand: unique symbol;
export interface Plan<Q extends Statement, Target extends string = string> {
  readonly [planBrand]: Q;
  readonly [targetBrand]: (target: Target) => Target;
  readonly kind: Q["kind"];
  readonly sql: string;
  readonly explanation: Explanation & {
    readonly database: string;
    readonly access: PostgresTarget["access"];
  };
}
export interface Prepared<Q extends Query> {
  readonly execute: (
    input: NoInfer<Input<Q>>,
  ) => Effect.Effect<ReadonlyArray<Row<Q>>, ComputeError, Services<Q>>;
}
type PlanStatement<Target extends string, S extends Statement> = <Q extends S>(
  query: Q,
  options?: PlanOptions,
) => Effect.Effect<Plan<Q, Target>, PlanningError | CatalogError | SqlError>;

type ClosedStatement = Statement<Fields, never, never>;
type ClosedRead = Query<Fields, never, never>;
type RunInput<Q extends ClosedRead> = keyof Input<Q> extends never
  ? [input?: Input<Q>]
  : [input: Input<Q>];

export interface Compute<Target extends string = string> {
  readonly plan: PlanStatement<Target, ClosedStatement>;
  readonly planDynamic: PlanStatement<Target, Statement>;
  readonly run: <Q extends ClosedRead>(
    query: Q,
    ...args: RunInput<NoInfer<Q>>
  ) => Effect.Effect<
    ReadonlyArray<Row<Q>>,
    PlanningError | CatalogError | ComputeError,
    Services<Q>
  >;
  readonly write: <Q extends Command>(
    plan: Plan<Q, Target>,
    input: NoInfer<Input<Q>>,
  ) => Effect.Effect<void, ComputeError, Services<Q>>;
  readonly execute: <Q extends Query | Returning>(
    plan: Plan<Q, Target>,
    input: NoInfer<Input<Q>>,
  ) => Effect.Effect<ReadonlyArray<Row<Q>>, ComputeError, Services<Q>>;
  readonly exactlyOne: <Q extends Query | Returning>(
    plan: Plan<Q, Target>,
    input: NoInfer<Input<Q>>,
  ) => Effect.Effect<Row<Q>, ComputeError | CardinalityError, Services<Q>>;
  readonly stream: <Q extends Query>(
    plan: Plan<Q, Target>,
    input: NoInfer<Input<Q>>,
  ) => Stream.Stream<Row<Q>, ComputeError, Services<Q>>;
  readonly prepare: <Q extends Query>(
    plan: Plan<Q, Target>,
  ) => Effect.Effect<Prepared<Q>, ComputeError, Scope.Scope>;
}
let preparedId = 0;

const invalid = (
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
): value is string | number | boolean | null => {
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

// Keep close, DEALLOCATE and connection release ordered even in a parallel parent scope.
function acquirePrepared<A, E>(acquire: Effect.Effect<A, E, Scope.Scope>) {
  return Effect.uninterruptibleMask((restore) =>
    Effect.gen(function* () {
      const session = yield* Scope.make("sequential");
      const handle = yield* restore(Scope.provide(acquire, session)).pipe(
        Effect.onError((cause) => Scope.close(session, Exit.failCause(cause))),
      );
      yield* Effect.addFinalizer((exit) => Scope.close(session, exit));
      return handle;
    }),
  );
}

function freezeExplanation<T>(value: T): T {
  if (typeof value === "object" && value !== null && !Object.isFrozen(value)) {
    for (const child of Object.values(value)) freezeExplanation(child);
    Object.freeze(value);
  }
  return value;
}

export interface ComputeConfig<Target extends string = string> {
  readonly target: PostgresTarget & { readonly id: Target };
  readonly database: string;
}

export const make = <const Target extends string>(
  sqlClient: SqlClient.SqlClient,
  config: ComputeConfig<Target>,
): Compute<Target> => {
  const database = config.database;
  const target: PostgresTarget = {
    ...config.target,
    domains: config.target.domains.map((domain) => ({ ...domain })),
    capabilities: [...config.target.capabilities],
  };
  const sql = sqlClient.withoutTransforms();
  const plans = new WeakMap<object, CompiledQuery>();
  // The instance registry is heterogeneous. Its private plan key restores the
  // row codec and service types checked when this specific plan was compiled.
  const checked = <Q extends Statement>(
    plan: Plan<Q, Target>,
    ...kinds: readonly Statement["kind"][]
  ) => {
    const compiled = plans.get(plan);
    if (!compiled)
      return Effect.fail(
        invalid(
          "Plan belongs to a different compute instance",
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
      arguments: compiled.arguments,
      encode: (input: unknown) =>
        encode(compiled, input) as Effect.Effect<
          ReadonlyArray<unknown>,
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
  const consume = <Q extends Query | Returning, A, E>(
    plan: Plan<Q, Target>,
    input: unknown,
    consumeRows: (
      rows: ReadonlyArray<object>,
      decodeRow: (
        row: unknown,
      ) => Effect.Effect<Row<Q>, ExecutionError, Services<Q>>,
    ) => Effect.Effect<A, E, Services<Q>>,
  ) =>
    Effect.gen(function* () {
      const program = yield* checked(plan, "read", "returning");
      const args = yield* program.encode(input);
      const result = sql
        .unsafe(program.sql, args)
        .pipe(Effect.flatMap((rows) => consumeRows(rows, program.decode)));
      const execution =
        plan.kind === "returning" ? sql.withTransaction(result) : result;
      return yield* execution;
    });

  const executeRows = <Q extends Query | Returning>(
    plan: Plan<Q, Target>,
    input: unknown,
  ) =>
    consume(plan, input, (rows, decodeRow) => Effect.forEach(rows, decodeRow));

  const requireIndependentSession = Effect.flatMap(
    Effect.serviceOption(sql.transactionService),
    (transaction) =>
      Option.isSome(transaction)
        ? Effect.fail(
            invalid(
              "Prepared handles require a session outside the caller's transaction",
              undefined,
              "SessionConflict",
            ),
          )
        : Effect.void,
  );
  const planDynamic: Compute<Target>["planDynamic"] = (query, options) =>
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
      yield* validateCatalog(sql, database, compiled.sources);
      const plan = Object.freeze({
        kind: query.kind,
        sql: compiled.sql,
        explanation: freezeExplanation({
          ...compiled.explanation,
          database,
          access: target.access,
        }),
      }) as Plan<typeof query, Target>;
      plans.set(plan, compiled);
      return plan;
    });
  return {
    plan: planDynamic,
    planDynamic,
    run: (query, ...[input = {}]) =>
      Effect.flatMap(planDynamic(query), (plan) =>
        plan.kind === "read"
          ? executeRows(plan, input)
          : Effect.fail(
              invalid("Run requires a read query", undefined, "Operation"),
            ),
      ),
    write: (plan, input) =>
      Effect.gen(function* () {
        const program = yield* checked(plan, "command");
        const args = yield* program.encode(input);
        yield* sql.unsafe(program.sql, args);
      }),
    execute: executeRows,
    exactlyOne: (plan, input) =>
      consume(plan, input, (rows, decodeRow) =>
        Effect.gen(function* () {
          if (rows.length !== 1)
            return yield* new CardinalityError({ actual: rows.length });
          return yield* decodeRow(rows[0]);
        }),
      ),
    stream: (plan, input) =>
      Stream.unwrap(
        Effect.gen(function* () {
          const compiled = yield* checked(plan, "read");
          const args = yield* compiled.encode(input);
          return sql
            .unsafe(compiled.sql, args)
            .stream.pipe(Stream.mapEffect(compiled.decode));
        }),
      ),
    prepare: <Q extends Query>(plan: Plan<Q, Target>) =>
      Effect.gen(function* () {
        const compiled = yield* checked(plan, "read");
        yield* requireIndependentSession;
        const connection = yield* sql.reserve;
        const name = `effect_query_${++preparedId}`;
        yield* Effect.acquireRelease(
          connection.executeUnprepared(
            `PREPARE ${name} AS ${compiled.sql}`,
            [],
            undefined,
          ),
          () =>
            connection
              .executeUnprepared(`DEALLOCATE ${name}`, [], undefined)
              .pipe(Effect.orDie),
        );
        const semaphore = yield* Semaphore.make(1);
        let open = true;
        yield* Effect.addFinalizer(() =>
          semaphore.withPermit(
            Effect.sync(() => {
              open = false;
            }),
          ),
        );
        const types = compiled.arguments.map((arg) =>
          postgresTypeName(arg.column.sqlType),
        );
        const argumentsSql = types
          .map((type, i) => `pg_catalog.quote_nullable($${i + 1}::${type})`)
          .join(", ");
        const formatSql = `SELECT pg_catalog.format('EXECUTE ${name}(%s)', pg_catalog.array_to_string(ARRAY[${argumentsSql}], ', ')) AS statement`;
        const execute = (input: Input<Q>) =>
          Effect.gen(function* () {
            if (!open)
              return yield* Effect.fail(
                invalid("Prepared statement is closed", undefined, "Closed"),
              );
            const args = yield* compiled.encode(input);
            let statement = `EXECUTE ${name}`;
            if (args.length > 0) {
              const formatted = yield* connection.execute(
                formatSql,
                args,
                undefined,
              );
              const row = formatted[0];
              if (
                typeof row !== "object" ||
                row === null ||
                typeof row.statement !== "string"
              )
                return yield* Effect.fail(
                  invalid(
                    "PostgreSQL could not format prepared arguments",
                    undefined,
                    "Protocol",
                  ),
                );
              statement = row.statement;
            }
            const rows = yield* connection.executeUnprepared(
              statement,
              [],
              undefined,
            );
            return yield* Effect.forEach(rows, compiled.decode);
          });
        return {
          execute: (input: Input<Q>) =>
            Effect.andThen(
              requireIndependentSession,
              semaphore.withPermit(execute(input)),
            ),
        };
      }).pipe(acquirePrepared),
  };
};

export const layer = <Id, const Target extends string>(
  service: Context.Service<Id, Compute<NoInfer<Target>>>,
  config: ComputeConfig<Target>,
) =>
  Layer.effect(
    service,
    Effect.map(SqlClient.SqlClient, (sql) => make(sql, config)),
  );
