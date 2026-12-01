import { type Context, Effect, Layer, Option, Stream } from "effect";
import { SqlClient } from "effect/sql";
import type { SqlError } from "effect/sql/SqlError";
import type { DuckDBTarget, PostgresTarget } from "./planner.js";
import type { Dialect } from "./planner-contracts.js";
import { validateCatalog } from "./sql-client-catalog.js";
import type {
  Input,
  Query,
  Returning,
  Row,
  Services,
  Statement,
} from "./query.js";

import {
  decodeExactlyOne,
  ExecutionError,
  invalid,
  makePlans,
  type Operations,
  type TargetPlan,
  type TargetDialect,
} from "./compute-plans.js";

export { CardinalityError, ExecutionError } from "./compute-plans.js";
export type { Dialect } from "./planner-contracts.js";

type ClientDialect = "postgres" | "duckdb";

export type ComputeError = ExecutionError | SqlError;
export type Plan<
  Q extends Statement,
  Target extends string = string,
  D extends ClientDialect = "postgres",
> = TargetPlan<Q, Target, { readonly database: string; readonly dialect: D }>;

/** Shared operations for programs that plan and execute on the same compute. */
export type QueryOperations<
  Target extends string,
  D extends Dialect,
  E,
> = Operations<
  Target,
  { readonly dialect: D } & (D extends "spark"
    ? unknown
    : { readonly database: string }),
  E
>;

export interface Compute<
  Target extends string = string,
  D extends ClientDialect = "postgres",
> extends Operations<
  Target,
  { readonly database: string; readonly dialect: D },
  SqlError,
  Statement
> {
  readonly stream: <Q extends Query>(
    plan: Plan<Q, Target, D>,
    input: NoInfer<Input<Q>>,
  ) => Stream.Stream<Row<Q>, ComputeError, Services<Q>>;
}

export interface ComputeConfig<
  Target extends string = string,
  Backend extends PostgresTarget | DuckDBTarget = PostgresTarget,
> {
  readonly target: Backend & { readonly id: Target };
  readonly database: string;
}

export function make<
  const Target extends string,
  const Backend extends PostgresTarget | DuckDBTarget = PostgresTarget,
>(
  sqlClient: SqlClient.SqlClient,
  config: ComputeConfig<Target, Backend>,
): Compute<Target, TargetDialect<Backend>> {
  type D = TargetDialect<Backend>;
  const { database, target } = config;
  const dialect = target.dialect ?? "postgres";
  const sql = sqlClient.withoutTransforms();
  const { checked, planDynamic } = makePlans(target, { database }, (sources) =>
    validateCatalog(sql, database, sources, dialect),
  );
  const consume = <Q extends Query | Returning, A, E>(
    plan: Plan<Q, Target, D>,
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
      if (plan.kind !== "returning") return yield* result;
      if (
        dialect === "duckdb" &&
        Option.isSome(yield* Effect.serviceOption(sql.transactionService))
      ) {
        return yield* invalid(
          "DuckDB returning inserts require their own transaction",
          undefined,
          "SessionConflict",
        );
      }
      return yield* sql.withTransaction(result);
    });

  const executeRows = <Q extends Query | Returning>(
    plan: Plan<Q, Target, D>,
    input: unknown,
  ) =>
    consume(plan, input, (rows, decodeRow) => Effect.forEach(rows, decodeRow));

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
    exactlyOne: (plan, input) => consume(plan, input, decodeExactlyOne),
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
  };
}

export const layer = <
  Id,
  const Target extends string,
  const Backend extends PostgresTarget | DuckDBTarget = PostgresTarget,
>(
  service: Context.Service<
    Id,
    Compute<NoInfer<Target>, NoInfer<TargetDialect<Backend>>>
  >,
  config: ComputeConfig<Target, Backend>,
) =>
  Layer.effect(
    service,
    Effect.map(SqlClient.SqlClient, (sql) => make(sql, config)),
  );
