import { Effect } from "effect";
import type { CatalogError } from "./catalog.js";
import {
  CardinalityError,
  type ClosedRead,
  type ExecutionError,
  makePlans,
  type RunInput,
  type SqlValue,
  type TargetPlan,
} from "./compute-plans.js";
import type { PlanningError, PlanOptions, SparkTarget } from "./planner.js";
import type {
  Command,
  Input,
  Query,
  Row,
  Services,
  Statement,
} from "./query.js";
import { validateSparkCatalog } from "./spark-catalog.js";
import { sparkParameterName } from "./sql-dialect.js";

export type Parameters = Readonly<Record<string, SqlValue>>;

export type ExecuteSql<E> = (
  statement: string,
  parameters: Parameters,
) => Effect.Effect<readonly object[], E>;

export type Plan<
  Q extends Statement,
  Target extends string = string,
> = TargetPlan<Q, Target, { readonly dialect: "spark" }>;

type PlanStatement<Target extends string, S extends Statement, E> = <
  Q extends S,
>(
  query: Q,
  options?: PlanOptions,
) => Effect.Effect<Plan<Q, Target>, PlanningError | CatalogError | E>;

export interface Compute<Target extends string, E> {
  readonly plan: PlanStatement<Target, ClosedRead | Command<never, never>, E>;
  readonly planDynamic: PlanStatement<Target, Statement, E>;
  readonly run: <Q extends ClosedRead>(
    query: Q,
    ...args: RunInput<NoInfer<Q>>
  ) => Effect.Effect<
    ReadonlyArray<Row<Q>>,
    PlanningError | CatalogError | ExecutionError | E,
    Services<Q>
  >;
  readonly execute: <Q extends Query>(
    plan: Plan<Q, Target>,
    input: NoInfer<Input<Q>>,
  ) => Effect.Effect<ReadonlyArray<Row<Q>>, ExecutionError | E, Services<Q>>;
  readonly exactlyOne: <Q extends Query>(
    plan: Plan<Q, Target>,
    input: NoInfer<Input<Q>>,
  ) => Effect.Effect<
    Row<Q>,
    CardinalityError | ExecutionError | E,
    Services<Q>
  >;
  readonly write: <Q extends Command>(
    plan: Plan<Q, Target>,
    input: NoInfer<Input<Q>>,
  ) => Effect.Effect<void, ExecutionError | E, Services<Q>>;
}

export function make<const Target extends string, E>(
  executeSql: ExecuteSql<E>,
  target: SparkTarget & { readonly id: Target },
): Compute<Target, E> {
  const { checked, planDynamic } = makePlans(
    { ...target, dialect: "spark" },
    {},
    (sources) => validateSparkCatalog(executeSql, sources),
  );
  const submit = <Q extends Query | Command>(
    plan: Plan<Q, Target>,
    input: unknown,
    kind: "read" | "command",
  ) =>
    Effect.gen(function* () {
      const program = yield* checked(plan, kind);
      const values = yield* program.encode(input);
      const parameters = Object.fromEntries(
        values.map((value, i) => [sparkParameterName(i), value] as const),
      );
      const rows = yield* executeSql(program.sql, parameters);
      return { rows, decode: program.decode };
    });

  const execute = <Q extends Query>(plan: Plan<Q, Target>, input: unknown) =>
    Effect.gen(function* () {
      const { rows, decode } = yield* submit(plan, input, "read");
      return yield* Effect.forEach(rows, decode);
    });
  return {
    plan: planDynamic,
    planDynamic,
    run: (query, ...[input = {}]) =>
      Effect.flatMap(planDynamic(query), (plan) => execute(plan, input)),
    execute,
    exactlyOne: (plan, input) =>
      Effect.gen(function* () {
        const { rows, decode } = yield* submit(plan, input, "read");
        if (rows.length !== 1)
          return yield* new CardinalityError({ actual: rows.length });
        return yield* decode(rows[0]);
      }),
    write: (plan, input) => Effect.asVoid(submit(plan, input, "command")),
  };
}
