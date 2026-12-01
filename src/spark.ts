import { Effect } from "effect";
import {
  decodeExactlyOne,
  makePlans,
  type Operations,
  type SqlValue,
  type TargetPlan,
} from "./compute-plans.js";
import type { SparkTarget } from "./planner.js";
import type { Command, Query, Statement } from "./query.js";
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

export type Compute<Target extends string, E> = Operations<
  Target,
  { readonly dialect: "spark" },
  E
>;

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
      Effect.flatMap(submit(plan, input, "read"), ({ rows, decode }) =>
        decodeExactlyOne(rows, decode),
      ),
    write: (plan, input) => Effect.asVoid(submit(plan, input, "command")),
  };
}
