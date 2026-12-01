import { Context, Effect, type Schema } from "effect";
import type { SqlError } from "effect/sql/SqlError";
import { makeClient } from "ehwhat/duckdb";
import {
  type CatalogError,
  Compute,
  type PlanningError,
  Q,
  Scalar,
  Spark,
  duckdbCapabilities,
  postgresCapabilities,
} from "ehwhat";

class Reader extends Context.Service<Reader, Compute.Compute<"reader">>()(
  "app/Reader",
) {}
class Writer extends Context.Service<Writer, Compute.Compute<"writer">>()(
  "app/Writer",
) {}

export function layers() {
  const config = {
    database: "reports",
    target: {
      id: "reader",
      access: "read-only",
      capabilities: postgresCapabilities,
      domains: [],
    },
  } as const;
  const reader = Compute.layer(Reader, config);
  // @ts-expect-error The selected service requires the writer target.
  Compute.layer(Writer, config);
  return reader;
}

export const mismatchedLayerPlan = Effect.gen(function* () {
  const reader = yield* Reader;
  const writer = yield* Writer;
  const plan = yield* reader.plan(Q.values({ n: Scalar.int4 }, [{ n: 1 }]));
  // @ts-expect-error A reader plan cannot execute on the writer.
  return yield* writer.exactlyOne(plan, {});
});

export function planningRequirements(
  compute: Compute.Compute<"reader">,
  useTable: boolean,
  widened: Q.Statement,
) {
  const users = Q.relation("Users", { id: Scalar.int4 });
  const read = Q.take(Q.from(users), Q.param("limit", Scalar.int4));
  const table = Q.source("app", ["public", "users"], users.fields);
  const closed = Q.provide(read, Q.bind(users, Q.table(table)));
  const either = useTable ? closed : read;
  // @ts-expect-error Users must be supplied before planning this read.
  compute.plan(read);
  // @ts-expect-error One branch still requires Users.
  compute.plan(either);
  // @ts-expect-error Widening a statement erases proof that its relations are supplied.
  compute.plan(widened);
  // @ts-expect-error Insert inputs must also have their relations supplied.
  compute.plan(Q.insertInto(table, read));
  // @ts-expect-error A returning projection preserves the input's requirements.
  compute.plan(Q.insertInto(table, read, (row) => row));

  compute.plan(closed);
  compute.planDynamic(widened);
  const rows = Q.values({ id: Scalar.int4 }, [{ id: 1 }]);
  const maybeParameterized = useTable ? rows : closed;
  compute.run(rows);
  compute.run(closed, { limit: 1 });
  compute.run(maybeParameterized, { limit: 1 });
  // @ts-expect-error Users must be supplied before running this read.
  compute.run(read, { limit: 1 });
  // @ts-expect-error The limit parameter is required.
  compute.run(closed);
  // @ts-expect-error One possible read needs the limit parameter.
  compute.run(maybeParameterized);
  // @ts-expect-error The limit parameter must be a number.
  compute.run(closed, { limit: "1" });
  // @ts-expect-error The shortcut is for reads.
  compute.run(Q.insertInto(table, rows, (row) => row));
  return Effect.gen(function* () {
    const plan = yield* compute.planDynamic(either);
    // @ts-expect-error Dynamic planning preserves the limit parameter.
    compute.execute(plan, {});
    const row = yield* compute.exactlyOne(plan, { limit: 1 });
    return row.id satisfies number;
  });
}

export function sparkPlanning(
  spark: Spark.Compute<"reports", Error>,
  postgres: Compute.Compute<"reports">,
) {
  const users = Q.relation("Users", { id: Scalar.int8 });
  const table = Q.source("app", ["default", "users"], users.fields);
  const byId = Q.where(Q.from(users), (r) =>
    Q.eq(r.id, Q.param("id", Scalar.int8)),
  );
  const bound = Q.provide(byId, Q.bind(users, Q.table(table)));
  return Effect.gen(function* () {
    // @ts-expect-error Users requires a provider.
    yield* spark.plan(byId);
    // @ts-expect-error Spark writes cannot return rows.
    yield* spark.plan(Q.insertInto(table, bound, (row) => row));
    const plan = yield* spark.plan(bound);
    // @ts-expect-error A PostgreSQL compute cannot execute a Spark plan.
    yield* postgres.execute(plan, { id: 1n });
    // @ts-expect-error Spark execution requires the declared bigint parameter.
    yield* spark.execute(plan, { id: 1 });
    // @ts-expect-error A Spark read with a named parameter requires input.
    yield* spark.run(bound);
    const row = yield* spark.exactlyOne(plan, { id: 1n });
    return [
      plan.explanation.dialect satisfies "spark",
      row.id satisfies bigint,
    ];
  });
}

type SharedCodec = Schema.Codec<bigint, string, "read-id", "write-id">;

function sharedOperations<T extends string, D extends Compute.Dialect, E>(
  compute: Compute.QueryOperations<T, D, E>,
  codec: SharedCodec,
) {
  const values = Q.select(Q.values({}, [{}]), () => ({
    id: Q.param("id", Scalar.make("int8", codec)),
  }));
  const table = Q.source("sales", ["main", "items"], values.fields);
  return Effect.gen(function* () {
    const read = yield* compute.plan(values);
    // @ts-expect-error All engines require the query's named bigint parameter.
    compute.exactlyOne(read, {});
    // @ts-expect-error Only the SQL-client adapters offer prepared handles.
    compute.prepare(read);
    const row = yield* compute.exactlyOne(read, { id: 1n });
    const insert = yield* compute.plan(Q.insertInto(table, values));
    yield* compute.write(insert, { id: row.id });
    // @ts-expect-error Returning inserts require a SQL-client compute.
    compute.plan(Q.insertInto(table, values, (r) => r));
    return read.explanation.dialect;
  });
}

export function sharedCallers(
  postgres: Compute.Compute<"reports">,
  duck: Compute.Compute<"reports", "duckdb">,
  spark: Spark.Compute<"reports", "SparkSessionError">,
  codec: SharedCodec,
) {
  return {
    postgres: sharedOperations(postgres, codec),
    duckdb: sharedOperations(duck, codec),
    spark: sharedOperations(spark, codec),
  };
}

type Shared = ReturnType<typeof sharedCallers>;
type CommonError =
  | PlanningError
  | CatalogError
  | Compute.ExecutionError
  | Compute.CardinalityError;
type Assert<T extends true> = T;
type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2
    ? true
    : false;
export type SharedContracts = [
  Assert<Equal<Effect.Success<Shared["postgres"]>, "postgres">>,
  Assert<Equal<Effect.Success<Shared["duckdb"]>, "duckdb">>,
  Assert<Equal<Effect.Success<Shared["spark"]>, "spark">>,
  Assert<Equal<Effect.Error<Shared["postgres"]>, CommonError | SqlError>>,
  Assert<
    Equal<Effect.Error<Shared["spark"]>, CommonError | "SparkSessionError">
  >,
  Assert<Equal<Effect.Services<Shared["spark"]>, "read-id" | "write-id">>,
];

export function duckdbPlanning(postgres: Compute.Compute<"reports">) {
  return Effect.gen(function* () {
    const sql = yield* makeClient();
    const duck = Compute.make(sql, {
      database: "memory",
      target: {
        dialect: "duckdb",
        id: "reports",
        access: "read-only",
        capabilities: duckdbCapabilities,
        domains: [],
      },
    });
    const report = Q.select(Q.values({}, [{}]), () => ({
      n: Q.param("n", Scalar.int8),
    }));
    const plan = yield* duck.plan(report);
    // @ts-expect-error PostgreSQL and DuckDB plans have distinct dialects even with the same target ID.
    yield* postgres.execute(plan, { n: 1n });
    const other = yield* postgres.plan(report);
    // @ts-expect-error A DuckDB compute requires a DuckDB plan.
    yield* duck.execute(other, { n: 1n });
    const row = yield* duck.exactlyOne(plan, { n: 1n });
    return [
      plan.explanation.dialect satisfies "duckdb",
      row.n satisfies bigint,
    ];
  });
}
