import {
  type Context,
  Effect,
  Exit,
  Scope,
  Layer,
  Option,
  Semaphore,
  Stream,
} from "effect";
import { SqlClient } from "effect/sql";
import type { Connection } from "effect/sql/SqlConnection";
import type { SqlError } from "effect/sql/SqlError";
import {
  type CompiledQuery,
  type DuckDBTarget,
  type PlanOptions,
  type PostgresTarget,
  type PlanningError,
} from "./planner.js";
import { validateCatalog, type CatalogError } from "./catalog.js";
import { prepareDuckDB } from "./duckdb-connection.js";
import { postgresTypeName } from "./planner-contracts.js";
import {
  type Command,
  type Input,
  type Query,
  type Returning,
  type Row,
  type Services,
  type Statement,
} from "./query.js";

export { CardinalityError, ExecutionError } from "./compute-plans.js";
import {
  CardinalityError,
  type ClosedRead,
  type ClosedStatement,
  ExecutionError,
  invalid,
  makePlans,
  type RunInput,
  type TargetPlan,
  type TargetDialect,
} from "./compute-plans.js";

type ClientDialect = "postgres" | "duckdb";

export type ComputeError = ExecutionError | SqlError;
export type Plan<
  Q extends Statement,
  Target extends string = string,
  D extends ClientDialect = "postgres",
> = TargetPlan<Q, Target, { readonly database: string; readonly dialect: D }>;
export interface Prepared<Q extends Query> {
  readonly execute: (
    input: NoInfer<Input<Q>>,
  ) => Effect.Effect<ReadonlyArray<Row<Q>>, ComputeError, Services<Q>>;
}
type PlanStatement<
  Target extends string,
  D extends ClientDialect,
  S extends Statement,
> = <Q extends S>(
  query: Q,
  options?: PlanOptions,
) => Effect.Effect<Plan<Q, Target, D>, PlanningError | CatalogError | SqlError>;

export interface Compute<
  Target extends string = string,
  D extends ClientDialect = "postgres",
> {
  readonly plan: PlanStatement<Target, D, ClosedStatement>;
  readonly planDynamic: PlanStatement<Target, D, Statement>;
  readonly run: <Q extends ClosedRead>(
    query: Q,
    ...args: RunInput<NoInfer<Q>>
  ) => Effect.Effect<
    ReadonlyArray<Row<Q>>,
    PlanningError | CatalogError | ComputeError,
    Services<Q>
  >;
  readonly write: <Q extends Command>(
    plan: Plan<Q, Target, D>,
    input: NoInfer<Input<Q>>,
  ) => Effect.Effect<void, ComputeError, Services<Q>>;
  readonly execute: <Q extends Query | Returning>(
    plan: Plan<Q, Target, D>,
    input: NoInfer<Input<Q>>,
  ) => Effect.Effect<ReadonlyArray<Row<Q>>, ComputeError, Services<Q>>;
  readonly exactlyOne: <Q extends Query | Returning>(
    plan: Plan<Q, Target, D>,
    input: NoInfer<Input<Q>>,
  ) => Effect.Effect<Row<Q>, ComputeError | CardinalityError, Services<Q>>;
  readonly stream: <Q extends Query>(
    plan: Plan<Q, Target, D>,
    input: NoInfer<Input<Q>>,
  ) => Stream.Stream<Row<Q>, ComputeError, Services<Q>>;
  readonly prepare: <Q extends Query>(
    plan: Plan<Q, Target, D>,
  ) => Effect.Effect<Prepared<Q>, ComputeError, Scope.Scope>;
}
let preparedId = 0;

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

function preparePostgres(
  connection: Connection,
  compiled: Pick<CompiledQuery, "sql" | "arguments">,
) {
  return Effect.gen(function* () {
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
    const types = compiled.arguments.map((arg) =>
      postgresTypeName(arg.column.sqlType),
    );
    const argumentsSql = types
      .map((type, i) => `pg_catalog.quote_nullable($${i + 1}::${type})`)
      .join(", ");
    const formatSql = `SELECT pg_catalog.format('EXECUTE ${name}(%s)', pg_catalog.array_to_string(ARRAY[${argumentsSql}], ', ')) AS statement`;
    return (args: readonly unknown[]) =>
      Effect.gen(function* () {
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
        return yield* connection.executeUnprepared(statement, [], undefined);
      });
  });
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
      if (dialect === "duckdb") {
        yield* outsideTransaction(
          "DuckDB returning inserts require their own transaction",
        );
      }
      return yield* sql.withTransaction(result);
    });

  const executeRows = <Q extends Query | Returning>(
    plan: Plan<Q, Target, D>,
    input: unknown,
  ) =>
    consume(plan, input, (rows, decodeRow) => Effect.forEach(rows, decodeRow));

  const outsideTransaction = (message: string) =>
    Effect.flatMap(
      Effect.serviceOption(sql.transactionService),
      (transaction) =>
        Option.isSome(transaction)
          ? Effect.fail(invalid(message, undefined, "SessionConflict"))
          : Effect.void,
    );
  const requireIndependentSession = outsideTransaction(
    "Prepared handles require a session outside the caller's transaction",
  );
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
    prepare: <Q extends Query>(plan: Plan<Q, Target, D>) =>
      Effect.gen(function* () {
        const compiled = yield* checked(plan, "read");
        yield* requireIndependentSession;
        const connection = yield* sql.reserve;
        const executePrepared = yield* dialect === "duckdb"
          ? prepareDuckDB(connection, compiled.sql)
          : preparePostgres(connection, compiled);
        const semaphore = yield* Semaphore.make(1);
        let open = true;
        yield* Effect.addFinalizer(() =>
          semaphore.withPermit(
            Effect.sync(() => {
              open = false;
            }),
          ),
        );
        const execute = (input: Input<Q>) =>
          Effect.gen(function* () {
            if (!open)
              return yield* Effect.fail(
                invalid("Prepared statement is closed", undefined, "Closed"),
              );
            const args = yield* compiled.encode(input);
            const rows = yield* executePrepared(args);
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
