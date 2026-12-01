import {
  blobValue,
  type DuckDBConnection,
  DuckDBInstance,
  type DuckDBResult,
  type DuckDBValue,
  timestampValue,
} from "@duckdb/node-api";
import { Effect, Option, type Scope, Semaphore, Stream } from "effect";
import * as Reactivity from "effect/reactivity/Reactivity";
import * as SqlClient from "effect/sql/SqlClient";
import type { Connection } from "effect/sql/SqlConnection";
import { SqlError, UnknownError } from "effect/sql/SqlError";
import * as Statement from "effect/sql/Statement";
import { duckDBPreparers } from "./duckdb-connection.js";

function sqlError(cause: unknown, operation: string) {
  return new SqlError({
    reason: new UnknownError({
      cause,
      operation,
      message: cause instanceof Error ? cause.message : String(cause),
    }),
  });
}

function parameter(value: unknown): DuckDBValue {
  if (
    value === null ||
    typeof value === "boolean" ||
    typeof value === "number" ||
    typeof value === "bigint" ||
    typeof value === "string"
  )
    return value;
  if (value instanceof Date)
    return timestampValue(BigInt(value.getTime()) * 1_000n);
  if (value instanceof Uint8Array || value instanceof Int8Array)
    return blobValue(
      new Uint8Array(value.buffer, value.byteOffset, value.byteLength),
    );
  throw new TypeError("Unsupported DuckDB SQL parameter");
}

function rowObjects(names: readonly string[], rows: readonly DuckDBValue[][]) {
  // Object.fromEntries preserves SQL aliases such as "__proto__" as own fields.
  return rows.map((row) =>
    Object.fromEntries(names.map((name, i) => [name, row[i]])),
  );
}

async function materialize<A>(
  pending: Promise<DuckDBResult>,
  read: (result: DuckDBResult) => Promise<A>,
) {
  const result = await pending;
  try {
    return await read(result);
  } finally {
    result.closeSync();
  }
}

const readObjects = async (result: DuckDBResult) =>
  rowObjects(result.columnNames(), await result.getRows());

function adapt(
  native: DuckDBConnection,
  usage: "statement" | "reserved",
): Connection {
  const lease = Semaphore.makeUnsafe(1);

  // Finish the interrupted native operation before releasing its connection.
  function call<A>(
    operation: string,
    run: () => Promise<A>,
    discard?: (value: A) => void,
  ) {
    return Effect.callback<A, SqlError>((resume, signal) => {
      const completed = Promise.resolve()
        .then(run)
        .then(
          (value) => {
            if (signal.aborted) discard?.(value);
            else resume(Effect.succeed(value));
          },
          (cause: unknown) => resume(Effect.fail(sqlError(cause, operation))),
        );
      return Effect.promise(async () => {
        native.interrupt();
        await completed;
      });
    }).pipe(lease.withPermit);
  }

  const run = (text: string, params: readonly unknown[]) =>
    native.run(text, params.length ? params.map(parameter) : undefined);
  // An open native stream blocks its connection. Reserved connections must
  // remain usable by other statements, including the stream consumer itself.
  const openStreamResult =
    usage === "reserved"
      ? run
      : (text: string, params: readonly unknown[]) =>
          native.stream(text, params.map(parameter));
  const execute: Connection["execute"] = (text, params, transform) =>
    call("execute", async () => {
      const rows = await materialize(run(text, params), readObjects);
      return transform ? transform(rows) : rows;
    });
  const executeValues: Connection["executeValues"] = (text, params) =>
    call("execute", () =>
      materialize(run(text, params), (result) => result.getRows()),
    );
  const connection: Connection = {
    execute,
    executeUnprepared: execute,
    executeValues,
    executeValuesUnprepared: executeValues,
    executeRaw: (text, params) =>
      call(
        "execute",
        () => run(text, params),
        (result) => result.closeSync(),
      ),
    executeStream: (text, params, transform) =>
      Stream.unwrap(
        Effect.gen(function* () {
          const result = yield* Effect.acquireRelease(
            call(
              "stream",
              () => openStreamResult(text, params),
              (result) => result.closeSync(),
            ),
            (result) => Effect.sync(() => result.closeSync()),
            { interruptible: true },
          );
          const names = result.columnNames();
          return Stream.paginate(undefined, () =>
            call("fetch", async () => {
              const chunk = await result.fetchChunk();
              if (!chunk || chunk.rowCount === 0)
                return [[], Option.none()] as const;
              const rows = rowObjects(names, chunk.getRows());
              return [
                transform ? transform(rows) : rows,
                Option.some(undefined),
              ] as const;
            }),
          );
        }),
      ),
  };

  duckDBPreparers.set(connection, (text) =>
    Effect.gen(function* () {
      const statement = yield* Effect.acquireRelease(
        call(
          "prepare",
          () => native.prepare(text),
          (statement) => statement.destroySync(),
        ),
        (statement) => Effect.sync(() => statement.destroySync()),
        { interruptible: true },
      );
      return (params) =>
        call("execute", () => {
          statement.clearBindings();
          statement.bind(params.map(parameter));
          return materialize(statement.run(), readObjects);
        });
    }),
  );
  return connection;
}

// Effect's SQL interpolation API has no DuckDB dialect. Its PostgreSQL
// interpolation rules match DuckDB's numbered parameters and quoted names.
const compiler = Statement.makeCompiler({
  dialect: "pg",
  placeholder: (index) => `$${index}`,
  onIdentifier: Statement.defaultEscape('"'),
  onRecordUpdate: (placeholders, alias, columns, values, returning) => [
    `(VALUES ${placeholders}) AS ${alias}${columns}${returning ? ` RETURNING ${returning[0]}` : ""}`,
    returning ? values.flat().concat(returning[1]) : values.flat(),
  ],
  onCustom: (fragment) => {
    throw new TypeError(`Unsupported DuckDB SQL fragment: ${fragment.kind}`);
  },
});

export const makeClient = (
  path = ":memory:",
  options?: Record<string, string>,
): Effect.Effect<SqlClient.SqlClient, SqlError, Scope.Scope> =>
  Effect.gen(function* () {
    const database = yield* Effect.acquireRelease(
      Effect.tryPromise({
        try: () =>
          path === ":memory:"
            ? DuckDBInstance.create(path, options)
            : DuckDBInstance.fromCache(path, options),
        catch: (cause) => sqlError(cause, "open"),
      }),
      (instance) => Effect.sync(() => instance.closeSync()),
    );
    const connection = Effect.acquireRelease(
      Effect.tryPromise({
        try: () => database.connect(),
        catch: (cause) => sqlError(cause, "connect"),
      }),
      (connection) => Effect.sync(() => connection.disconnectSync()),
    );
    const client = yield* SqlClient.make({
      driver: "duckdb",
      compiler,
      spanAttributes: [["db.system.name", "duckdb"]],
      acquirer: Effect.map(connection, (native) => adapt(native, "statement")),
      transactionAcquirer: Effect.map(connection, (native) =>
        adapt(native, "reserved"),
      ),
    });
    const transaction = client.withTransaction;
    const withTransaction: SqlClient.SqlClient["withTransaction"] = (effect) =>
      Effect.flatMap(Effect.serviceOption(client.transactionService), (outer) =>
        Option.isSome(outer)
          ? Effect.fail(
              sqlError(
                "DuckDB does not support savepoints for nested transactions",
                "savepoint",
              ),
            )
          : transaction(effect),
      );
    return Object.assign(client, { withTransaction });
  }).pipe(Effect.provide(Reactivity.layer));
