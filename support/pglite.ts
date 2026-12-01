import type { Compiler } from "effect/sql/Statement";
import { messages, PGlite } from "@electric-sql/pglite";
import { Effect, Option, Semaphore, Stream } from "effect";
import * as Reactivity from "effect/reactivity/Reactivity";
import * as SqlClient from "effect/sql/SqlClient";
import type { Connection } from "effect/sql/SqlConnection";
import { SqlError, UnknownError } from "effect/sql/SqlError";

export const makePGliteDatabase = (compiler: Compiler) =>
  Effect.gen(function* () {
    const db = yield* Effect.acquireRelease(
      Effect.promise(() => PGlite.create()),
      (db) => Effect.promise(() => db.close()),
    );
    const queryError = (cause: unknown) =>
      new SqlError({
        reason: new UnknownError({ cause, operation: "execute" }),
      });
    const execute: Connection["execute"] = (text, params, transform) =>
      Effect.tryPromise({
        try: async () => {
          const { rows } = await db.query<object>(text, [...params]);
          return transform ? transform(rows) : rows;
        },
        catch: queryError,
      });
    const executeValues: Connection["executeValues"] = (text, params) =>
      Effect.tryPromise({
        try: async () =>
          (
            await db.query<unknown[]>(text, [...params], {
              rowMode: "array",
            })
          ).rows,
        catch: queryError,
      });
    const command = (text: string) => execute(text, [], undefined);
    let cursorId = 0;
    const connection: Connection = {
      execute,
      executeUnprepared: execute,
      executeRaw: (text, params) =>
        Effect.tryPromise({
          try: () => db.query(text, [...params]),
          catch: queryError,
        }),
      executeStream: (text, params, transform) =>
        Stream.unwrap(
          Effect.gen(function* () {
            // Either the statement or its caller already holds the session lease.
            const ownsTransaction = !db.isInTransaction();
            const cursor = `query_rows_${++cursorId}`;
            const declare = execute(
              `DECLARE ${cursor} NO SCROLL CURSOR FOR ${text}`,
              params,
              undefined,
            );
            if (ownsTransaction) {
              yield* Effect.acquireRelease(command("BEGIN"), () =>
                command("ROLLBACK").pipe(Effect.orDie),
              );
              yield* declare;
            } else {
              yield* Effect.acquireRelease(declare, () =>
                command(`CLOSE ${cursor}`).pipe(
                  Effect.catch((error) => {
                    const cause = error.reason.cause;
                    // A failed fetch leaves cursor cleanup to the caller's rollback.
                    return cause instanceof messages.DatabaseError &&
                      cause.code === "25P02"
                      ? Effect.void
                      : Effect.die(error);
                  }),
                ),
              );
            }
            return Stream.paginate(0, () =>
              command(`FETCH FORWARD 1 FROM ${cursor}`).pipe(
                Effect.map(
                  (rows) =>
                    [
                      transform ? transform(rows) : rows,
                      rows.length ? Option.some(0) : Option.none(),
                    ] as const,
                ),
              ),
            );
          }),
        ),
      executeValues,
      executeValuesUnprepared: executeValues,
    };
    const lease = Semaphore.makeUnsafe(1);
    const sql = yield* SqlClient.make({
      driver: "pg",
      spanAttributes: [],
      compiler,
      acquirer: lease.takeScoped(1).pipe(Effect.as(connection)),
    });
    return { db, sql };
  }).pipe(Effect.provide(Reactivity.layer));
