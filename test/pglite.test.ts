import assert from "node:assert/strict";
import { test } from "node:test";
import { Effect, Stream } from "effect";
import { Compute, Q, Scalar, postgresCapabilities } from "../src/index.js";
import { makeDatabase } from "./database.js";

const setup = Effect.gen(function* () {
  const { sql } = yield* makeDatabase;
  const compute = Compute.make(sql, {
    database: "postgres",
    target: {
      id: "pglite",
      access: "read-only",
      capabilities: postgresCapabilities,
      domains: [{ domain: "local", database: "postgres" }],
    },
  });
  yield* sql.unsafe("CREATE TABLE items (id int4 PRIMARY KEY)");
  const items = Q.source("local", ["public", "items"], { id: Scalar.int4 });
  const plan = yield* compute.plan(
    Q.orderBy(Q.table(items), (row) => [Q.asc(row.id)]),
  );
  return {
    sql,
    stream: compute.stream(plan, {}),
    rows: sql.unsafe("SELECT id FROM items ORDER BY id"),
    cursors: sql.unsafe(
      "SELECT name FROM pg_catalog.pg_cursors WHERE name <> ''",
    ),
  };
});

test("ending an embedded stream early leaves its caller's writes available to commit", async () => {
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql, stream, rows, cursors } = yield* setup;
        yield* sql.withTransaction(
          Effect.gen(function* () {
            yield* sql.unsafe("INSERT INTO items VALUES (1), (2)");
            assert.deepEqual(
              yield* Stream.runCollect(stream.pipe(Stream.take(1))),
              [{ id: 1 }],
            );
            assert.deepEqual(yield* rows, [{ id: 1 }, { id: 2 }]);
            assert.deepEqual(yield* cursors, []);
            yield* sql.unsafe("INSERT INTO items VALUES (3)");
          }),
        );
        assert.deepEqual(yield* rows, [{ id: 1 }, { id: 2 }, { id: 3 }]);
      }),
    ),
  );
});

test("overlapping embedded streams leave rollback to their caller", async () => {
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql, stream, rows, cursors } = yield* setup;
        const transaction = sql.withTransaction(
          Effect.gen(function* () {
            yield* sql.unsafe("INSERT INTO items VALUES (1), (2)");
            const overlap = stream.pipe(
              Stream.mapEffect((outer) =>
                Stream.runCollect(stream).pipe(
                  Effect.map((inner) => ({ outer, inner })),
                ),
              ),
            );
            assert.deepEqual(yield* Stream.runCollect(overlap), [
              { outer: { id: 1 }, inner: [{ id: 1 }, { id: 2 }] },
              { outer: { id: 2 }, inner: [{ id: 1 }, { id: 2 }] },
            ]);
            assert.deepEqual(yield* cursors, []);
            assert.deepEqual(yield* rows, [{ id: 1 }, { id: 2 }]);
            yield* sql.unsafe("INSERT INTO items VALUES (3)");
            return yield* Effect.fail("rollback requested");
          }),
        );
        assert.equal(yield* Effect.flip(transaction), "rollback requested");
        assert.deepEqual(yield* rows, []);
      }),
    ),
  );
});

test("an embedded stream preserves the SQL error when a fetch aborts its caller's transaction", async () => {
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql, rows } = yield* setup;
        const error = yield* Effect.flip(
          sql.withTransaction(
            Effect.gen(function* () {
              yield* sql.unsafe("INSERT INTO items VALUES (0)");
              yield* Stream.runDrain(
                sql.unsafe("SELECT 1 / id FROM items").stream,
              );
            }),
          ),
        );
        assert.equal(error._tag, "SqlError");
        assert.match(String(error.reason.cause), /division by zero/);
        assert.deepEqual(yield* rows, []);
      }),
    ),
  );
});
