import assert from "node:assert/strict";
import { test } from "node:test";
import {
  Deferred,
  Effect,
  Exit,
  Fiber,
  Schema,
  SchemaTransformation,
  Scope,
  Stream,
} from "effect";
import { PgClient } from "@effect/sql-pg";
import * as Reactivity from "effect/reactivity/Reactivity";
import * as SqlClient from "effect/sql/SqlClient";
import * as Compute from "../src/compute.js";
import * as Q from "../src/query.js";
import * as Scalar from "../src/scalar.js";
import { postgresCapabilities } from "../src/planner.js";
import { makeDatabase } from "./database.js";

const run = <A, E>(effect: Effect.Effect<A, E>) => Effect.runPromise(effect);

const setup = Effect.gen(function* () {
  const { sql, db } = yield* makeDatabase;
  const [current] = yield* sql.unsafe<{ name: string }>(
    "SELECT current_database() AS name",
  );
  if (!current) return yield* Effect.die("No current database");
  const config = {
    database: current.name,
    target: {
      id: "test",
      access: "read-only" as const,
      domains: [],
      capabilities: postgresCapabilities,
    },
  };
  return { sql, db, config, compute: Compute.make(sql, config) };
});

test("prepared queries retain parameters in discarded projections and sort keys", async () => {
  const rows = Q.values({ id: Scalar.int4 }, [{ id: 2 }, { id: 1 }]);
  const labeled = Q.select(rows, (row) => ({
    id: row.id,
    label: Q.param("label", Scalar.text),
  }));
  const ids = Q.select(labeled, (row) => ({ id: row.id }));
  const byFlag = Q.orderBy(ids, (row) => [
    Q.asc(Q.eq(row.id, Q.param("flaggedId", Scalar.int4))),
  ]);
  const query = Q.orderBy(byFlag, (row) => [Q.asc(row.id)]);
  await run(
    Effect.scoped(
      Effect.gen(function* () {
        const { compute } = yield* setup;
        const plan = yield* compute.plan(query);
        const handle = yield* compute.prepare(plan);
        assert.deepEqual(
          yield* handle.execute({ label: "unused", flaggedId: 2 }),
          [{ id: 1 }, { id: 2 }],
        );
      }),
    ),
  );
});

test("prepared resources execute safely and fail after scope closure", async () => {
  await run(
    Effect.scoped(
      Effect.gen(function* () {
        const { compute } = yield* setup;
        const name = Q.param("name", Scalar.text);
        const query = Q.where(
          Q.values({ name: Scalar.text }, [
            { name: "O'Reilly \\books" },
            { name: "other" },
          ]),
          (r) => Q.eq(r.name, name),
        );
        const plan = yield* compute.plan(query);
        const prepared = yield* Effect.scoped(
          Effect.gen(function* () {
            const handle = yield* compute.prepare(plan);
            assert.deepEqual(
              yield* handle.execute({ name: "O'Reilly \\books" }),
              [{ name: "O'Reilly \\books" }],
            );
            assert.deepEqual(yield* handle.execute({ name: "other" }), [
              { name: "other" },
            ]);
            return handle;
          }),
        );
        const closed = yield* Effect.result(
          prepared.execute({ name: "other" }),
        );
        assert.equal(closed._tag, "Failure");
        if (closed._tag === "Failure") {
          assert.ok(closed.failure instanceof Compute.ExecutionError);
          assert.equal(closed.failure.reason, "Closed");
        }
      }),
    ),
  );
});

test("execution, stream, plan ownership and cardinality", async () => {
  await run(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql, config, compute } = yield* setup;
        const query = Q.values({ n: Scalar.int4 }, [{ n: 1 }, { n: 2 }]);
        const plan = yield* compute.plan(query);
        assert.equal(plan.explanation.database, config.database);
        assert.equal(plan.explanation.access, "read-only");
        assert.deepEqual(yield* compute.execute(plan, {}), [
          { n: 1 },
          { n: 2 },
        ]);
        assert.deepEqual(
          Array.from(yield* Stream.runCollect(compute.stream(plan, {}))),
          [{ n: 1 }, { n: 2 }],
        );
        assert.equal(
          (yield* Effect.result(compute.exactlyOne(plan, {})))._tag,
          "Failure",
        );
        assert.equal(
          (yield* Effect.result(Compute.make(sql, config).execute(plan, {})))
            ._tag,
          "Failure",
        );
      }),
    ),
  );
});

test("run plans and executes one-off reads with or without parameters", async () => {
  await run(
    Effect.scoped(
      Effect.gen(function* () {
        const { compute } = yield* setup;
        const rows = Q.values({ n: Scalar.int4 }, [{ n: 1 }, { n: 2 }]);
        const n = Q.param("n", Scalar.int4);
        const matching = Q.where(rows, (row) => Q.eq(row.n, n));

        assert.deepEqual(yield* compute.run(rows), [{ n: 1 }, { n: 2 }]);
        assert.deepEqual(yield* compute.run(matching, { n: 2 }), [{ n: 2 }]);
      }),
    ),
  );
});

test("interruption deallocates the prepared statement and releases its connection", async () => {
  await run(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql, compute } = yield* setup;
        const plan = yield* compute.plan(
          Q.values({ n: Scalar.int4 }, [{ n: 1 }]),
        );
        const ready = yield* Deferred.make<void>();
        const fiber = yield* Effect.forkChild(
          Effect.scoped(
            Effect.gen(function* () {
              yield* compute.prepare(plan);
              yield* Deferred.succeed(ready, undefined);
              return yield* Effect.never;
            }),
          ),
        );
        yield* Deferred.await(ready);
        yield* Fiber.interrupt(fiber);
        const rows = yield* sql.unsafe<{ count: number }>(
          "SELECT count(*)::int4 AS count FROM pg_prepared_statements WHERE name LIKE 'effect_query_%'",
        );
        assert.equal(rows[0]?.count, 0);
        assert.deepEqual(yield* compute.execute(plan, {}), [{ n: 1 }]);
        assert.deepEqual(
          Array.from(
            yield* Stream.runCollect(
              compute.stream(plan, {}).pipe(Stream.take(1)),
            ),
          ),
          [{ n: 1 }],
        );
        const cursors = yield* sql.unsafe<{ count: number }>(
          "SELECT count(*)::int4 AS count FROM pg_catalog.pg_cursors WHERE name <> ''",
        );
        assert.equal(cursors[0]?.count, 0);
      }),
    ),
  );
});

test("prepared execution handles many parameters and validates fixture keys", async () => {
  await run(
    Effect.scoped(
      Effect.gen(function* () {
        const { compute } = yield* setup;
        const rows = Array.from({ length: 120 }, (_, n) => ({ n }));
        const plan = yield* compute.plan(
          Q.values({ n: Scalar.int4 }, rows, [["n"]]),
        );
        const result = yield* Effect.scoped(
          Effect.gen(function* () {
            const handle = yield* compute.prepare(plan);
            return yield* handle.execute({});
          }),
        );
        assert.deepEqual(result, rows);
        const duplicate = yield* compute.plan(
          Q.values({ n: Scalar.int4 }, [{ n: 1 }, { n: 1 }], [["n"]]),
        );
        assert.equal(
          (yield* Effect.result(compute.execute(duplicate, {})))._tag,
          "Failure",
        );
      }),
    ),
  );
});

test("parameters must be own properties and satisfy their codec", async () => {
  await run(
    Effect.scoped(
      Effect.gen(function* () {
        const { compute } = yield* setup;
        const param = Q.param("name", Scalar.text);
        const plan = yield* compute.plan(
          Q.where(Q.values({ name: Scalar.text }, [{ name: "x" }]), (r) =>
            Q.eq(r.name, param),
          ),
        );
        const inherited: { name: string } = Object.create({ name: "x" });
        assert.equal(
          (yield* Effect.result(compute.execute(plan, inherited)))._tag,
          "Failure",
        );
        assert.equal(
          (yield* Effect.result(
            compute.execute(plan, { name: 7 } as unknown as { name: string }),
          ))._tag,
          "Failure",
        );
      }),
    ),
  );
});

test("invalid database values fail decoding", async () => {
  await run(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql, config } = yield* setup;
        yield* sql.unsafe("CREATE TABLE names (name text NOT NULL)");
        yield* sql.unsafe("INSERT INTO names VALUES ('unexpected')");
        const compute = Compute.make(sql, {
          ...config,
          target: {
            ...config.target,
            domains: [{ domain: "main", database: config.database }],
          },
        });
        const source = Q.source("main", ["public", "names"], {
          name: Scalar.make("text", Schema.Literal("expected")),
        });
        const plan = yield* compute.plan(Q.table(source));
        const result = yield* Effect.result(compute.execute(plan, {}));
        assert.equal(result._tag, "Failure");
        if (result._tag === "Failure") {
          assert.ok(result.failure instanceof Compute.ExecutionError);
          assert.equal(result.failure.reason, "Decode");
        }
        yield* sql.unsafe(
          "INSERT INTO names VALUES ('another unexpected value')",
        );
        const count = yield* Effect.flip(compute.exactlyOne(plan, {}));
        assert.ok(
          count instanceof Compute.CardinalityError && count.actual === 2,
        );
      }),
    ),
  );
});

test("text encoding rejects NUL and malformed UTF-16", async () => {
  await run(
    Effect.scoped(
      Effect.gen(function* () {
        const { compute } = yield* setup;
        for (const value of ["nul\0byte", "\ud800"]) {
          const plan = yield* compute.plan(
            Q.values({ text: Scalar.text }, [{ text: value }]),
          );
          const result = yield* Effect.result(compute.execute(plan, {}));
          assert.equal(result._tag, "Failure");
          if (result._tag === "Failure") {
            assert.ok(result.failure instanceof Compute.ExecutionError);
            assert.equal(result.failure.reason, "Input");
          }
        }
      }),
    ),
  );
});

test("prepared cleanup failure is surfaced", async () => {
  await run(
    Effect.scoped(
      Effect.gen(function* () {
        const { db, compute } = yield* setup;
        const plan = yield* compute.plan(
          Q.values({ n: Scalar.int4 }, [{ n: 1 }]),
        );
        const exit = yield* Effect.exit(
          Effect.scoped(
            Effect.gen(function* () {
              yield* compute.prepare(plan);
              const rows = yield* Effect.promise(() =>
                db.query<{ name: string }>(
                  "SELECT name FROM pg_prepared_statements WHERE name LIKE 'effect_query_%'",
                ),
              );
              const name = rows.rows[0]?.name;
              assert.ok(name && /^effect_query_\d+$/.test(name));
              yield* Effect.promise(() => db.query(`DEALLOCATE ${name}`));
            }),
          ),
        );
        assert.ok(Exit.isFailure(exit));
      }),
    ),
  );
});

test("failed preparation releases the reserved connection before its caller scope exits", async () => {
  await run(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql, config } = yield* setup;
        yield* sql.unsafe("CREATE TABLE removed (id int4 NOT NULL)");
        const compute = Compute.make(sql, {
          ...config,
          target: {
            ...config.target,
            domains: [{ domain: "main", database: config.database }],
          },
        });
        const stale = yield* compute.plan(
          Q.table(Q.source("main", ["public", "removed"], { id: Scalar.int4 })),
        );
        yield* sql.unsafe("DROP TABLE removed");
        assert.equal(
          (yield* Effect.flip(compute.prepare(stale)))._tag,
          "SqlError",
        );
        const rows = yield* sql
          .unsafe("SELECT 1 AS n")
          .pipe(Effect.timeout("1 second"));
        assert.deepEqual(rows, [{ n: 1 }]);
      }),
    ),
  );
});

test("closing a parallel scope waits for active prepared use and interruption releases it", async () => {
  await run(
    Effect.scoped(
      Effect.gen(function* () {
        const { compute, db } = yield* setup;
        const decoding = yield* Deferred.make<void>();
        const column = Scalar.make(
          "text",
          Schema.String.pipe(
            Schema.decodeTo(
              Schema.String,
              SchemaTransformation.transformEffect({
                decode: () =>
                  Deferred.succeed(decoding, undefined).pipe(
                    Effect.andThen(Effect.never),
                  ),
                encode: (input: string) => Effect.succeed(input),
              }),
            ),
          ),
        );
        const plan = yield* compute.plan(
          Q.values({ word: column }, [{ word: "one" }]),
        );
        const caller = yield* Scope.fork(yield* Effect.scope, "parallel");
        const closing = yield* Deferred.make<void>();
        yield* Scope.addFinalizer(caller, Deferred.succeed(closing, undefined));
        const prepared = yield* Scope.provide(compute.prepare(plan), caller);
        const active = yield* Effect.forkChild(prepared.execute({}));
        yield* Deferred.await(decoding);
        const finalizer = yield* Effect.forkChild(
          Scope.close(caller, Exit.void),
        );
        yield* Deferred.await(closing);
        const handles = () =>
          Effect.promise(() =>
            db.query(
              "SELECT name FROM pg_prepared_statements WHERE name LIKE 'effect_query_%'",
            ),
          );
        assert.equal((yield* handles()).rows.length, 1);
        yield* Fiber.interrupt(active);
        yield* Fiber.join(finalizer);
        assert.equal((yield* handles()).rows.length, 0);
        const error = yield* Effect.flip(prepared.execute({}));
        assert.ok(
          error instanceof Compute.ExecutionError && error.reason === "Closed",
        );
      }),
    ),
  );
});

test("preparing inside a transaction fails before acquiring a second lease", async () => {
  await run(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql, compute } = yield* setup;
        const plan = yield* compute.plan(
          Q.values({ id: Scalar.int4 }, [{ id: 1 }]),
        );
        yield* sql.withTransaction(
          Effect.gen(function* () {
            assert.deepEqual(yield* compute.exactlyOne(plan, {}), { id: 1 });
            const failure = yield* Effect.flip(compute.prepare(plan)).pipe(
              Effect.timeout("2 seconds"),
            );
            assert.ok(
              failure instanceof Compute.ExecutionError &&
                failure.reason === "SessionConflict",
            );
          }),
        );
      }),
    ),
  );
});

test("a prepared handle rejects use inside another session's transaction", async () => {
  await run(
    Effect.scoped(
      Effect.gen(function* () {
        const first = yield* setup;
        const second = yield* makeDatabase;
        const clients = [first.sql, second.sql] as const;
        let next = 0;
        const sql = yield* SqlClient.make({
          driver: "pg",
          compiler: PgClient.makeCompiler(),
          spanAttributes: [],
          acquirer: Effect.suspend(() => {
            const client = clients[next++ % 2 === 0 ? 0 : 1];
            return client.reserve;
          }),
        }).pipe(Effect.provide(Reactivity.layer));
        const compute = Compute.make(sql, first.config);
        const plan = yield* compute.plan(
          Q.values({ id: Scalar.int4 }, [{ id: 42 }]),
        );
        const handle = yield* compute.prepare(plan);
        const failure = yield* sql
          .withTransaction(Effect.flip(handle.execute({})))
          .pipe(Effect.timeout("2 seconds"));
        assert.ok(
          failure instanceof Compute.ExecutionError &&
            failure.reason === "SessionConflict",
        );
        assert.deepEqual(yield* handle.execute({}), [{ id: 42 }]);
      }),
    ),
  );
});

test("inserts use defaults for omitted columns and accept an int8 limit", async () => {
  await run(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql, config } = yield* setup;
        const writer = Compute.make(sql, {
          ...config,
          target: {
            ...config.target,
            access: "read-write",
            domains: [{ domain: "local", database: config.database }],
          },
        });
        yield* sql.unsafe(
          "CREATE TABLE totals (id int4 NOT NULL, label text NOT NULL DEFAULT 'generated')",
        );
        const target = Q.source("local", ["public", "totals"], {
          id: Scalar.int4,
          label: Scalar.text,
        });
        const rows = Q.values({ id: Scalar.int4 }, [{ id: 2 }, { id: 1 }]);
        const input = Q.take(
          Q.orderBy(rows, (row) => [Q.asc(row.id)]),
          Q.param("limit", Scalar.int8),
        );
        const plan = yield* writer.plan(
          Q.insertInto(target, input, (row) => row),
        );
        assert.deepEqual(yield* writer.execute(plan, { limit: 1n }), [
          { id: 1, label: "generated" },
        ]);
      }),
    ),
  );
});

test("writes check their result contract before commit and roll back failed nested assertions", async () => {
  await run(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql, config } = yield* setup;
        const writer = Compute.make(sql, {
          ...config,
          target: {
            ...config.target,
            access: "read-write",
            domains: [{ domain: "local", database: config.database }],
          },
        });
        yield* sql.unsafe("CREATE TABLE totals (id int4 NOT NULL)");
        const target = Q.source("local", ["public", "totals"], {
          id: Scalar.int4,
        });
        const input = Q.values(target.fields, [{ id: 10 }, { id: 20 }]);
        const readIds = sql.unsafe<{ id: number }>(
          "SELECT id FROM totals ORDER BY id",
        );
        const insert = Q.insertInto(target, input);
        const returningInsert = Q.insertInto(target, input, (row) => row);
        const command = yield* writer.plan(insert);
        const returned = yield* writer.plan(returningInsert);

        const runFailure = yield* Effect.flip(
          // @ts-expect-error The one-off shortcut accepts reads.
          writer.run<typeof input>(returningInsert),
        );
        assert.ok(
          runFailure instanceof Compute.ExecutionError &&
            runFailure.reason === "Operation",
        );
        assert.deepEqual(yield* readIds, []);

        const rejected = yield* Effect.flip(
          // @ts-expect-error A command has no result row to assert.
          writer.exactlyOne<typeof input>(command, {}),
        );
        assert.ok(
          rejected instanceof Compute.ExecutionError &&
            rejected.reason === "Operation",
        );
        assert.deepEqual(yield* readIds, []);
        const unconsumed = yield* Effect.flip(
          // @ts-expect-error A returning write must finish decoding before commit.
          writer.write<typeof insert>(returned, {}),
        );
        assert.ok(
          unconsumed instanceof Compute.ExecutionError &&
            unconsumed.reason === "Operation",
        );
        // @ts-expect-error Only reads can stream.
        const invalidStream = writer.stream<typeof input>(returned, {});
        const streamFailure = yield* Effect.flip(
          Stream.runDrain(invalidStream),
        );
        assert.ok(
          streamFailure instanceof Compute.ExecutionError &&
            streamFailure.reason === "Operation",
        );
        const prepareFailure = yield* Effect.flip(
          // @ts-expect-error Prepared handles accept reads.
          writer.prepare<typeof input>(returned),
        );
        assert.ok(
          prepareFailure instanceof Compute.ExecutionError &&
            prepareFailure.reason === "Operation",
        );
        const assertFailed = Effect.flip(writer.exactlyOne(returned, {}));
        const mismatch = yield* assertFailed;
        assert.ok(
          mismatch instanceof Compute.CardinalityError && mismatch.actual === 2,
        );
        assert.deepEqual(yield* readIds, []);
        yield* sql.withTransaction(
          Effect.gen(function* () {
            yield* sql.unsafe("INSERT INTO totals VALUES (99)");
            const mismatch = yield* assertFailed;
            assert.ok(
              mismatch instanceof Compute.CardinalityError &&
                mismatch.actual === 2,
            );
            assert.deepEqual(yield* readIds, [{ id: 99 }]);
          }),
        );
        assert.equal(yield* writer.write(command, {}), undefined);
        assert.deepEqual(yield* readIds, [{ id: 10 }, { id: 20 }, { id: 99 }]);

        const positive = Scalar.make(
          "int4",
          Schema.Int.check(Schema.isGreaterThan(0)),
        );
        const positiveTarget = Q.source("local", ["public", "totals"], {
          id: positive,
        });
        yield* sql.unsafe(`CREATE FUNCTION negative_id() RETURNS trigger LANGUAGE plpgsql
      AS $$ BEGIN NEW.id := -NEW.id; RETURN NEW; END $$`);
        yield* sql.unsafe(
          "CREATE TRIGGER negative_id BEFORE INSERT ON totals FOR EACH ROW EXECUTE FUNCTION negative_id()",
        );
        const invalid = yield* writer.plan(
          Q.insertInto(
            positiveTarget,
            Q.values(positiveTarget.fields, [{ id: 1 }]),
            (row) => row,
          ),
        );
        const decodeFailure = yield* Effect.flip(writer.execute(invalid, {}));
        assert.ok(
          decodeFailure instanceof Compute.ExecutionError &&
            decodeFailure.reason === "Decode",
        );
        assert.deepEqual(yield* readIds, [{ id: 10 }, { id: 20 }, { id: 99 }]);
      }),
    ),
  );
});
