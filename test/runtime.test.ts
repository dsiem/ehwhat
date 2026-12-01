import assert from "node:assert/strict";
import { test } from "node:test";
import { Effect, pipe, Schema, Stream } from "effect";
import * as Compute from "../src/compute.js";
import * as Q from "../src/query.js";
import * as Scalar from "../src/scalar.js";
import { postgresCapabilities } from "../src/planner.js";
import { makeDatabase } from "./database.js";

const run = <A, E>(effect: Effect.Effect<A, E>) => Effect.runPromise(effect);

const setup = Effect.gen(function* () {
  const { sql } = yield* makeDatabase;
  const [current] = yield* sql.unsafe<{ name: string }>(
    "SELECT current_database() AS name",
  );
  if (!current) return yield* Effect.die("No current database");
  const config = {
    database: current.name,
    target: {
      id: "test",
      access: "read-only" as const,
      domains: [{ domain: "main", database: current.name }],
      capabilities: postgresCapabilities,
    },
  };
  return { sql, config, compute: Compute.make(sql, config) };
});

test("queries retain parameters in discarded projections and sort keys", async () => {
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
        assert.deepEqual(
          yield* compute.execute(plan, { label: "unused", flaggedId: 2 }),
          [{ id: 1 }, { id: 2 }],
        );
      }),
    ),
  );
});

test("a read plan uses the single connection before, during and after a rolled-back transaction", async () => {
  await run(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql, compute } = yield* setup;
        yield* sql.unsafe("CREATE TABLE names (name text NOT NULL)");
        const committed = "O'Reilly \\books";
        yield* sql.unsafe("INSERT INTO names VALUES ($1)", [committed]);
        const table = Q.source("main", ["public", "names"], {
          name: Scalar.text,
        });
        const plan = yield* compute.plan(
          Q.where(Q.table(table), (row) =>
            Q.eq(row.name, Q.param("name", Scalar.text)),
          ),
        );
        const read = (name: string) => compute.execute(plan, { name });
        assert.deepEqual(yield* read(committed), [{ name: committed }]);

        const transaction = sql.withTransaction(
          Effect.gen(function* () {
            yield* sql.unsafe("INSERT INTO names VALUES ('pending')");
            assert.deepEqual(yield* read("pending"), [{ name: "pending" }]);
            return yield* Effect.fail("rollback requested");
          }),
        );
        assert.equal(yield* Effect.flip(transaction), "rollback requested");
        assert.deepEqual(yield* read("pending"), []);
        assert.deepEqual(yield* read(committed), [{ name: committed }]);
      }).pipe(Effect.timeout("10 seconds")),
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
        const numbers = Q.relation("Numbers", rows.fields);
        const matching = pipe(
          Q.from(numbers),
          Q.where((row) => Q.eq(row.n, n)),
          Q.select((row) => ({ number: row.n })),
          Q.provide(Q.bind(numbers, rows)),
        );

        assert.deepEqual(yield* compute.run(rows), [{ n: 1 }, { n: 2 }]);
        assert.deepEqual(yield* compute.run(matching, { n: 2 }), [
          { number: 2 },
        ]);
      }),
    ),
  );
});

test("ending a stream early closes its cursor and releases the connection", async () => {
  await run(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql, compute } = yield* setup;
        const plan = yield* compute.plan(
          Q.values({ n: Scalar.int4 }, [{ n: 1 }]),
        );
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

test("execution handles many parameters and validates fixture keys", async () => {
  await run(
    Effect.scoped(
      Effect.gen(function* () {
        const { compute } = yield* setup;
        const rows = Array.from({ length: 120 }, (_, n) => ({ n }));
        const plan = yield* compute.plan(
          Q.values({ n: Scalar.int4 }, rows, [["n"]]),
        );
        assert.deepEqual(yield* compute.execute(plan, {}), rows);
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
        const { sql, compute } = yield* setup;
        yield* sql.unsafe("CREATE TABLE names (name text NOT NULL)");
        yield* sql.unsafe("INSERT INTO names VALUES ('unexpected')");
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

test("executing a stale plan surfaces the SQL error and releases its connection", async () => {
  await run(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql, compute } = yield* setup;
        yield* sql.unsafe("CREATE TABLE removed (id int4 NOT NULL)");
        const stale = yield* compute.plan(
          Q.table(Q.source("main", ["public", "removed"], { id: Scalar.int4 })),
        );
        yield* sql.unsafe("DROP TABLE removed");
        assert.equal(
          (yield* Effect.flip(compute.execute(stale, {})))._tag,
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
