import assert from "node:assert/strict";
import { test } from "node:test";
import { Effect, Schema, SchemaTransformation, Stream } from "effect";
import * as Compute from "../src/compute.js";
import * as Q from "../src/query.js";
import * as Scalar from "../src/scalar.js";
import { postgresCapabilities } from "../src/planner.js";
import { makeDatabase } from "./database.js";

const setup = Effect.gen(function* () {
  const { sql } = yield* makeDatabase;
  const compute = Compute.make(sql, {
    database: "postgres",
    target: {
      id: "numeric",
      access: "read-write",
      domains: [{ domain: "local", database: "postgres" }],
      capabilities: postgresCapabilities,
    },
  });
  return { sql, compute };
});

const applicationDecimal = Scalar.make(
  "numeric",
  Schema.String.pipe(
    Schema.decodeTo(
      Schema.Struct({ decimal: Schema.String }),
      SchemaTransformation.transform({
        decode: (decimal) => ({ decimal }),
        encode: (value) => value.decimal,
      }),
    ),
  ),
);

test("numeric round-trips exact decimal strings, scale, null and PostgreSQL specials", async () => {
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { compute } = yield* setup;
        const values = [
          "90071992547409931234567890.1234567890123456789000",
          "0.00000000000000000000000000000100",
          "-0.00",
          "+001.2300e+2",
          " .5 ",
          "1.",
          "NaN",
          "nan",
          "Infinity",
          "+inf",
          "-Infinity",
          null,
        ];
        const query = Q.values(
          { n: Scalar.nullable(Scalar.numeric) },
          values.map((n) => ({ n })),
        );
        const plan = yield* compute.plan(query);
        const expected = [
          values[0],
          values[1],
          "0.00",
          "123.00",
          "0.5",
          "1",
          "NaN",
          "NaN",
          "Infinity",
          "Infinity",
          "-Infinity",
          null,
        ].map((n) => ({ n }));
        assert.deepEqual(yield* compute.execute(plan, {}), expected);
        assert.deepEqual(
          yield* Stream.runCollect(compute.stream(plan, {})),
          expected,
        );
        const prepared = yield* compute.prepare(plan);
        assert.deepEqual(yield* prepared.execute({}), expected);
      }),
    ),
  );
});

test("numeric sorting, equality and grouping use PostgreSQL numeric storage", async () => {
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { compute } = yield* setup;
        const values = Q.values({ n: Scalar.numeric }, [
          { n: "10.00" },
          { n: "2.00" },
          { n: "2" },
        ]);
        const grouped = Q.groupCount(values, (row) => ({ n: row.n }), "count");
        const ordered = Q.orderBy(grouped, (row) => [Q.asc(row.n)]);
        assert.deepEqual(yield* compute.run(ordered), [
          { n: "2.00", count: 2n },
          { n: "10.00", count: 1n },
        ]);
        const query = Q.where(ordered, (row) =>
          Q.eq(row.n, Q.param("n", Scalar.numeric)),
        );
        const plan = yield* compute.plan(query);
        assert.deepEqual(yield* compute.execute(plan, { n: "02e0" }), [
          { n: "2.00", count: 2n },
        ]);
        const prepared = yield* compute.prepare(plan);
        assert.deepEqual(yield* prepared.execute({ n: "2.0000" }), [
          { n: "2.00", count: 2n },
        ]);
      }),
    ),
  );
});

test("numeric fixture keys reject SQL-equal spellings without changing scale", async () => {
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { compute } = yield* setup;
        for (const [left, right] of [
          ["1", "1.0"],
          ["-0", "0.00"],
          ["+001.2300e+2", "123"],
          [".0001", "1e-4"],
          ["NaN", "nan"],
          ["+inf", "Infinity"],
          ["-inf", "-Infinity"],
        ] as const) {
          const query = Q.values(
            { n: Scalar.numeric },
            [{ n: left }, { n: right }],
            [["n"]],
          );
          const plan = yield* compute.plan(query);
          const failure = yield* Effect.flip(compute.execute(plan, {}));
          assert.ok(failure instanceof Compute.ExecutionError);
          assert.equal(failure.reason, "Input");
          assert.match(failure.message, /Duplicate fixture key/);
        }
        const distinct = Q.values(
          { n: Scalar.numeric },
          [{ n: "1.00" }, { n: "1.00000000000000000000000000001" }],
          [["n"]],
        );
        assert.deepEqual(yield* compute.run(distinct), [
          { n: "1.00" },
          { n: "1.00000000000000000000000000001" },
        ]);
      }),
    ),
  );
});

test("numeric custom codecs encode, decode and validate their wire strings", async () => {
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { compute } = yield* setup;
        const value = { decimal: "9007199254740993.0100" };
        const query = Q.select(Q.values({}, [{}]), () => ({
          n: Q.param("amount", applicationDecimal),
        }));
        const plan = yield* compute.plan(query);
        assert.deepEqual(yield* compute.exactlyOne(plan, { amount: value }), {
          n: value,
        });
        yield* Effect.scoped(
          Effect.gen(function* () {
            const prepared = yield* compute.prepare(plan);
            assert.deepEqual(yield* prepared.execute({ amount: value }), [
              { n: value },
            ]);
          }),
        );
        for (const decimal of ["", ".", "1e", "0x10", "1; SELECT 1", "-NaN"]) {
          const failure = yield* Effect.flip(
            compute.execute(plan, { amount: { decimal } }),
          );
          assert.ok(failure instanceof Compute.ExecutionError);
          assert.equal(failure.reason, "Input");
        }
        const duplicate = Q.values(
          { n: applicationDecimal },
          [{ n: { decimal: "1.00" } }, { n: { decimal: "1e0" } }],
          [["n"]],
        );
        assert.ok(
          (yield* Effect.flip(compute.run(duplicate))) instanceof
            Compute.ExecutionError,
        );
      }),
    ),
  );
});

test("numeric rejects JS numbers and malformed decimals at schema boundaries", () => {
  const decode = Schema.decodeUnknownSync(Scalar.numeric.schema);
  for (const value of [
    1,
    Number.NaN,
    Infinity,
    1n,
    "",
    ".",
    "1e",
    "0x10",
    "-NaN",
  ])
    assert.throws(() => decode(value));
  // @ts-expect-error Numeric input is exact decimal text.
  Q.values({ n: Scalar.numeric }, [{ n: 1 }]);
  // @ts-expect-error Numeric wire codecs cannot encode JS numbers.
  Scalar.make("numeric", Schema.Number);
});

test("physical numeric columns, aggregate outputs and insert returning remain exact", async () => {
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql, compute } = yield* setup;
        yield* sql.unsafe("CREATE TABLE amounts (n numeric NOT NULL)");
        const amounts = Q.source("local", ["public", "amounts"], {
          n: Scalar.numeric,
        });
        const insert = Q.insertInto(
          amounts,
          Q.values({ n: Scalar.numeric }, [
            { n: "9007199254740993.2500" },
            { n: "9007199254740993.7500" },
          ]),
          (row) => ({ n: row.n }),
        );
        assert.deepEqual(
          yield* compute.execute(yield* compute.plan(insert), {}),
          [{ n: "9007199254740993.2500" }, { n: "9007199254740993.7500" }],
        );
        const ordered = Q.orderBy(Q.table(amounts), (row) => [Q.asc(row.n)]);
        assert.deepEqual(yield* compute.run(ordered), [
          { n: "9007199254740993.2500" },
          { n: "9007199254740993.7500" },
        ]);
        yield* sql.unsafe(
          "CREATE TABLE totals (total numeric NOT NULL, average numeric NOT NULL)",
        );
        yield* sql.unsafe(
          "INSERT INTO totals SELECT sum(n), avg(n) FROM amounts",
        );
        yield* sql.unsafe(
          "INSERT INTO totals SELECT sum(n), avg(n) FROM (VALUES (9007199254740993::bigint), (9007199254740995::bigint)) counts(n)",
        );
        const totals = Q.source("local", ["public", "totals"], {
          total: Scalar.numeric,
          average: Scalar.numeric,
        });
        const plan = yield* compute.plan(
          Q.orderBy(Q.table(totals), (row) => [Q.asc(row.total)]),
        );
        const expected = [
          {
            total: "18014398509481987.0000",
            average: "9007199254740993.5000",
          },
          {
            total: "18014398509481988",
            average: "9007199254740994.0000",
          },
        ];
        assert.deepEqual(yield* compute.execute(plan, {}), expected);
        const prepared = yield* compute.prepare(plan);
        assert.deepEqual(yield* prepared.execute({}), expected);
      }),
    ),
  );
});
