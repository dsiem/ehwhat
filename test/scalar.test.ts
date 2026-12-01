import assert from "node:assert/strict";
import { test } from "node:test";
import { Effect, Option, Schema, SchemaTransformation } from "effect";
import * as Compute from "../src/compute.js";
import * as Q from "../src/query.js";
import * as Scalar from "../src/scalar.js";
import { postgresCapabilities } from "../src/planner.js";
import { makeDatabase } from "./database.js";

test("SQL null survives custom codecs in outer joins and nullable parameters", async () => {
  const recovered = Scalar.make(
    "text",
    Schema.String.pipe(
      Schema.catchDecoding(() => Effect.succeed(Option.some("fallback"))),
    ),
  );
  const sentinel = Scalar.make(
    "text",
    Schema.String.pipe(
      Schema.decodeTo(
        Schema.Null,
        SchemaTransformation.transform({
          decode: () => null,
          encode: () => "missing",
        }),
      ),
    ),
  );
  const optional = Scalar.nullable(sentinel);
  const repeated = Scalar.nullable(optional);
  assert.equal(repeated, optional);
  const query = Q.leftJoin(
    Q.values({}, [{}]),
    Q.values({ label: recovered }, []),
    () => Q.literal(Scalar.bool, true),
    (_, right) => ({
      label: right.label,
      absent: Q.isNull(right.label),
      optional: Q.isNull(Q.param("optional", repeated)),
      encoded: Q.reinterpret(Q.param("sentinel", sentinel), Scalar.text),
    }),
  );
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql } = yield* makeDatabase;
        const compute = Compute.make(sql, {
          database: "postgres",
          target: {
            id: "nullable-codecs",
            access: "read-only",
            domains: [],
            capabilities: postgresCapabilities,
          },
        });
        assert.deepEqual(
          yield* compute.run(query, { optional: null, sentinel: null }),
          [{ label: null, absent: true, optional: true, encoded: "missing" }],
        );
      }),
    ),
  );
});

test("built-in and custom int8 codecs round-trip PostgreSQL decimal text without precision loss", async () => {
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql } = yield* makeDatabase;
        const compute = Compute.make(sql, {
          database: "postgres",
          target: {
            id: "reports",
            access: "read-only",
            domains: [],
            capabilities: postgresCapabilities,
          },
        });
        const exact = 9_007_199_254_740_993n;
        const counts = Q.values(
          {
            numeric: Scalar.int8,
            applicationText: Scalar.make("int8", Schema.String),
          },
          [{ numeric: exact, applicationText: exact.toString() }],
        );
        const plan = yield* compute.plan(counts);
        assert.deepEqual(yield* compute.exactlyOne(plan, {}), {
          numeric: exact,
          applicationText: exact.toString(),
        });
      }),
    ),
  );
});

test("bind, equality and insert preserve the application meaning of Boolean fields", async () => {
  const flipped = Scalar.make(
    "boolean",
    Schema.Boolean.pipe(
      Schema.decodeTo(
        Schema.Boolean,
        SchemaTransformation.transform({
          encode: (value) => !value,
          decode: (value) => !value,
        }),
      ),
    ),
  );
  const fixture = Q.values({ active: flipped }, [{ active: true }]);
  const logical = Q.relation("Flags", { active: Scalar.bool });
  const physical = Q.source("local", ["public", "flags"], logical.fields);
  // @ts-expect-error JavaScript callers can supply mismatched representations.
  const unconverted = Q.provide(Q.from(logical), Q.bind(logical, fixture));
  const truth = Q.literal(Scalar.bool, true);
  // @ts-expect-error JavaScript callers can compare incompatible stored values.
  const wrongFilter = Q.where(fixture, (row) => Q.eq(row.active, truth));
  // @ts-expect-error JavaScript callers can insert incompatible stored values.
  const wrongInsert = Q.insertInto(physical, fixture);

  const converted = Q.select(fixture, (row) => ({
    active: Q.eq(row.active, Q.literal(flipped, true)),
  }));
  const provider = Q.bind(logical, converted);
  const rawBits = Q.select(fixture, (row) => ({
    active: Q.reinterpret(row.active, Scalar.bool),
  }));
  const bitProvider = Q.bind(logical, rawBits);
  const filtered = Q.where(Q.from(logical), (row) => row.active);
  const field = Q.param("label", Scalar.text);
  const insert = Q.insertInto(physical, filtered, (row) => ({
    active: row.active,
    label: field,
  }));
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql } = yield* makeDatabase;
        yield* sql.unsafe("CREATE TABLE flags (active boolean NOT NULL)");
        const compute = Compute.make(sql, {
          database: "postgres",
          target: {
            id: "test",
            access: "read-write",
            domains: [{ domain: "local", database: "postgres" }],
            capabilities: postgresCapabilities,
          },
        });
        for (const [statement, reason] of [
          [unconverted, "IncompatibleBinding"],
          [wrongFilter, "InvalidExpression"],
          [wrongInsert, "InvalidInsert"],
        ] as const) {
          const error = yield* Effect.flip(compute.planDynamic(statement));
          assert.ok(error._tag === "PlanningError" && error.reason === reason);
        }
        const bits = Q.provide(Q.from(logical), bitProvider);
        assert.deepEqual(
          yield* compute.exactlyOne(yield* compute.plan(bits), {}),
          { active: false },
        );
        const bitFilter = yield* compute.plan(Q.provide(filtered, bitProvider));
        assert.deepEqual(yield* compute.execute(bitFilter, {}), []);
        const result = yield* compute.exactlyOne(
          yield* compute.plan(Q.provide(insert, provider)),
          { label: "saved" },
        );
        assert.deepEqual(result, { active: true, label: "saved" });
        const command = Q.provide(Q.insertInto(physical, filtered), provider);
        yield* compute.write(yield* compute.plan(command), {});
        assert.deepEqual(yield* sql.unsafe("SELECT active FROM flags"), [
          { active: true },
          { active: true },
        ]);
      }),
    ),
  );
});
