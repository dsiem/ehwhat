import assert from "node:assert/strict";
import { test } from "node:test";
import { Effect, Schema, SchemaTransformation } from "effect";
import { CurrentTransformer } from "effect/sql/Statement";
import * as Compute from "../src/compute.js";
import * as Q from "../src/query.js";
import * as Scalar from "../src/scalar.js";
import { compile, postgresCapabilities } from "../src/planner.js";
import { makeDatabase } from "./database.js";

const fields = { id: Scalar.int4 };
const config = {
  database: "postgres",
  target: {
    id: "reports",
    access: "read-only",
    domains: [{ domain: "reports", database: "postgres" }],
    capabilities: postgresCapabilities,
  },
} as const;

test("repeated fixture definitions keep SQL and bound input proportional to the definition", async () => {
  const rows = Array.from({ length: 257 }, (_, id) => ({ id }));
  const base = Q.values(fields, rows);
  let query: typeof base = base;
  for (let i = 0; i < 8; i++) {
    query = Q.innerJoin(
      query,
      query,
      (l, r) => Q.eq(l.id, r.id),
      (l) => l,
    );
  }
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql } = yield* makeDatabase;
        const compute = Compute.make(sql, config);
        const plan = yield* compute.plan(query);
        assert.ok(
          plan.sql.length < 20_000,
          `SQL length was ${plan.sql.length}`,
        );
        assert.deepEqual(
          plan.explanation.definitions.map((d) => d.uses.length),
          Array(8).fill(2),
        );
        const actual = yield* compute.execute(plan, {});
        assert.deepEqual(
          actual.toSorted((a, b) => a.id - b.id),
          rows,
        );
      }),
    ),
  );
});

test("direct and provider uses share fixture parameters in either join order", () => {
  const rows = Array.from({ length: 32_768 }, (_, id) => ({ id }));
  const fixture = Q.values(fields, rows);
  const numbers = Q.relation("Numbers", fields);
  const provided = Q.provide(Q.from(numbers), Q.bind(numbers, fixture));

  for (const [left, right] of [
    [fixture, provided],
    [provided, fixture],
  ] as const) {
    const query = Q.innerJoin(
      left,
      right,
      (l, r) => Q.eq(l.id, r.id),
      (l) => l,
    );
    const result = compile(query.node, config.target);
    if (result._tag === "Failure") assert.fail(result.failure.message);
    assert.equal(result.success.arguments.length, rows.length);
    assert.deepEqual(
      result.success.explanation.definitions.map((d) => d.uses.length),
      [2],
    );
  }
});

test("repeating a provider with an unordered limit shares only its repeatable input", () => {
  const numbers = Q.relation("Numbers", fields);
  const fixture = Q.values(fields, [{ id: 1 }, { id: 2 }]);
  const labeled = Q.select(Q.from(numbers), (row) => ({
    id: row.id,
    label: Q.literal(Scalar.text, "fixture"),
  }));
  const chosen = Q.provide(
    Q.take(labeled, Q.literal(Scalar.int4, 1)),
    Q.bind(numbers, fixture),
  );
  const query = Q.innerJoin(
    chosen,
    chosen,
    (l, r) => Q.eq(l.id, r.id),
    (l) => l,
  );
  const result = compile(query.node, config.target);
  if (result._tag === "Failure") assert.fail(result.failure.message);
  assert.equal(result.success.arguments.length, 5);
  assert.equal(result.success.sql.match(/ LIMIT /g)?.length, 2);
});

test("a shared projection can reference a fixture first reused later in the join", async () => {
  const fixture = Q.values(fields, [{ id: 1 }, { id: 2 }]);
  const projected = Q.select(fixture, (row) => ({ id: row.id }));
  const join = (left: typeof fixture, right: typeof fixture) =>
    Q.innerJoin(
      left,
      right,
      (l, r) => Q.eq(l.id, r.id),
      (l) => l,
    );
  const query = join(join(projected, projected), fixture);
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql } = yield* makeDatabase;
        const compute = Compute.make(sql, config);
        const plan = yield* compute.plan(query);
        assert.equal(plan.explanation.definitions.length, 2);
        const rows = yield* compute.execute(plan, {});
        assert.deepEqual(
          rows.toSorted((a, b) => a.id - b.id),
          [{ id: 1 }, { id: 2 }],
        );
      }),
    ),
  );
});

test("sharing preserves lexical provider scope and per-use effectful encoding", async () => {
  const Logical = Q.relation("Numbers", fields);
  const logical = Q.from(Logical);
  const bound = (id: number) =>
    Q.provide(logical, Q.bind(Logical, Q.values(fields, [{ id }])));
  const twoScopes = Q.innerJoin(
    bound(1),
    bound(2),
    (l, r) => Q.eq(l.id, r.id),
    (l) => l,
  );
  let encodes = 0;
  const codec = Scalar.make(
    "int4",
    Schema.Int.pipe(
      Schema.decodeTo(
        Schema.Int,
        SchemaTransformation.transformEffect({
          encode: () => Effect.sync(() => ++encodes),
          decode: (n) => Effect.succeed(n),
        }),
      ),
    ),
  );
  const source = Q.values({ id: codec }, [{ id: 0 }]);
  const twice = Q.innerJoin(
    source,
    source,
    (l, r) => Q.eq(l.id, r.id),
    (l) => l,
  );
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql } = yield* makeDatabase;
        const compute = Compute.make(sql, config);
        assert.deepEqual(
          yield* compute.execute(yield* compute.plan(twoScopes), {}),
          [],
        );
        const plan = yield* compute.plan(twice);
        assert.deepEqual(yield* compute.execute(plan, {}), []);
        assert.equal(encodes, 2);
      }),
    ),
  );
});

test("catalog descriptions are shared within a plan and validate each declaration at its path", async () => {
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql } = yield* makeDatabase;
        yield* sql.unsafe("CREATE TABLE public.observed (id int4 NOT NULL)");
        const compute = Compute.make(sql, config);
        const scan = (shape: typeof fields) =>
          Q.table(Q.source("reports", ["public", "observed"], shape));
        const left = scan(fields);
        const join = (right: typeof left) =>
          Q.innerJoin(
            left,
            right,
            (l, r) => Q.eq(l.id, r.id),
            (l) => l,
          );
        let observations = 0;
        const inspect: NonNullable<typeof CurrentTransformer.Service> = (
          stmt,
        ) => {
          if (stmt.compile()[0].includes("pg_catalog.pg_attribute"))
            observations++;
          return Effect.succeed(stmt);
        };
        yield* compute
          .plan(join(scan(fields)))
          .pipe(Effect.provideService(CurrentTransformer, inspect));
        assert.equal(observations, 1);
        const extra = Q.table(
          Q.source("reports", ["public", "observed"], {
            ...fields,
            missing: Scalar.text,
          }),
        );
        const failed = yield* Effect.flip(
          compute
            .plan(join(extra))
            .pipe(Effect.provideService(CurrentTransformer, inspect)),
        );
        assert.equal(observations, 2);
        assert.equal(failed._tag, "CatalogError");
        if (failed._tag === "CatalogError") {
          assert.deepEqual(failed.path, ["Join", "right", "Table"]);
          assert.match(failed.message, /missing/);
        }
      }),
    ),
  );
});

test("reusing a physical read evaluates its PostgreSQL row policy at each scan", async () => {
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql } = yield* makeDatabase;
        yield* sql.unsafe("CREATE TABLE public.readings (id int4 NOT NULL)");
        yield* sql.unsafe("INSERT INTO public.readings VALUES (1)");
        yield* sql.unsafe("CREATE SEQUENCE observations");
        yield* sql.unsafe("CREATE ROLE reader");
        yield* sql.unsafe("GRANT SELECT ON readings TO reader");
        yield* sql.unsafe("GRANT USAGE ON observations TO reader");
        yield* sql.unsafe("ALTER TABLE readings ENABLE ROW LEVEL SECURITY");
        yield* sql.unsafe(
          "CREATE POLICY observation ON readings USING (nextval('observations') % 2 = 1)",
        );
        yield* sql.unsafe("SET ROLE reader");
        const compute = Compute.make(sql, config);
        const scan = Q.table(
          Q.source("reports", ["public", "readings"], fields),
        );
        const query = Q.innerJoin(
          scan,
          scan,
          (l, r) => Q.eq(l.id, r.id),
          (l) => l,
        );
        const plan = yield* compute.plan(query);
        assert.deepEqual(yield* compute.execute(plan, {}), []);
      }),
    ),
  );
});

test("an unused deep provider is left unresolved", () => {
  const base = Q.values(fields, [{ id: 1 }]);
  let unused = base;
  for (let depth = 0; depth < 20_000; depth++) {
    unused = Q.select(unused, (row) => ({ id: row.id }));
  }
  const query = Q.provide(base, Q.bind(Q.relation("Unused", fields), unused));
  const result = compile(query.node, config.target);
  assert.equal(result._tag, "Success");
  assert.deepEqual(result.success.explanation.definitions, []);
  assert.equal(result.success.arguments.length, 1);
});

test("only limits with a stable row choice share their result", () => {
  const values = Q.values(fields, [{ id: 2 }, { id: 1 }], [["id"]]);
  const limit = Q.literal(Scalar.int4, 1);
  const ordered = Q.orderBy(values, (row) => [Q.asc(row.id)]);
  for (const [q, canShare] of [
    [values, false],
    [ordered, true],
  ] as const) {
    const chosen = Q.take(q, limit);
    const query = Q.innerJoin(
      chosen,
      chosen,
      (l, r) => Q.eq(l.id, r.id),
      (l) => l,
    );
    const result = compile(query.node, config.target);
    assert.equal(result._tag, "Success");
    assert.equal(
      result.success.explanation.definitions.some(
        (d) => d.path.at(-1) === "Take",
      ),
      canShare,
    );
  }
});
