import assert from "node:assert/strict";
import { test } from "node:test";
import { Context, Effect, Layer, Schema, SchemaTransformation } from "effect";
import { SqlClient } from "effect/sql";
import { Compute, Provider, Q, Scalar, postgresCapabilities } from "ehwhat";
import {
  boundLeaderboard,
  fixtureLeaderboard,
  leaderboard,
  OrderRecords,
  Orders,
  ReportingCompute,
  runLeaderboard,
  tenantLeaderboard,
  UserRecords,
  Users,
} from "../examples/leaderboard.js";
import { checkPortableReport } from "./portable-report.js";
import { makeDatabase } from "./database.js";

const target = {
  id: "reports",
  access: "read-only",
  domains: [{ domain: "commerce", database: "postgres" }],
  capabilities: postgresCapabilities,
} as const;
const config = { target, database: "postgres" };

const users = [
  { id: 8, name: "Ravi", tenant: "west" },
  { id: 2, name: "Mei", tenant: "west" },
  { id: 3, name: "Ada", tenant: "east" },
  { id: 7, name: "Mara", tenant: "west" },
];
const orders = [
  { userId: 2, tenant: "west" },
  { userId: 8, tenant: "west" },
  { userId: 3, tenant: "east" },
  { userId: 8, tenant: "west" },
  { userId: 2, tenant: "east" },
  { userId: 7, tenant: "west" },
];
const westTopTwo = { tenantId: "west", limit: 2 };
const westRanking = [
  { userId: 8, name: "Ravi", orderCount: 2n },
  { userId: 2, name: "Mei", orderCount: 1n },
];

test("a portable report plans and executes on PostgreSQL", () =>
  Effect.runPromise(
    Effect.scoped(
      Effect.flatMap(makeDatabase, ({ sql }) =>
        checkPortableReport(Compute.make(sql, config)),
      ),
    ),
  ));

test("a named compute Layer runs the same tenant report over tables and VALUES", async () => {
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql } = yield* makeDatabase;
        yield* sql.unsafe(
          "CREATE TABLE users (id int4 PRIMARY KEY, name text NOT NULL, tenant text NOT NULL)",
        );
        yield* sql.unsafe(
          'CREATE TABLE orders ("userId" int4 NOT NULL, tenant text NOT NULL)',
        );
        for (const user of users)
          yield* sql.unsafe("INSERT INTO users VALUES ($1,$2,$3)", [
            user.id,
            user.name,
            user.tenant,
          ]);
        for (const order of orders)
          yield* sql.unsafe("INSERT INTO orders VALUES ($1,$2)", [
            order.userId,
            order.tenant,
          ]);
        const fixture = fixtureLeaderboard(users, orders);
        const live = Compute.layer(ReportingCompute, config).pipe(
          Layer.provide(Layer.succeed(SqlClient.SqlClient, sql)),
        );
        yield* Effect.gen(function* () {
          const compute = yield* ReportingCompute;
          assert.deepEqual(yield* runLeaderboard(westTopTwo), westRanking);
          const plan = yield* compute.plan(boundLeaderboard);
          const scheduled = Compute.make(sql, {
            ...config,
            target: { ...target, id: "scheduled" },
          });
          const secondPlan = yield* scheduled.plan(boundLeaderboard);
          assert.equal(secondPlan.explanation.target, "scheduled");
          assert.deepEqual(
            yield* scheduled.execute(secondPlan, westTopTwo),
            westRanking,
          );
          const fixturePlan = yield* compute.planDynamic(fixture);
          assert.deepEqual(
            yield* compute.execute(fixturePlan, westTopTwo),
            westRanking,
          );
          assert.deepEqual(
            yield* compute.execute(plan, { tenantId: "absent", limit: 1 }),
            [],
          );
          assert.deepEqual(
            yield* compute.execute(plan, { tenantId: "west", limit: 0 }),
            [],
          );
          assert.equal(plan.explanation.target, "reports");
          assert.deepEqual(
            plan.explanation.sources.map((s) => s.table[1]).sort(),
            ["orders", "users"],
          );
          assert.deepEqual(
            plan.explanation.parameters.map((p) => p.name).sort(),
            ["limit", "tenantId"],
          );
          assert.ok(
            plan.explanation.features.some(
              (f) => f.capability === "groupCount",
            ),
          );
          assert.deepEqual(
            plan.explanation.bindings.map((b) => b.relation).sort(),
            ["OrderRecords", "Orders", "UserRecords", "Users"],
          );
          assert.match(plan.sql, /GROUP BY/);
          for (const { sql } of [plan, fixturePlan]) {
            assert.equal(sql.match(/\bSELECT\b/g)?.length, 2, sql);
          }
          const missing = yield* Effect.flip(compute.planDynamic(leaderboard));
          assert.equal(missing._tag, "PlanningError");
          if (missing._tag === "PlanningError") {
            assert.equal(missing.reason, "UnresolvedRelation");
            assert.ok(missing.path.length > 0);
          }
          assert.equal(
            (yield* Effect.flip(
              compute.execute(plan, { tenantId: "west", limit: -1 }),
            ))._tag,
            "ExecutionError",
          );
        }).pipe(Effect.provide(live));
      }),
    ),
  );
});

test("the order provider determines whether Mei's east order counts in the west leaderboard", async (t) => {
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql } = yield* makeDatabase;
        const compute = Compute.make(sql, config);
        const reportWithAllOrders = Q.provide(
          leaderboard,
          Provider.merge(
            Provider.bind(
              Users,
              Q.values(
                Users.fields,
                users.filter((user) => user.tenant === "west"),
                [["id"]],
              ),
            ),
            Provider.bind(Orders, Q.values(Orders.fields, orders)),
          ),
        );
        const allOrdersPlan = yield* compute.plan(reportWithAllOrders);
        const allOrders = yield* compute.execute(allOrdersPlan, { limit: 2 });
        assert.deepEqual(allOrders, [
          { userId: 2, name: "Mei", orderCount: 2n },
          { userId: 8, name: "Ravi", orderCount: 2n },
        ]);
        const tenantReport = Q.provide(
          tenantLeaderboard,
          Provider.merge(
            Provider.bind(
              UserRecords,
              Q.values(UserRecords.fields, users, [["id"]]),
            ),
            Provider.bind(OrderRecords, Q.values(OrderRecords.fields, orders)),
          ),
        );
        const tenantPlan = yield* compute.plan(tenantReport);
        const westOrders = yield* compute.execute(tenantPlan, westTopTwo);
        assert.deepEqual(westOrders, westRanking);
        const ranking = (rows: typeof westOrders) =>
          rows.map((row) => `${row.name} (${row.orderCount})`).join(", ");
        t.diagnostic(`West users, all orders: ${ranking(allOrders)}`);
        t.diagnostic(`West users, west orders: ${ranking(westOrders)}`);
      }),
    ),
  );
});

test("catalog evidence comes from the connected database", async () => {
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql } = yield* makeDatabase;
        const compute = Compute.make(sql, config);
        yield* sql.unsafe("CREATE TABLE empty_tuple ()");
        yield* sql.unsafe("INSERT INTO empty_tuple DEFAULT VALUES");
        const unit = Q.source("commerce", ["public", "empty_tuple"], {});
        assert.deepEqual(yield* compute.run(Q.table(unit)), [{}]);
        const missingTable = Q.source("commerce", ["public", "absent"], {});
        assert.equal(
          (yield* Effect.flip(compute.plan(Q.table(missingTable))))._tag,
          "CatalogError",
        );
        yield* sql.unsafe(
          "CREATE TABLE records (id int4 NOT NULL, pending text, UNIQUE (id, pending))",
        );
        const table = ["public", "records"] as const;
        const primary = Q.source("commerce", table, { id: Scalar.int4 }, [
          ["id"],
        ]);
        const missingKey = yield* Effect.flip(compute.plan(Q.table(primary)));
        assert.equal(missingKey._tag, "CatalogError");
        assert.match(missingKey.message, /unique key/);
        const badColumn = yield* Effect.flip(
          compute.plan(
            Q.table(Q.source("commerce", table, { pending: Scalar.text })),
          ),
        );
        assert.equal(badColumn._tag, "CatalogError");
        const wrongType = yield* Effect.flip(
          compute.plan(
            Q.table(Q.source("commerce", table, { id: Scalar.text })),
          ),
        );
        assert.match(wrongType.message, /Column id must be text NOT NULL/);
        const absent = yield* Effect.flip(
          compute.plan(
            Q.table(
              Q.source("commerce", ["public", "missing"], { id: Scalar.int4 }),
            ),
          ),
        );
        assert.equal(absent._tag, "CatalogError");
        yield* sql.unsafe(
          'CREATE TABLE other_sort (name text COLLATE "C" NOT NULL)',
        );
        const collated = Q.source("commerce", ["public", "other_sort"], {
          name: Scalar.text,
        });
        const collationMismatch = yield* Effect.flip(
          compute.plan(Q.table(collated)),
        );
        assert.equal(collationMismatch._tag, "CatalogError");
        assert.match(collationMismatch.message, /collation/);
        yield* sql.unsafe("CREATE TABLE unchecked (id int4)");
        yield* sql.unsafe("INSERT INTO unchecked VALUES (NULL)");
        yield* sql.unsafe(
          "ALTER TABLE unchecked ADD CONSTRAINT nn NOT NULL id NOT VALID",
        );
        const unchecked = Q.source("commerce", ["public", "unchecked"], {
          id: Scalar.int4,
        });
        assert.equal(
          (yield* Effect.flip(compute.plan(Q.table(unchecked))))._tag,
          "CatalogError",
        );
        const wrong = Compute.make(sql, {
          ...config,
          database: "other_endpoint",
        });
        assert.equal(
          (yield* Effect.flip(wrong.plan(Q.values({ id: Scalar.int4 }, []))))
            ._tag,
          "CatalogError",
        );
        const redirected = Compute.make(sql, {
          ...config,
          target: {
            ...target,
            domains: [{ domain: "commerce", database: "elsewhere" }],
          },
        });
        assert.equal(
          (yield* Effect.flip(redirected.plan(Q.table(primary))))._tag,
          "CatalogError",
        );
      }),
    ),
  );
});

test("provider parameters encode and logical results decode with the caller's services", async () => {
  class Encoder extends Context.Service<Encoder, { prefix: string }>()(
    "Encoder",
  ) {}
  class Decoder extends Context.Service<Decoder, { label: string }>()(
    "Decoder",
  ) {}
  const name = Scalar.make(
    "text",
    Schema.String.pipe(
      Schema.decodeTo(
        Schema.String,
        SchemaTransformation.transformEffect({
          encode: (input) =>
            Effect.map(Encoder, ({ prefix }) => prefix + input),
          decode: (stored) =>
            Effect.map(Decoder, ({ label }) => label + stored),
        }),
      ),
    ),
    Scalar.text.representation,
  );
  const People = Q.relation("People", { name });
  const raw = Q.values({ name: Scalar.text }, [
    { name: "stored/ada" },
    { name: "stored/bob" },
  ]);
  const param = Q.param("name", name);
  // Storage and public descriptors can share a SQL family and carry different codecs.
  const projected = Q.select(
    Q.where(raw, (r) => Q.eq(r.name, param)),
    () => ({ name: param }),
  );
  const query = Q.provide(Q.from(People), Q.bind(People, projected));
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql } = yield* makeDatabase;
        const compute = Compute.make(sql, config);
        const plan = yield* compute.plan(query);
        const row = yield* compute
          .exactlyOne(plan, { name: "bob" })
          .pipe(
            Effect.provideService(Encoder, { prefix: "stored/" }),
            Effect.provideService(Decoder, { label: "public/" }),
          );
        assert.deepEqual(row, { name: "public/stored/bob" });
      }),
    ),
  );
});

test("the public write boundary checks the endpoint and decodes RETURNING", async () => {
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const { sql } = yield* makeDatabase;
        yield* sql.unsafe("CREATE TABLE totals (n int8 PRIMARY KEY)");
        const totals = Q.source(
          "commerce",
          ["public", "totals"],
          { n: Scalar.int8 },
          [["n"]],
        );
        const n = 9007199254740993n;
        const insert = Q.insertInto(
          totals,
          Q.values(totals.fields, [{ n }]),
          (row) => ({ stored: row.n }),
        );
        const rejected = yield* Effect.flip(
          Compute.make(sql, config).plan(insert),
        );
        assert.ok(
          rejected._tag === "PlanningError" &&
            rejected.reason === "ReadOnlyTarget",
        );
        const writer = Compute.make(sql, {
          ...config,
          target: { ...target, id: "writer", access: "read-write" },
        });
        yield* sql.unsafe("SET default_transaction_read_only TO on");
        const readOnly = yield* Effect.flip(writer.plan(insert));
        assert.equal(readOnly._tag, "CatalogError");
        yield* sql.unsafe("SET default_transaction_read_only TO off");
        const plan = yield* writer.plan(insert);
        assert.deepEqual(yield* writer.execute(plan, {}), [{ stored: n }]);
        assert.deepEqual(
          yield* writer.exactlyOne(yield* writer.plan(Q.table(totals)), {}),
          { n },
        );
      }),
    ),
  );
});
