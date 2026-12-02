# Learn ehwhat by building a report

Start with an inline read, add typed parameters, then build a tenant leaderboard. Use `compute.run` for the first reads. When you need the SQL, a reusable plan, or a scoped read, ask the same compute instance to plan the query explicitly.

You can also try the row limit, source bindings, and leaderboard filters in the [interactive playground](../README.md#try-the-interactive-playground).

## 1. Run a read on embedded PostgreSQL

From the project root, install the dependencies and run the quickstart.

```sh
pnpm install
pnpm quickstart
```

The quickstart prints `[ { name: 'Mei' } ]`. `Q.values` declares the column and supplies the rows. `compute.run` builds an Effect that plans the query, runs the SQL, and returns the decoded rows. A read without named parameters takes just the query. [Quickstart source](../test/quickstart.ts)

Save the following as `test/walkthrough-local.ts` to try the other recipes. For each of steps 2 through 6, start from this file and replace the `const recipe` declaration with that step’s code. Add the imports listed in the step. The script starts with a fresh embedded database each time it runs.

```ts
import { Effect } from "effect";
import { Compute, Q, Scalar, postgresCapabilities } from "ehwhat";
import { makeDatabase } from "./database.js";

const program = Effect.gen(function* () {
  const { sql } = yield* makeDatabase;
  const config = {
    database: "postgres",
    target: {
      id: "walkthrough",
      access: "read-only",
      capabilities: postgresCapabilities,
      domains: [{ domain: "commerce", database: "postgres" }],
    },
  } satisfies Compute.ComputeConfig<"walkthrough">;
  const compute = Compute.make(sql, config);

  const recipe = compute.run(
    Q.values({ name: Scalar.text }, [{ name: "Mei" }]),
  );
  return yield* recipe;
});

console.log(await Effect.runPromise(Effect.scoped(program)));
```

Run the file from the project root after each change.

```sh
pnpm exec node --import tsx test/walkthrough-local.ts
```

## 2. Filter, sort, and limit with typed inputs

Add `pipe` to the import from `effect`. Find the first west user by ID and return their name under `displayName`.

```ts
const users = Q.values(
  { id: Scalar.int4, name: Scalar.text, tenant: Scalar.text },
  [
    { id: 8, name: "Ravi", tenant: "west" },
    { id: 2, name: "Mei", tenant: "west" },
    { id: 3, name: "Ana", tenant: "east" },
  ],
  [["id"]],
);
const tenant = Q.param("tenant", Scalar.text);
const limit = Q.param("limit", Scalar.int4);
const query = pipe(
  users,
  Q.where((row) => Q.eq(row.tenant, tenant)),
  (query) => Q.orderBy(query, (row) => [Q.asc(row.id)]),
  Q.select((row) => ({ displayName: row.name })),
  (query) => Q.take(query, limit),
);

const recipe = compute.run(query, { tenant: "west", limit: 1 });
```

The result is `[{ displayName: "Mei" }]`. The callbacks receive symbolic columns. For example, `Q.eq(row.tenant, tenant)` compares the column with the named parameter. To fix the value when you build the query, use `Q.eq(row.tenant, "west")`. The column's codec encodes `"west"` as a bound SQL argument. To match several tenants, use `Q.inList(row.tenant, ["west", "east"])`.

`Q.Input<typeof query>` gives you `{ tenant: string; limit: number }`, and `Q.Row<typeof query>` gives you the projected row type. `[["id"]]` declares a unique key on the inline rows.

## 3. Swap inline rows for a table

Use `Q.relation` to describe the fields and key a directory needs. Bind that same relation to fixtures and then to a physical table.

Add `pipe` to the import from `effect` and `Provider` to the import from `ehwhat`.

```ts
const Users = Q.relation("Users", { id: Scalar.int4, name: Scalar.text }, [
  ["id"],
]);
const directory = Q.orderBy(Q.from(Users), (row) => [Q.asc(row.id)]);
const inline = Q.values(Users.fields, [{ id: 2, name: "Mei" }], [["id"]]);
const fromFixture = pipe(directory, Q.provide(Provider.bind(Users, inline)));

const table = Q.source("commerce", ["public", "tutorial_users"], Users.fields, [
  ["id"],
]);
const fromTable = pipe(
  directory,
  Q.provide(Provider.bind(Users, Q.table(table))),
);

const recipe = Effect.gen(function* () {
  yield* sql.unsafe(
    "CREATE TABLE public.tutorial_users (id int4 PRIMARY KEY, name text NOT NULL)",
  );
  yield* sql.unsafe("INSERT INTO public.tutorial_users VALUES ($1, $2)", [
    2,
    "Mei",
  ]);
  return {
    fixture: yield* compute.run(fromFixture),
    table: yield* compute.run(fromTable),
  };
});
```

Both reads return `[{ id: 2, name: "Mei" }]`. `Q.Needs<typeof directory>` is `"Users"`, and `Q.Needs<typeof fromTable>` is `never` after binding. Export and reuse the same `Users` declaration in queries and providers. The table’s actual columns, types, nullability, and declared key must satisfy the source declaration when the compute instance plans the query.

## 4. Count orders before joining users

Mei has one west order and one east order. Ravi has two west orders. Bind `Orders` to a tenant-filtered query so the count sees only the orders for the requested tenant.

Add `pipe` to the import from `effect` and `Provider` to the import from `ehwhat`.

```ts
const Users = Q.relation("Users", { id: Scalar.int4, name: Scalar.text }, [
  ["id"],
]);
const Orders = Q.relation("Orders", { userId: Scalar.int4 });
const tenant = Q.param("tenant", Scalar.text);

const userRows = Q.values(
  { ...Users.fields, tenant: Scalar.text },
  [
    { id: 2, name: "Mei", tenant: "west" },
    { id: 8, name: "Ravi", tenant: "west" },
  ],
  [["id"]],
);
const orderRows = Q.values({ ...Orders.fields, tenant: Scalar.text }, [
  { userId: 2, tenant: "west" },
  { userId: 2, tenant: "east" },
  { userId: 8, tenant: "west" },
  { userId: 8, tenant: "west" },
]);

const counts = Q.groupCount(
  Q.from(Orders),
  (row) => ({ userId: row.userId }),
  "orderCount",
);
const joined = Q.innerJoin(
  Q.from(Users),
  counts,
  (user, count) => Q.eq(user.id, count.userId),
  (user, count) => ({
    id: user.id,
    name: user.name,
    orderCount: count.orderCount,
  }),
);
const ranked = Q.take(
  Q.orderBy(joined, (row) => [Q.desc(row.orderCount), Q.asc(row.id)]),
  Q.param("limit", Scalar.int4),
);

const westUsers = pipe(
  userRows,
  Q.where((row) => Q.eq(row.tenant, tenant)),
);
const westOrders = pipe(
  orderRows,
  Q.where((row) => Q.eq(row.tenant, tenant)),
);
const sources = Provider.merge(
  Provider.bind(Users, westUsers),
  Provider.bind(Orders, westOrders),
);
const query = pipe(ranked, Q.provide(sources));
const recipe = compute.run(query, { tenant: "west", limit: 2 });
```

Ravi ranks first with `2n` orders. Mei has `1n` because the provider filtered out her east order before `Q.groupCount` ran. Counts decode to `bigint`. The inner join includes users with matching orders, and the ID sort breaks ties. Both filters use the same `tenant` parameter declaration, so the caller supplies the value once.

`Provider.merge` combines independent bindings. When a policy itself reads logical relations, use `Provider.provide(policy, records)` to supply those dependencies inside the policy. The resulting provider can supply the same policies to several queries. The packaged example uses this pattern to reuse the tenant policy with a table-backed application. [Leaderboard source](leaderboard.ts)

## 5. Reuse a read plan and stream its rows

`compute.run` plans the query each time the Effect runs. Here, use `compute.plan` to inspect the SQL once and run the resulting plan with several inputs.

Add `Stream` to the import from `effect`.

```ts
const rows = Q.values({ id: Scalar.int4 }, [{ id: 2 }, { id: 1 }], [["id"]]);
const query = Q.take(
  Q.orderBy(rows, (row) => [Q.asc(row.id)]),
  Q.param("limit", Scalar.int4),
);

const recipe = Effect.gen(function* () {
  const plan = yield* compute.plan(query);
  console.log(plan.sql);
  const parameters = plan.explanation.parameters.map(
    (parameter) => parameter.name,
  );
  const first = yield* compute.execute(plan, { limit: 1 });
  const streamed = yield* Stream.runCollect(compute.stream(plan, { limit: 2 }));
  return { parameters, first, streamed };
});
```

The parameter list is `["limit"]`. `first` contains ID `1`. The stream returns IDs `1` and `2` in order. To process rows as they arrive, replace `Stream.runCollect` with `Stream.runForEach`. Use the same compute instance that created the plan. [Plans and resources](../README.md#plans-and-resources)

## 6. Insert rows with and without a result

Create a read-write compute instance, declare an insert target, and pass a query that supplies the rows to insert.

```ts
const writer = Compute.make(sql, {
  ...config,
  target: { ...config.target, id: "walkthrough-writer", access: "read-write" },
});
const table = Q.source(
  "commerce",
  ["public", "tutorial_users"],
  {
    id: Scalar.int4,
    name: Scalar.text,
  },
  [["id"]],
);

const recipe = Effect.gen(function* () {
  yield* sql.unsafe(
    "CREATE TABLE public.tutorial_users (id int4 PRIMARY KEY, name text NOT NULL)",
  );
  const mei = Q.values(table.fields, [{ id: 2, name: "Mei" }]);
  const returning = Q.insertInto(table, mei, (row) => ({ name: row.name }));
  const returningPlan = yield* writer.plan(returning);
  const inserted = yield* writer.exactlyOne(returningPlan, {});

  const ravi = Q.values(table.fields, [{ id: 8, name: "Ravi" }]);
  const commandPlan = yield* writer.plan(Q.insertInto(table, ravi));
  yield* writer.write(commandPlan, {});

  const rows = yield* compute.run(
    Q.orderBy(Q.table(table), (row) => [Q.asc(row.id)]),
  );
  return { inserted, rows };
});
```

`inserted` is `{ name: "Mei" }`, and the final read contains both users. Use `execute` for an array of returned rows or `exactlyOne` when one row must come back. Returning inserts decode and check their result contract before commit. `write` runs an insert without a returning projection and returns `void`.

## 7. Connect to your PostgreSQL database

Save this separate example as `examples/run-live.ts`. Set `DATABASE_URL` to a PostgreSQL connection URL. Set the two `database` values in the example to the actual database name. The compute role ID can stay `reports`.

```ts
import { PgClient } from "@effect/sql-pg";
import { Config, Effect, Layer } from "effect";
import { Compute, Q, Scalar, postgresCapabilities } from "ehwhat";
import { ReportingCompute } from "./leaderboard.js";

const ReportsLive = Compute.layer(ReportingCompute, {
  database: "reports",
  target: {
    id: "reports",
    access: "read-only",
    capabilities: postgresCapabilities,
    domains: [{ domain: "commerce", database: "reports" }],
  },
}).pipe(
  Layer.provide(PgClient.layerConfig({ url: Config.Redacted("DATABASE_URL") })),
);

const program = Effect.gen(function* () {
  const compute = yield* ReportingCompute;
  const query = Q.values({ name: Scalar.text }, [{ name: "Mei" }]);
  return yield* compute.run(query);
});

console.log(await Effect.runPromise(program.pipe(Effect.provide(ReportsLive))));
```

```sh
pnpm exec node --import tsx examples/run-live.ts
```

The inline read returns `[{ name: "Mei" }]` on an empty database. Once your database has compatible `public.users` and `public.orders` tables, import `boundLeaderboard` from the same example module and use `compute.run(boundLeaderboard, { tenantId: "west", limit: 2 })`. [Table declarations](leaderboard.ts)
