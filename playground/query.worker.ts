import { Context, Effect, Layer, ManagedRuntime } from "effect";
import * as Statement from "effect/sql/Statement";
import { Compute, Provider, Q, Scalar, postgresCapabilities } from "ehwhat";
import { leaderboard, Orders, Users } from "../examples/leaderboard.js";
import { makePGliteDatabase } from "../support/pglite.js";

import type { PlaygroundRequest, PlaygroundResponse } from "./protocol.js";

const people = [
  { id: 2, name: "Mei", tenant: "west" },
  { id: 3, name: "Ana", tenant: "east" },
  { id: 8, name: "Ravi", tenant: "west" },
];
const directoryRows = people.map(({ id, name }) => ({ id, name }));
const inline = Q.values(Users.fields, directoryRows, [["id"]]);
const ordered = Q.orderBy(inline, (user) => [Q.asc(user.id)]);
const firstUsers = Q.take(ordered, Q.param("limit", Scalar.int4));
const directory = Q.orderBy(Q.from(Users), (user) => [Q.asc(user.id)]);
const usersTable = Q.source("commerce", ["public", "users"], Users.fields, [
  ["id"],
]);
const userRecords = Q.values({ ...Users.fields, tenant: Scalar.text }, people, [
  ["id"],
]);
const orderRecords = Q.values({ ...Orders.fields, tenant: Scalar.text }, [
  { userId: 2, tenant: "west" },
  { userId: 2, tenant: "east" },
  { userId: 8, tenant: "west" },
  { userId: 8, tenant: "west" },
]);
const tenantId = Q.param("tenantId", Scalar.text);
const westUsers = Q.where(userRecords, (user) => Q.eq(user.tenant, tenantId));
const westOrders = Q.where(orderRecords, (order) =>
  Q.eq(order.tenant, tenantId),
);
const orderCounts = Q.aggregate(
  orderRecords,
  (order) => ({ tenant: order.tenant }),
  ({ key, rows }) => ({ tenant: key.tenant, orders: rows.count() }),
);
const eligibleCounts = Q.where(orderCounts, (row) =>
  Q.gte(row.orders, Q.param("minOrders", Scalar.int8)),
);
const countsByTenant = Q.orderBy(eligibleCounts, (row) => [Q.asc(row.tenant)]);

class BrowserCompute extends Context.Service<
  BrowserCompute,
  Compute.Compute<"playground">
>()("playground/BrowserCompute") {}

// The query planner supplies complete SQL to SqlClient. The playground uses no SQL template extensions.
const unsupportedSegment = (): never => {
  throw new Error("Unsupported SQL template segment");
};
const compiler = Statement.makeCompiler({
  dialect: "pg",
  placeholder: (index) => "$" + index,
  onIdentifier: Statement.defaultEscape('"'),
  onRecordUpdate: unsupportedSegment,
  onCustom: unsupportedSegment,
});

const runtime = ManagedRuntime.make(
  Layer.effect(
    BrowserCompute,
    Effect.gen(function* () {
      const { sql } = yield* makePGliteDatabase(compiler);
      yield* sql.unsafe(
        "CREATE TABLE public.users (id int4 PRIMARY KEY, name text NOT NULL)",
      );
      for (const { id, name } of directoryRows) {
        yield* sql.unsafe("INSERT INTO public.users VALUES ($1, $2)", [
          id,
          name,
        ]);
      }
      return Compute.make(sql, {
        database: "postgres",
        target: {
          id: "playground",
          access: "read-only",
          capabilities: postgresCapabilities,
          domains: [{ domain: "commerce", database: "postgres" }],
        },
      });
    }),
  ),
);

const planFirstUsers = Effect.runSync(
  Effect.cached(BrowserCompute.use((compute) => compute.plan(firstUsers))),
);

function readLesson(request: PlaygroundRequest) {
  return Effect.gen(function* () {
    const compute = yield* BrowserCompute;
    switch (request.lesson) {
      case "read": {
        const plan = yield* compute.plan(firstUsers);
        return {
          plan,
          rows: yield* compute.execute(plan, { limit: request.limit }),
        };
      }
      case "plan": {
        const plan = yield* planFirstUsers;
        const rows =
          request.limit === null
            ? null
            : yield* compute.execute(plan, { limit: request.limit });
        return { plan, rows };
      }
      case "source": {
        const source =
          request.source === "inline" ? inline : Q.table(usersTable);
        const plan = yield* compute.plan(
          Q.provide(directory, Provider.bind(Users, source)),
        );
        return { plan, rows: yield* compute.execute(plan, {}) };
      }
      case "tenant": {
        const query = Q.provide(
          leaderboard,
          Provider.merge(
            Provider.bind(Users, westUsers),
            Provider.bind(Orders, request.filtered ? westOrders : orderRecords),
          ),
        );
        const plan = yield* compute.plan(query);
        return {
          plan,
          rows: yield* compute.execute(plan, { tenantId: "west", limit: 2 }),
        };
      }
      case "aggregate": {
        const plan = yield* compute.plan(countsByTenant);
        return {
          plan,
          rows: yield* compute.execute(plan, { minOrders: request.minOrders }),
        };
      }
    }
  });
}

// PGlite can reject a WASM download before its initialization promise settles.
self.addEventListener("unhandledrejection", (event) => {
  event.preventDefault();
  self.reportError(event.reason);
});

self.onmessage = async ({ data }: MessageEvent<PlaygroundRequest>) => {
  try {
    const { plan, rows } = await runtime.runPromise(readLesson(data));
    const { parameters, bindings, sources } = plan.explanation;
    self.postMessage({
      id: data.id,
      rows,
      sql: plan.sql,
      parameters: parameters.map((item) => item.name),
      bindings: bindings.map((item) => item.relation),
      sources: sources.map((item) => item.table.join(".")),
    } satisfies PlaygroundResponse);
  } catch (error) {
    self.postMessage({
      id: data.id,
      error: String(error),
    } satisfies PlaygroundResponse);
  }
};
