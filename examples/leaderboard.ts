import { Context, Effect } from "effect";
import { Compute, Provider, Q, Scalar } from "ehwhat";

export const Users = Q.relation(
  "Users",
  { id: Scalar.int4, name: Scalar.text },
  [["id"]],
);
export const Orders = Q.relation("Orders", { userId: Scalar.int4 });

const counts = Q.groupCount(
  Q.from(Orders),
  (order) => ({ userId: order.userId }),
  "orderCount",
);
const joined = Q.innerJoin(
  Q.from(Users),
  counts,
  (user, count) => Q.eq(user.id, count.userId),
  (user, count) => ({
    userId: user.id,
    name: user.name,
    orderCount: count.orderCount,
  }),
);
export const leaderboard = Q.take(
  Q.orderBy(joined, (row) => [Q.desc(row.orderCount), Q.asc(row.userId)]),
  Q.param("limit", Scalar.int4),
);

// Each policy is attached to a relation before the join and aggregation.
const userFields = { ...Users.fields, tenant: Scalar.text };
const orderFields = { ...Orders.fields, tenant: Scalar.text };
export const UserRecords = Q.relation("UserRecords", userFields, [["id"]]);
export const OrderRecords = Q.relation("OrderRecords", orderFields);
const userRecords = Q.from(UserRecords);
const orderRecords = Q.from(OrderRecords);
const tenantId = Q.param("tenantId", Scalar.text);
export const tenantPolicy = Provider.merge(
  Provider.bind(
    Users,
    Q.where(userRecords, (row) => Q.eq(row.tenant, tenantId)),
  ),
  Provider.bind(
    Orders,
    Q.where(orderRecords, (row) => Q.eq(row.tenant, tenantId)),
  ),
);
export const tenantLeaderboard = Q.provide(leaderboard, tenantPolicy);

const users = Q.source("commerce", ["public", "users"], userFields, [["id"]]);
const orders = Q.source("commerce", ["public", "orders"], orderFields);
export const tenantTables = Provider.provide(
  tenantPolicy,
  Provider.merge(
    Provider.bind(UserRecords, Q.table(users)),
    Provider.bind(OrderRecords, Q.table(orders)),
  ),
);
export const boundLeaderboard = Q.provide(leaderboard, tenantTables);
export const fixtureLeaderboard = (
  users: ReadonlyArray<Q.Row<typeof userRecords>>,
  orders: ReadonlyArray<Q.Row<typeof orderRecords>>,
) =>
  Q.provide(
    tenantLeaderboard,
    Provider.merge(
      Provider.bind(UserRecords, Q.values(userFields, users, [["id"]])),
      Provider.bind(OrderRecords, Q.values(orderFields, orders)),
    ),
  );

export type LeaderboardInput = Q.Input<typeof boundLeaderboard>;
export type LeaderboardRow = Q.Row<typeof boundLeaderboard>;

export class ReportingCompute extends Context.Service<
  ReportingCompute,
  Compute.Compute<"reports">
>()("leaderboard/ReportingCompute") {}

export const runLeaderboard = (input: LeaderboardInput) =>
  Effect.gen(function* () {
    const compute = yield* ReportingCompute;
    const plan = yield* compute.plan(boundLeaderboard);
    return yield* compute.execute(plan, input);
  });
