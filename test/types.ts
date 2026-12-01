import { Effect, pipe, Schema } from "effect";
import type { SqlClient } from "effect/sql/SqlClient";
import type {
  boundLeaderboard,
  leaderboard,
  tenantLeaderboard,
} from "../examples/leaderboard.js";
import { Compute, Q, Scalar } from "ehwhat";

type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2
    ? true
    : false;
type Assert<T extends true> = T;

const Users = Q.relation("Users", { id: Scalar.int4, name: Scalar.text }, [
  ["id"],
]);
const Orders = Q.relation("Orders", { userId: Scalar.int4 });
const tenantId = Q.param("tenantId", Scalar.text);
const users = Q.where(
  Q.values({ ...Users.fields, tenant: Scalar.text }, [], [["id"]]),
  (u) => Q.eq(u.tenant, tenantId),
);
const orders = Q.where(
  Q.values({ ...Orders.fields, tenant: Scalar.text }, []),
  (o) => Q.eq(o.tenant, tenantId),
);
const counts = Q.groupCount(
  Q.from(Orders),
  (order) => ({ userId: order.userId }),
  "orderCount",
);
const joined = Q.innerJoin(
  Q.from(Users),
  counts,
  (u, n) => Q.eq(u.id, n.userId),
  (u, n) => ({
    id: u.id,
    name: u.name,
    orderCount: n.orderCount,
  }),
);
const logical = Q.take(
  Q.orderBy(joined, (r) => [Q.desc(r.orderCount), Q.asc(r.id)]),
  Q.param("limit", Scalar.int4),
);
const bound = Q.provide(
  logical,
  Q.Provider.merge(
    Q.Provider.bind(Users, users),
    Q.Provider.bind(Orders, orders),
  ),
);

const ExtraUsers = Q.relation("ExtraUsers", Users.fields);
const matchingId = Q.where(
  (u: { readonly id: Q.Expr<typeof Scalar.int4, {}, never> }) =>
    Q.eq(u.id, Q.param("id", Scalar.int4)),
);
const selectFlag = Q.select(() => ({ active: Q.param("flag", Scalar.bool) }));
const usersById = matchingId(logical);
const flagUsers = pipe(usersById, selectFlag);
const usersNamed = pipe(
  Q.from(Users),
  Q.where((u) => Q.eq(u.name, Q.param("name", Scalar.text))),
  Q.select((u) => ({ userId: u.id })),
  Q.provide(Q.bind(Users, users)),
);
const supplied = Q.provide(logical, Q.bind(Users, Q.from(ExtraUsers)));
const unused = Q.provide(Q.from(Orders), Q.bind(Users, users));
const withAliases = Q.select(Q.from(Users), (u) => ({
  id: u.id,
  prefix: Q.param("prefix", Scalar.text),
  flag: Q.param("flag", Scalar.bool),
}));
function filterEither(input: typeof usersById | typeof withAliases) {
  return pipe(
    input,
    Q.where((u) => Q.isNull(u.id)),
    Q.select((u) => ({ id: u.id })),
  );
}
const nullable = Q.select(
  Q.values({ n: Scalar.nullable(Scalar.int4) }, []),
  (r) => ({
    n: r.n,
    matches: Q.eq(r.n, Q.literal(Scalar.int4, 1)),
    missing: Q.isNull(r.n),
  }),
);
const write = Q.insertInto(
  Q.source("app", ["public", "users"], Users.fields),
  Q.from(Users),
  (r) => ({ user: r.name }),
);
const rowKeys = { id: Scalar.int4 };
export function serviceful(
  codec: Schema.Codec<string, string, "Decoder", "Encoder">,
) {
  const name = Scalar.make("text", codec, Scalar.text.representation);
  const input = Q.where(Q.values(rowKeys, []), () =>
    Q.eq(Q.param("name", name), Q.literal(Scalar.text, "Ada")),
  );
  const output = Q.from(Q.relation("Decoded", { value: name }));
  return {
    input,
    output,
    both: pipe(
      input,
      Q.select(() => ({ value: Q.param("result", name) })),
    ),
    discardOutput: Q.select(output, () => ({ one: Q.literal(Scalar.int4, 1) })),
  };
}
type Effectful = ReturnType<typeof serviceful>;

const accountsId = Symbol("Users");
const analyticsId = Symbol("Users");
const accounts = Q.relation("Users", Users.fields, [], accountsId);
const analytics = Q.relation("Users", Users.fields, [], analyticsId);
const sameName = Q.provide(Q.from(accounts), Q.bind(analytics, users));
const optional = Q.relation("Optional", { id: Scalar.nullable(Scalar.int4) });
const strongerProvider = Q.provide(Q.from(optional), Q.bind(optional, users));

export function uncertainSources(
  namedRelation: Q.Logical<string, typeof rowKeys>,
  keyedRelation: Q.Logical<string, typeof rowKeys, symbol>,
  choose: boolean,
  codec: Schema.Codec<string, string, never, "Encoder">,
) {
  const local = Q.relation("Local", rowKeys);
  const remote = Q.relation("Remote", rowKeys);
  const keyed = Q.relation("Local", rowKeys, [], accountsId);
  const implementation = serviceful(codec).input;
  const dynamic = Q.bind(namedRelation, implementation);
  const dynamicSymbol = Q.bind(keyedRelation, implementation);
  const either = choose
    ? Q.bind(local, implementation)
    : Q.bind(remote, Q.values(rowKeys, []));
  const alternatives = choose
    ? Q.bind(local, implementation)
    : Q.bind(
        local,
        Q.select(Q.values(rowKeys, []), () => ({
          id: Q.param("fallback", Scalar.int4),
        })),
      );
  const unionName = choose ? local : remote;
  return {
    named: Q.provide(Q.from(local), dynamic),
    keyed: Q.provide(Q.from(keyed), dynamicSymbol),
    either: Q.provide(Q.from(local), either),
    nested: Q.provide(Q.from(local), Q.merge(either)),
    bothLocal: Q.provide(Q.from(local), alternatives),
    unionName: Q.provide(Q.from(local), Q.bind(unionName, implementation)),
  };
}
type Uncertain = ReturnType<typeof uncertainSources>;
export type UncertainContracts = [
  Assert<Equal<Q.Input<Uncertain["named"]>, { readonly name: string }>>,
  Assert<Equal<Q.Services<Uncertain["named"]>, "Encoder">>,
  Assert<Equal<Q.Needs<Uncertain["named"]>, "Local">>,
  Assert<Equal<Q.Input<Uncertain["keyed"]>, { readonly name: string }>>,
  Assert<Equal<Q.Services<Uncertain["keyed"]>, "Encoder">>,
  Assert<Equal<Q.Needs<Uncertain["keyed"]>, typeof accountsId>>,
  Assert<Equal<Q.Needs<Uncertain["either"]>, "Local">>,
  Assert<Equal<Q.Services<Uncertain["either"]>, "Encoder">>,
  Assert<Equal<Q.Needs<Uncertain["nested"]>, "Local">>,
  Assert<Equal<Q.Needs<Uncertain["bothLocal"]>, never>>,
  Assert<
    Equal<
      Q.Input<Uncertain["bothLocal"]>,
      { readonly name: string; readonly fallback: number }
    >
  >,
  Assert<Equal<Q.Needs<Uncertain["unionName"]>, "Local">>,
  Assert<Equal<Q.Input<Uncertain["unionName"]>, { readonly name: string }>>,
];
export type Contracts = [
  Assert<
    Equal<
      Q.Input<ReturnType<typeof filterEither>>,
      Q.Input<typeof usersById | typeof withAliases>
    >
  >,
  Assert<Equal<Q.Row<typeof usersById>, Q.Row<typeof logical>>>,
  Assert<Equal<Q.Needs<typeof flagUsers>, "Orders" | "Users">>,
  Assert<
    Equal<
      Q.Input<typeof flagUsers>,
      { readonly limit: number; readonly id: number; readonly flag: boolean }
    >
  >,
  Assert<Equal<Q.Row<typeof usersNamed>, { readonly userId: number }>>,
  Assert<
    Equal<
      Q.Input<typeof usersNamed>,
      { readonly name: string; readonly tenantId: string }
    >
  >,
  Assert<Equal<Q.Needs<typeof usersNamed>, never>>,
  Assert<Equal<Q.Needs<typeof leaderboard>, "Users" | "Orders">>,
  Assert<Equal<Q.Input<typeof leaderboard>, { readonly limit: number }>>,
  Assert<
    Equal<Q.Needs<typeof tenantLeaderboard>, "UserRecords" | "OrderRecords">
  >,
  Assert<Equal<Q.Needs<typeof boundLeaderboard>, never>>,
  Assert<
    Equal<
      Q.Input<typeof boundLeaderboard>,
      { readonly tenantId: string; readonly limit: number }
    >
  >,
  Assert<Equal<Q.Needs<typeof sameName>, typeof accountsId>>,
  Assert<Equal<Q.Input<typeof sameName>, {}>>,
  Assert<Equal<Q.Row<typeof strongerProvider>, { readonly id: number | null }>>,
  Assert<Equal<Q.Input<typeof logical>, { readonly limit: number }>>,
  Assert<Equal<Q.Needs<typeof logical>, "Orders" | "Users">>,
  Assert<
    Equal<
      Q.Input<typeof bound>,
      { readonly limit: number; readonly tenantId: string }
    >
  >,
  Assert<
    Equal<
      Q.Row<typeof bound>,
      {
        readonly id: number;
        readonly name: string;
        readonly orderCount: bigint;
      }
    >
  >,
  Assert<Equal<Q.Needs<typeof bound>, never>>,
  Assert<Equal<Q.Needs<typeof supplied>, "ExtraUsers" | "Orders">>,
  Assert<Equal<Q.Input<typeof unused>, {}>>,
  Assert<
    Equal<
      Q.Input<typeof withAliases>,
      { readonly prefix: string; readonly flag: boolean }
    >
  >,
  Assert<
    Equal<
      Q.Row<typeof nullable>,
      {
        readonly n: number | null;
        readonly matches: boolean | null;
        readonly missing: boolean;
      }
    >
  >,
  Assert<Equal<Q.Row<typeof write>, { readonly user: string }>>,
  Assert<Equal<Q.Services<Effectful["input"]>, "Encoder">>,
  Assert<Equal<Q.Services<Effectful["output"]>, "Decoder">>,
  Assert<Equal<Q.Services<Effectful["both"]>, "Decoder" | "Encoder">>,
  Assert<Equal<Q.Services<Effectful["discardOutput"]>, never>>,
];

export function invalidPrograms() {
  // @ts-expect-error this reusable filter needs an id column
  matchingId(Q.from(Orders));
  pipe(
    Q.from(Users),
    // @ts-expect-error a piped filter still requires a SQL predicate
    Q.where((u) => u.id),
  );
  pipe(
    usersNamed,
    // @ts-expect-error the preceding projection removed the name field
    Q.select((u) => ({ name: u.name })),
  );
  const widenedId: symbol = Symbol("Users");
  // @ts-expect-error identity must retain its unique symbol type
  Q.relation("Users", rowKeys, [], widenedId);
  const dynamicDisplay: string = "from configuration";
  // @ts-expect-error a dynamic display name needs an explicit unique symbol identity
  Q.relation(dynamicDisplay, rowKeys);
  Q.relation(dynamicDisplay, rowKeys, [], accountsId);
  // @ts-expect-error int8 result columns arrive from PostgreSQL as decimal text
  Scalar.make("int8", Schema.BigInt);
  // @ts-expect-error text result columns cannot be decoded by a boolean-only codec
  Scalar.make("text", Schema.Boolean);
  // @ts-expect-error input parameters include the provider's tenant
  const incomplete: Q.Input<typeof bound> = { limit: 10 };
  // @ts-expect-error row references expose only declared column names
  Q.select(Q.from(Orders), (o) => ({ id: o.id }));
  // @ts-expect-error WHERE requires a SQL predicate
  Q.where(Q.from(Users), (u) => u.id);
  // @ts-expect-error mismatched SQL storage types
  Q.where(Q.from(Users), (u) => Q.eq(u.id, tenantId));
  const userId = Scalar.make(
    "text",
    Schema.String.pipe(Schema.brand("UserId")),
  );
  const orderId = Scalar.make(
    "text",
    Schema.String.pipe(Schema.brand("OrderId")),
  );
  // @ts-expect-error unrelated application brands sharing text storage
  Q.eq(Q.param("user", userId), Q.param("order", orderId));
  // @ts-expect-error group output names must be distinct
  Q.groupCount(Q.from(Users), (u) => ({ count: u.id }), "count");
  // @ts-expect-error LIMIT requires a non-nullable canonical integer
  Q.take(Q.from(Users), Q.param("limit", Scalar.nullable(Scalar.int4)));
  // @ts-expect-error only reads can serve as source providers
  Q.bind(Users, write);
  // @ts-expect-error a statement requires the private constructor brand
  const counterfeit: Q.Statement = {
    node: logical.node,
    fields: logical.fields,
  };
  // @ts-expect-error a provider must supply every required field
  Q.bind(Users, Q.values({ id: Scalar.int4 }, []));
  return { incomplete, counterfeit };
}

export function insertContracts(choose: boolean) {
  const target = Q.source("app", ["public", "users"], Users.fields);
  const fixture = Q.values(Users.fields, []);
  const ids = Q.select(fixture, () => ({ id: Q.param("id", Scalar.int4) }));
  const names = Q.select(fixture, () => ({
    name: Q.param("name", Scalar.text),
  }));
  const input = choose ? ids : names;
  const command = Q.insertInto(target, input);
  const limited = Q.take(input, Q.param("limit", Scalar.int8));
  const returning = Q.insertInto(target, limited, (row) => row);

  const extra = Q.values({ ...Users.fields, other: Scalar.text }, []);
  const missing = Q.values({}, []);
  const nullable = Q.values({ id: Scalar.nullable(Scalar.int4) }, []);
  const differentType = Q.values({ id: Scalar.int8 }, []);
  const differentRepresentation = Q.values(
    { id: Scalar.make("int4", Schema.Int) },
    [],
  );
  const otherTarget = Q.source("app", ["public", "other"], {
    id: Scalar.int8,
  });
  // @ts-expect-error An input field must exist in the target.
  Q.insertInto(target, extra);
  // @ts-expect-error Every possible input must supply at least one field.
  Q.insertInto(target, choose ? ids : missing);
  // @ts-expect-error An input field cannot write SQL null to a required target field.
  Q.insertInto(target, nullable);
  // @ts-expect-error Every possible input must use the target's SQL type.
  Q.insertInto(target, choose ? ids : differentType, (row) => row);
  // @ts-expect-error Every possible target must accept the input.
  Q.insertInto(choose ? target : otherTarget, ids);
  // @ts-expect-error An input field must use the same storage representation.
  Q.insertInto(target, differentRepresentation);
  // @ts-expect-error LIMIT accepts integers.
  Q.take(input, Q.param("limit", Scalar.numeric));
  // @ts-expect-error LIMIT requires the canonical representation.
  Q.take(input, Q.param("limit", Scalar.make("int8", Schema.String)));
  return { command, returning };
}

type Inserts = ReturnType<typeof insertContracts>;
export type InsertContracts = [
  Assert<
    Equal<
      Q.Input<Inserts["command"]>,
      { readonly id: number; readonly name: string }
    >
  >,
  Assert<
    Equal<
      Q.Input<Inserts["returning"]>,
      { readonly id: number; readonly name: string; readonly limit: bigint }
    >
  >,
  Assert<
    Equal<
      Q.Row<Inserts["returning"]>,
      { readonly id: number; readonly name: string }
    >
  >,
];

export function targetConstraints(sql: SqlClient) {
  const config = {
    database: "db",
    target: { access: "read-only", domains: [], capabilities: ["values"] },
  } as const;
  const a = Compute.make(sql, {
    ...config,
    target: { ...config.target, id: "A" },
  });
  const b = Compute.make(sql, {
    ...config,
    target: { ...config.target, id: "B" },
  });
  return Effect.gen(function* () {
    const plan = yield* a.plan(Q.values({ n: Scalar.int4 }, [{ n: 1 }]));
    // @ts-expect-error a plan checked by A cannot execute on B
    yield* b.execute(plan, {});
    return yield* a.execute(plan, {});
  });
}

export function alternativeContracts(
  choose: boolean,
  compute: Compute.Compute,
  decoder: Schema.Codec<string, string, "Decoder", never>,
) {
  const numeric = Q.select(Q.values({}, [{}]), () => ({
    id: Q.param("limitA", Scalar.int4),
  }));
  const labelled = Q.select(Q.values({}, [{}]), () => ({
    label: Q.param("limitB", Scalar.make("text", decoder)),
  }));
  const reinterpretation = Q.select(Q.values({}, [{}]), () => ({
    stored: Q.reinterpret(
      Q.param("raw", Scalar.text),
      Scalar.make("text", decoder),
    ),
  }));
  const either = choose ? numeric : labelled;
  const optionalLimit = choose
    ? Q.take(numeric, Q.param("limit", Scalar.int4))
    : numeric;
  const filtered = Q.where(either, () => Q.literal(Scalar.bool, true));
  const read = Q.from(Users);
  const target = Q.source("app", ["public", "users"], Users.fields);
  const insert = Q.insertInto(target, read);
  const returning = Q.insertInto(target, read, () => ({
    tag: Q.param("tag", Scalar.text),
  }));
  const provider = Q.bind(Users, users);
  const command = Q.provide(insert, provider);
  const returned = Q.provide(returning, provider);

  const inspect = Effect.gen(function* () {
    const plan = yield* compute.plan(either);
    // @ts-expect-error both alternative inputs are required at a union plan's use site
    compute.execute(plan, {});
    const execution = compute.execute(plan, { limitA: 1, limitB: "one" });
    // @ts-expect-error either branch may need the decoder service
    void Effect.runPromise(execution);
    return yield* execution;
  });
  const uncertain = choose ? "count" : "total";
  // @ts-expect-error a group count exposes one statically known output name
  Q.groupCount(read, () => ({}), uncertain);
  const custom = Scalar.make("boolean", Schema.Boolean);
  const canonical = Q.relation("Flags", { value: Scalar.bool });
  const raw = Q.values({ value: custom }, [{ value: true }]);
  // @ts-expect-error a reinterpretation must keep the SQL storage family
  Q.reinterpret(Q.literal(custom, false), Scalar.int4);
  // @ts-expect-error a reinterpretation cannot erase SQL nullability
  Q.reinterpret(Q.literal(Scalar.nullable(custom), null), Scalar.bool);
  // @ts-expect-error different storage representations cannot be substituted
  Q.bind(canonical, raw);
  // @ts-expect-error equality requires compatible storage representations
  Q.eq(Q.literal(Scalar.bool, true), Q.literal(custom, true));
  // @ts-expect-error a SQL predicate requires the canonical boolean representation
  Q.where(raw, (r) => r.value);
  // @ts-expect-error representation witnesses from a different SQL family are invalid
  Scalar.make("boolean", Schema.Boolean, Scalar.text.representation);
  return {
    either,
    reinterpretation,
    optionalLimit,
    filtered,
    command,
    returned,
    inspect,
  };
}
type Alternatives = ReturnType<typeof alternativeContracts>;
export type AlternativeAssertions = [
  Assert<
    Equal<Q.Input<Alternatives["reinterpretation"]>, { readonly raw: string }>
  >,
  Assert<Equal<Q.Services<Alternatives["reinterpretation"]>, "Decoder">>,
  Assert<
    Equal<
      Q.Input<Alternatives["optionalLimit"]>,
      { readonly limitA: number; readonly limit: number }
    >
  >,
  Assert<
    Equal<
      Q.Input<Alternatives["either"]>,
      { readonly limitA: number; readonly limitB: string }
    >
  >,
  Assert<Equal<Q.Services<Alternatives["either"]>, "Decoder">>,
  Assert<
    Equal<
      Q.Row<Alternatives["either"]>,
      { readonly id: number } | { readonly label: string }
    >
  >,
  Assert<Equal<Q.Services<Alternatives["filtered"]>, "Decoder">>,
  Assert<Equal<Alternatives["command"]["kind"], "command">>,
  Assert<Equal<Q.Needs<Alternatives["command"]>, never>>,
  Assert<
    Equal<Q.Input<Alternatives["command"]>, { readonly tenantId: string }>
  >,
  Assert<Equal<Alternatives["returned"]["kind"], "returning">>,
  Assert<
    Equal<
      Q.Input<Alternatives["returned"]>,
      { readonly tenantId: string; readonly tag: string }
    >
  >,
];

function chooseShape<L, R>(flag: boolean, left: L, right: R): L | R {
  return flag ? left : right;
}
export function alternativeProjections(
  flag: boolean,
  compute: Compute.Compute,
  codec: Schema.Codec<string, string, never, "Encoder">,
) {
  const name = Scalar.make("text", codec);
  const fields = chooseShape(flag, { text: name }, { id: Scalar.int4 });
  const fixtures = Q.values(fields, [{ text: "a", id: 1 }]);
  // @ts-expect-error a fixture row must supply the fields of either possible schema
  Q.values(fields, [{ id: 1 }]);
  const source = Q.values({ id: Scalar.int4 }, [{ id: 1 }]);
  const projection = () =>
    chooseShape(
      flag,
      { text: Q.param("value", name) },
      { id: Q.literal(Scalar.int4, 1) },
    );
  const select = Q.select(source, projection);
  const group = Q.groupCount(source, projection, "count");
  const join = Q.innerJoin(
    source,
    source,
    (l, r) => Q.eq(l.id, r.id),
    projection,
  );
  const write = Q.insertInto(
    Q.source("db", ["public", "ids"], source.fields),
    source,
    projection,
  );
  const program = Effect.gen(function* () {
    const plan = yield* compute.plan(select);
    // @ts-expect-error either projection may need the parameter
    compute.execute(plan, {});
    return yield* compute.execute(plan, { value: "a" });
  });
  // @ts-expect-error the selected projection can require the encoder
  void Effect.runPromise(program);
  return { fixtures, select, group, join, write };
}
type Projections = ReturnType<typeof alternativeProjections>;
export type ProjectionContracts = [
  Assert<Equal<Q.Services<Projections["fixtures"]>, "Encoder">>,
  Assert<Equal<Q.Services<Projections["select"]>, "Encoder">>,
  Assert<Equal<Q.Services<Projections["group"]>, "Encoder">>,
  Assert<Equal<Q.Services<Projections["join"]>, "Encoder">>,
  Assert<Equal<Q.Services<Projections["write"]>, "Encoder">>,
  Assert<Equal<Q.Input<Projections["group"]>, { readonly value: string }>>,
  Assert<Equal<Q.Input<Projections["join"]>, { readonly value: string }>>,
  Assert<Equal<Q.Input<Projections["write"]>, { readonly value: string }>>,
];

export function composedContracts(
  choose: boolean,
  codec: Schema.Codec<string, string, never, "Encoder">,
) {
  const records = Q.relation("Records", rowKeys);
  const view = Q.relation("View", rowKeys);
  const other = Q.relation("Other", rowKeys);
  const local = Q.bind(
    view,
    Q.take(Q.from(records), Q.param("limit", Scalar.int4)),
  );
  const independent = Q.bind(other, Q.values(rowKeys, []));
  const implementation = Q.bind(records, serviceful(codec).input);
  const combined = Q.Provider.provide(
    Q.merge(local, independent),
    implementation,
  );
  return {
    used: Q.provide(Q.from(view), combined),
    unused: Q.provide(Q.from(other), combined),
    hidden: Q.provide(Q.from(records), combined),
    partial: Q.provide(
      Q.from(view),
      Q.Provider.provide(local, choose ? implementation : independent),
    ),
    conditional: Q.provide(
      Q.from(view),
      Q.Provider.provide(choose ? local : independent, implementation),
    ),
  };
}

type Composed = ReturnType<typeof composedContracts>;
export type ComposedContracts = [
  Assert<
    Equal<
      Q.Input<Composed["used"]>,
      { readonly limit: number; readonly name: string }
    >
  >,
  Assert<Equal<Q.Services<Composed["used"]>, "Encoder">>,
  Assert<Equal<Q.Needs<Composed["used"]>, never>>,
  Assert<Equal<Q.Input<Composed["unused"]>, {}>>,
  Assert<Equal<Q.Services<Composed["unused"]>, never>>,
  Assert<Equal<Q.Needs<Composed["hidden"]>, "Records">>,
  Assert<Equal<Q.Needs<Composed["partial"]>, "Records">>,
  Assert<Equal<Q.Needs<Composed["conditional"]>, "View">>,
];
