import type { Schema } from "effect";
import { Q, Scalar } from "ehwhat";

type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2
    ? true
    : false;
type Assert<T extends true> = T;

type LabelCodec = Schema.Codec<number, string, "read-label", "write-label">;
function nullableContracts(
  codec: LabelCodec,
  flag: boolean,
  widened: Scalar.Scalar<"text", LabelCodec, boolean>,
) {
  const required = Scalar.make("text", codec);
  const once = Scalar.nullable(required);
  return {
    once,
    repeated: Scalar.nullable(once),
    either: Scalar.nullable(flag ? required : once),
    widened: Scalar.nullable(widened),
  };
}
type Nullable = ReturnType<typeof nullableContracts>;
export type NullableContracts = [
  Assert<Equal<Nullable["once"], Nullable["repeated"]>>,
  Assert<Equal<Nullable["once"], Nullable["either"]>>,
  Assert<
    Equal<
      Nullable["once"]["schema"]["members"],
      readonly [Schema.Null, LabelCodec]
    >
  >,
  Assert<Equal<Nullable["widened"]["nullable"], true>>,
  Assert<Equal<Extract<"members", keyof Nullable["widened"]["schema"]>, never>>,
  Assert<Equal<Nullable["widened"]["schema"]["Type"], number | null>>,
  Assert<Equal<Nullable["widened"]["schema"]["Encoded"], string | null>>,
  Assert<
    Equal<Nullable["widened"]["schema"]["DecodingServices"], "read-label">
  >,
  Assert<
    Equal<Nullable["widened"]["schema"]["EncodingServices"], "write-label">
  >,
];

export function report(
  codec: Schema.Codec<number, string, "read-label", "write-label">,
) {
  const label = Scalar.make("text", codec);
  const source = Q.from(
    Q.relation("Events", {
      id: Scalar.int8,
      x: Scalar.nullable(Scalar.int4),
      cost: Scalar.numeric,
      label,
    }),
  );
  return Q.aggregate(
    source,
    (row) => ({ label: row.label, extra: Q.param("group", label) }),
    ({ key, rows }) => ({
      key: key.label,
      all: rows.count(),
      present: rows.count(() => Q.param("arg", label)),
      total: rows.sum((row) => row.x),
      wide: rows.sum((row) => row.id),
      num: rows.sum((row) => row.cost),
      avg: rows.avg((row) => row.x),
      min: rows.min((row) => row.label),
      max: rows.max((row) => row.x),
      exact: Q.eq(rows.count(), Q.param("expected", Scalar.int8)),
    }),
  );
}

type Report = ReturnType<typeof report>;
export type Contracts = [
  Assert<Equal<Q.Needs<Report>, "Events">>,
  Assert<
    Equal<
      Q.Input<Report>,
      {
        readonly group: number;
        readonly arg: number;
        readonly expected: bigint;
      }
    >
  >,
  Assert<Equal<Q.Services<Report>, "read-label" | "write-label">>,
  Assert<
    Equal<
      Q.Row<Report>,
      {
        readonly key: number;
        readonly all: bigint;
        readonly present: bigint;
        readonly total: bigint | null;
        readonly wide: string | null;
        readonly num: string | null;
        readonly avg: string | null;
        readonly min: number | null;
        readonly max: number | null;
        readonly exact: boolean;
      }
    >
  >,
];

const metadata = Symbol("metadata");
const projected = Q.aggregate(
  Q.values({}, [{}]),
  () => ({}),
  ({ rows }) => ({
    [metadata]: rows.count(() => Q.param("ignored", Scalar.text)),
    count: rows.count(),
  }),
);
export type ProjectionNames = [
  Assert<Equal<Q.Row<typeof projected>, { readonly count: bigint }>>,
  Assert<Equal<Q.Input<typeof projected>, {}>>,
];

const flag = Q.param("flag", Scalar.bool);
const total = Q.groupCount(
  Q.where(Q.values({}, [{}]), () => flag),
  () => ({}),
  "n",
);
export type GlobalCount = [
  Assert<Equal<Q.Input<typeof total>, { readonly flag: boolean }>>,
  Assert<Equal<Q.Services<typeof total>, never>>,
  Assert<Equal<Q.Row<typeof total>, { readonly n: bigint }>>,
];

const teams = Q.from(Q.relation("Teams", { team: Scalar.text }));
const countsByTeam = teams.pipe(
  Q.groupCount((row) => ({ team: row.team }), "n"),
  Q.where((row) => Q.gte(row.n, Q.param("minimum", Scalar.int8))),
  Q.orderBy((row) => [Q.asc(row.team)]),
);
export type GroupPipeline = [
  Assert<Equal<Q.Needs<typeof countsByTeam>, "Teams">>,
  Assert<Equal<Q.Input<typeof countsByTeam>, { readonly minimum: bigint }>>,
  Assert<Equal<Q.Services<typeof countsByTeam>, never>>,
  Assert<
    Equal<
      Q.Row<typeof countsByTeam>,
      { readonly team: string; readonly n: bigint }
    >
  >,
];

// @ts-expect-error The count alias cannot duplicate a grouping field.
teams.pipe(Q.groupCount((row) => ({ team: row.team }), "team"));
