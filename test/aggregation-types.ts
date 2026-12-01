import type { Schema } from "effect";
import { Q, Scalar } from "ehwhat";

type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2
    ? true
    : false;
type Assert<T extends true> = T;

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
