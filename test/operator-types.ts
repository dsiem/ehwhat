import { Schema } from "effect";
import { Q, Scalar } from "ehwhat";

type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2
    ? true
    : false;
type Assert<T extends true> = T;
const one = Q.literal(Scalar.int4, 1);
const big = Q.literal(Scalar.int8, 2n);
const decimal = Q.literal(Scalar.numeric, "3.25");
const nil = Q.literal(Scalar.nullable(Scalar.int4), null);
const yes = Q.literal(Scalar.bool, true);
const text = Q.literal(Scalar.text, "hello");
const rows = Q.values({ n: Scalar.int4 }, []);
const query = Q.select(rows, () => ({
  and: Q.and(yes, Q.param("flag", Scalar.bool), Q.not(yes)),
  or: Q.or(yes, Q.isNull(nil)),
  not: Q.not(Q.eq(nil, one)),
  ne: Q.ne(one, Q.param("other", Scalar.int4)),
  lt: Q.lt(nil, one),
  lte: Q.lte(one, one),
  gt: Q.gt(one, one),
  gte: Q.gte(one, one),
  between: Q.between(one, one, Q.param("upper", Scalar.int4)),
  list: Q.inList(nil, [one, Q.param("option", Scalar.int4)]),
  empty: Q.inList(Q.param("probe", Scalar.nullable(Scalar.int4)), []),
  like: Q.like(text, Q.param("pattern", Scalar.text)),
  add: Q.add(one, one),
  subtract: Q.subtract(big, one),
  multiply: Q.multiply(one, decimal),
  divide: Q.divide(big, big),
  mod: Q.mod(nil, one),
}));
export type OperatorContracts = [
  Assert<
    Equal<
      Q.Input<typeof query>,
      {
        readonly flag: boolean;
        readonly other: number;
        readonly upper: number;
        readonly option: number;
        readonly probe: number | null;
        readonly pattern: string;
      }
    >
  >,
  Assert<
    Equal<
      Q.Row<typeof query>,
      {
        readonly and: boolean;
        readonly or: boolean;
        readonly not: boolean | null;
        readonly ne: boolean;
        readonly lt: boolean | null;
        readonly lte: boolean;
        readonly gt: boolean;
        readonly gte: boolean;
        readonly between: boolean;
        readonly list: boolean | null;
        readonly empty: boolean;
        readonly like: boolean;
        readonly add: number;
        readonly subtract: bigint;
        readonly multiply: string;
        readonly divide: bigint;
        readonly mod: number | null;
      }
    >
  >,
  Assert<Equal<Q.Services<typeof query>, never>>,
];

export function unionArithmetic(choose: boolean) {
  const mixed = choose ? one : big;
  return Q.select(rows, () => ({
    mixed: Q.add(mixed, one),
    decimal: Q.multiply(mixed, decimal),
    nullable: Q.divide(Q.add(nil, big), one),
  }));
}
export type UnionArithmeticContracts = [
  Assert<
    Equal<
      Q.Row<ReturnType<typeof unionArithmetic>>,
      {
        readonly mixed: number | bigint;
        readonly decimal: string;
        readonly nullable: bigint | null;
      }
    >
  >,
];

export function customEncoding(
  codec: Schema.Codec<string, number, "Decoder", "Encoder">,
  patternCodec: Schema.Codec<string, string, "TextDecoder", "TextEncoder">,
) {
  const custom = Scalar.make("int4", codec, "int4");
  const customText = Scalar.make("text", patternCodec, "text");
  return Q.select(rows, () => ({
    value: Q.add(Q.param("left", custom), Q.literal(custom, "2")),
    match: Q.like(Q.param("name", customText), Q.param("pattern", customText)),
    empty: Q.inList(Q.param("retained", custom), []),
  }));
}
export type EncodingContracts = [
  Assert<
    Equal<
      Q.Input<ReturnType<typeof customEncoding>>,
      {
        readonly left: string;
        readonly name: string;
        readonly pattern: string;
        readonly retained: string;
      }
    >
  >,
  Assert<
    Equal<
      Q.Row<ReturnType<typeof customEncoding>>,
      {
        readonly value: number;
        readonly match: boolean;
        readonly empty: boolean;
      }
    >
  >,
  Assert<
    Equal<
      Q.Services<ReturnType<typeof customEncoding>>,
      "Encoder" | "TextEncoder"
    >
  >,
];

export function optionalFilters(include: boolean) {
  const flag = Q.param("flag", Scalar.nullable(Scalar.bool));
  const filters = include ? [flag] : [];
  return Q.select(rows, () => ({
    all: Q.and(...filters),
    any: Q.or(...filters),
    none: Q.or(),
  }));
}
type Filters = ReturnType<typeof optionalFilters>;
export type OptionalFilters = [
  Assert<Equal<Q.Input<Filters>, { readonly flag: boolean | null }>>,
  Assert<
    Equal<
      Q.Row<Filters>,
      {
        readonly all: boolean | null;
        readonly any: boolean | null;
        readonly none: boolean;
      }
    >
  >,
];
// @ts-expect-error Boolean operations require canonical boolean operands.
Q.and(yes, one);
// @ts-expect-error NOT accepts boolean expressions.
Q.not(one);
// @ts-expect-error Comparisons require matching SQL types.
Q.ne(one, big);
// @ts-expect-error Ranges require matching SQL types at both bounds.
Q.between(one, one, text);
// @ts-expect-error Membership checks every candidate's SQL type.
Q.inList(one, [one, text]);
// @ts-expect-error LIKE requires text.
Q.like(text, one);
// @ts-expect-error Arithmetic requires numeric operands.
Q.add(one, text);
// @ts-expect-error Arithmetic requires numeric operands.
Q.divide(yes, one);
const customNumber = Scalar.make("int4", Schema.Number);
// @ts-expect-error Arithmetic requires canonical representations.
Q.multiply(Q.literal(customNumber, 1), one);
const customBool = Scalar.make("boolean", Schema.Boolean);
// @ts-expect-error Boolean operations require canonical representations.
Q.or(yes, Q.literal(customBool, true));
const customText = Scalar.make("text", Schema.String);
// @ts-expect-error LIKE requires canonical text representation.
Q.like(Q.literal(customText, "hello"), text);
// @ts-expect-error Comparisons require matching representations.
Q.lt(Q.literal(customNumber, 1), one);
const decodedNumber = Scalar.make("text", Schema.NumberFromString, "text");
const numberText = Q.literal(decodedNumber, 1);
// @ts-expect-error Comparisons preserve eq's decoded-domain compatibility.
Q.gt(numberText, text);
// @ts-expect-error Ranges check decoded domains on every bound.
Q.between(text, text, numberText);
// @ts-expect-error Membership checks decoded domains on every candidate.
Q.inList(text, [text, numberText]);

export function incompatibleUnions(flag: boolean) {
  const mixed = flag ? big : one;
  // @ts-expect-error Every possible left/right pairing must share its SQL type.
  Q.eq(mixed, one);
  // @ts-expect-error Comparisons reject incompatible SQL-type unions.
  Q.lt(mixed, one);
  // @ts-expect-error Ranges reject incompatible SQL-type unions.
  Q.between(mixed, one, one);
  // @ts-expect-error Membership rejects incompatible SQL-type unions.
  Q.inList(mixed, [one]);
  const mixedParam = Q.param("mixed", flag ? Scalar.int4 : Scalar.int8);
  // @ts-expect-error A descriptor union also requires every SQL-type pairing to agree.
  Q.eq(mixedParam, one);
  // @ts-expect-error Reinterpretation requires one SQL type across all possible inputs.
  Q.reinterpret(mixed, Scalar.int4);
  const descriptor = flag ? Scalar.text : refined;
  Q.literal(descriptor, "hello");
  // @ts-expect-error Every possible descriptor must accept the value.
  Q.literal(descriptor, "other");
  // @ts-expect-error A fixture field has the same encoding contract as a literal.
  Q.values({ label: descriptor }, [{ label: "other" }]);
  const read = Q.select(rows, () => ({ label: Q.param("label", descriptor) }));
  const valid: Q.Input<typeof read> = { label: "hello" };
  // @ts-expect-error The parameter may use the narrower codec.
  const invalid: Q.Input<typeof read> = { label: "other" };
  const mixedRep = flag ? one : Q.literal(customNumber, 1);
  // @ts-expect-error Every possible representation pairing must agree.
  Q.lte(mixedRep, one);
  const mixedDomain = flag ? text : numberText;
  // @ts-expect-error Every possible decoded-domain pairing must be compatible.
  Q.ne(mixedDomain, text);
  const candidates: readonly (typeof text | typeof numberText)[] = [
    text,
    numberText,
  ];
  // @ts-expect-error Array candidates require compatible domains as well as tuple candidates.
  Q.inList(text, candidates);
  Q.inList(mixed, []);
  const canonical = flag ? one : nil;
  Q.eq(canonical, one);
  Q.between(canonical, one, nil);
  Q.inList(canonical, [one, nil]);
  return { valid, invalid };
}
const refined = Scalar.make("text", Schema.Literal("hello"), "text");
Q.eq(Q.literal(refined, "hello"), text);
Q.lt(text, Q.literal(refined, "hello"));
Q.between(text, Q.literal(refined, "hello"), text);
Q.inList(text, [Q.literal(refined, "hello"), text]);

export function directComparisonValues(
  codec: Schema.Codec<string, number, "Decoder", "Encoder">,
  flag: boolean,
) {
  const source = Q.from(
    Q.relation("DirectComparisons", {
      code: Scalar.make("int4", codec),
      id: Scalar.int4,
      parentId: Scalar.nullable(Scalar.int4),
    }),
  );
  const ids = flag ? [1] : [Q.param("id", Scalar.int4)];
  const query = Q.select(source, ({ code, id, parentId }) => ({
    codeMatches: Q.eq(code, "order-2"),
    idMatches: Q.inList(id, ids),
    parentUnknown: Q.eq(parentId, null),
    noParents: Q.inList(parentId, []),
  }));
  const expressionOnly = Q.select(source, ({ code }) => ({
    codeMatches: Q.eq(code, code),
  }));
  return { query, expressionOnly };
}
type DirectComparisons = ReturnType<typeof directComparisonValues>;
export type DirectComparisonContracts = [
  Assert<Equal<Q.Input<DirectComparisons["query"]>, { readonly id: number }>>,
  Assert<Equal<Q.Services<DirectComparisons["query"]>, "Encoder">>,
  Assert<Equal<Q.Services<DirectComparisons["expressionOnly"]>, never>>,
  Assert<
    Equal<
      Q.Row<DirectComparisons["query"]>,
      {
        readonly codeMatches: boolean;
        readonly idMatches: boolean;
        readonly parentUnknown: boolean | null;
        readonly noParents: boolean;
      }
    >
  >,
];

export function invalidDirectComparisons(flag: boolean) {
  const label = Q.param("label", flag ? Scalar.text : refined);
  Q.eq(label, "hello");
  // @ts-expect-error Each possible codec must accept the direct value.
  Q.eq(label, "other");
  // @ts-expect-error The int4 codec expects numbers.
  Q.eq(one, 1n);
  // @ts-expect-error A nonnullable int4 codec cannot encode null.
  Q.ne(one, null);
  // @ts-expect-error A direct list value cannot mask an incompatible expression.
  Q.inList(one, [1, big]);
  // @ts-expect-error Both range bounds must satisfy the anchor codec.
  Q.between(one, 1, "2");
  // @ts-expect-error A plain string is outside the number-valued text codec's domain.
  Q.like(numberText, "1%");
}

export function promoteSummary(flag: boolean) {
  const product = Q.multiply(flag ? one : big, one);
  return Q.aggregate(
    rows,
    () => ({}),
    ({ rows }) => ({
      total: rows.sum(() => Q.add(product, one)),
    }),
  );
}
export type PromotedSummary = Assert<
  Equal<
    Q.Row<ReturnType<typeof promoteSummary>>,
    { readonly total: bigint | string | null }
  >
>;
