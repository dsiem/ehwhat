import type { Schema } from "effect";
import { dual } from "effect/Function";
import { type Pipeable, Prototype } from "effect/Pipeable";
import type * as IR from "./ir.js";
import * as Scalar from "./scalar.js";
import {
  type CompatibleFields,
  type InsertMismatch,
  type JoinFields,
  type SetFields,
  type SetMismatch,
  joinProjectionFields,
  nullableField,
  setOutputFields,
} from "./relational-fields.js";
import * as Operators from "./scalar-operators.js";

const queryType: unique symbol = Symbol("Query");
const statements = new WeakSet<object>();

export function isStatement(value: unknown): value is Statement {
  return typeof value === "object" && value !== null && statements.has(value);
}
function checked<T extends object>(value: T, registry: WeakSet<object>): T {
  if (!registry.has(value))
    throw new TypeError("Expected a value constructed by ehwhat");
  return value;
}
function register<T extends object>(
  value: T,
  registry: WeakSet<object>,
): Readonly<T> {
  registry.add(value);
  return Object.freeze(value);
}

interface StatementContract<F extends IR.Fields, I, N, R> {
  readonly fields: F;
  readonly [queryType]:
    | {
        readonly input: (input: I) => void;
        readonly needs: N;
        readonly services: R;
      }
    | undefined;
}

export interface Query<
  F extends IR.Fields = IR.Fields,
  I = never,
  N = unknown,
  R = unknown,
>
  extends StatementContract<F, I, N, R>, Pipeable {
  readonly kind: "read";
  readonly node: IR.RelNode;
}
export interface Command<
  I = never,
  N = unknown,
  R = unknown,
> extends StatementContract<NoInputs, I, N, R> {
  readonly kind: "command";
  readonly node: IR.Insert;
}
export interface Returning<
  F extends IR.Fields = IR.Fields,
  I = never,
  N = unknown,
  R = unknown,
> extends StatementContract<F, I, N, R> {
  readonly kind: "returning";
  readonly node: IR.Insert;
}
export type Statement<
  F extends IR.Fields = IR.Fields,
  I = never,
  N = unknown,
  R = unknown,
> = Query<F, I, N, R> | Command<I, N, R> | Returning<F, I, N, R>;

function readNode(input: Query): IR.RelNode {
  const statement: Statement = checked(input, statements);
  if (statement.kind !== "read")
    throw new TypeError("A write cannot be composed as a relation");
  return statement.node;
}
type Meta<Q extends Statement> = NonNullable<Q[typeof queryType]>;
type Expand<T> = { readonly [K in keyof T]: T[K] };
type RequiredInput<Inputs> = [Inputs] extends [never]
  ? NoInputs
  : [Inputs] extends [(input: infer I) => void]
    ? I
    : never;
export type Input<Q extends Statement> = Expand<
  RequiredInput<Meta<Q>["input"]>
>;
export type Needs<Q extends Statement> = Meta<Q>["needs"];
type InputValue<C extends IR.Column> = RequiredInput<
  C extends IR.Column ? (value: IR.ColumnValue<C>) => void : never
>;
type RowOf<F extends IR.Fields> = {
  readonly [K in keyof F]: IR.ColumnValue<F[K]>;
};
export type Row<Q extends Statement> = RowOf<Q["fields"]>;
type Encoding<Q extends Statement> = Meta<Q>["services"];
type EntryValue<F> = F extends unknown ? F[Exclude<keyof F, symbol>] : never;
type Decoding<F extends IR.Fields> =
  EntryValue<F>["schema"]["DecodingServices"];
type FixtureRow<F extends IR.Fields> = {
  readonly [K in keyof F as IR.SqlFieldName<K>]: InputValue<F[K]>;
} & Partial<Record<Extract<keyof F, symbol>, unknown>>;
type FixtureInput<F extends IR.Fields> = object &
  RequiredInput<F extends IR.Fields ? (row: FixtureRow<F>) => void : never>;
export type Services<Q extends Statement> = Encoding<Q> | Decoding<Q["fields"]>;

type NoInputs = Record<never, never>;
type FieldKey<F> = IR.SqlFieldName<keyof F>;
type KeyList<F> = readonly (readonly FieldKey<F>[])[];
const declarationType: unique symbol = Symbol("Declaration");
const declarations = new WeakSet<object>();
const tables = new WeakSet<object>();
export interface Logical<
  Name extends string,
  F extends IR.Fields,
  Identity extends string | symbol = Name,
>
  extends IR.Relation {
  readonly [declarationType]: Identity;
  readonly name: Name;
  readonly fields: F;
}
export interface Physical<F extends IR.Fields> extends IR.Source {
  readonly [declarationType]: "table";
  readonly fields: F;
}

function freezeKeys(keys: IR.Keys): IR.Keys {
  return Object.freeze(keys.map((key) => Object.freeze([...key])));
}
function freezeFields<F extends IR.Fields>(fields: F): IR.NamedFields<F> {
  const entries = Object.entries(fields);
  for (const [, column] of entries) {
    if (!Scalar.isScalar(column))
      throw new TypeError("Fields must contain scalar descriptors");
  }
  return Object.freeze(Object.fromEntries(entries)) as IR.NamedFields<F>;
}
// A literal key identifies one value. A union or an index signature can identify many.
type SingleLiteral<K extends PropertyKey, Whole = K> = K extends unknown
  ? [Whole] extends [K]
    ? {} extends Record<K, true>
      ? never
      : K
    : never
  : never;
export function relation<const Name extends string, const F extends IR.Fields>(
  name: Name & SingleLiteral<Name>,
  fields: F,
  keys?: KeyList<F>,
): Logical<Name, IR.NamedFields<F>>;
export function relation<
  const Name extends string,
  const F extends IR.Fields,
  const Id extends symbol,
>(
  name: Name,
  fields: F,
  keys: KeyList<F>,
  identity: Id & SingleLiteral<Id>,
): Logical<Name, IR.NamedFields<F>, Id>;
export function relation<const Name extends string, const F extends IR.Fields>(
  name: Name,
  fields: F,
  keys: KeyList<F> = [],
  identity?: symbol,
): Logical<Name, IR.NamedFields<F>, Name | symbol> {
  return register(
    {
      [declarationType]: identity ?? name,
      identity: identity ?? name,
      id: identity ?? Symbol(name),
      name,
      fields: freezeFields(fields),
      keys: freezeKeys(keys),
    },
    declarations,
  );
}
export function source<const F extends IR.Fields>(
  domain: string,
  table: readonly [schema: string, table: string],
  fields: F,
  keys: KeyList<F> = [],
): Physical<IR.NamedFields<F>> {
  return register(
    {
      [declarationType]: "table" as const,
      domain,
      table: Object.freeze([...table]),
      fields: freezeFields(fields),
      keys: freezeKeys(keys),
    },
    tables,
  );
}
function query<F extends IR.Fields, I, N, R>(
  node: IR.RelNode & { readonly fields: F },
): Query<F, I, N, R> {
  return register(
    {
      kind: "read" as const,
      fields: node.fields,
      node: Object.freeze(node),
      pipe: Prototype.pipe,
      [queryType]: undefined,
    },
    statements,
  );
}
export function from<
  const Id extends string | symbol,
  const F extends IR.Fields,
>(logical: Logical<string, F, Id>): Query<F, NoInputs, Id, never> {
  return query({
    _tag: "From",
    relation: checked(logical, declarations),
    fields: logical.fields,
  });
}
export function table<const F extends IR.Fields>(
  physical: Physical<F>,
): Query<F, NoInputs, never, never> {
  return query({
    _tag: "Table",
    source: checked(physical, tables),
    fields: physical.fields,
  });
}
export function values<const F extends IR.Fields>(
  shape: F,
  rows: ReadonlyArray<NoInfer<FixtureInput<F>>>,
  keys: KeyList<F> = [],
): Query<
  IR.NamedFields<F>,
  NoInputs,
  never,
  EntryValue<F>["schema"]["EncodingServices"]
> {
  const fields = freezeFields(shape);
  return query({
    _tag: "Values",
    fields,
    rows: Object.freeze(rows.map((row) => Object.freeze({ ...row }))),
    keys: freezeKeys(keys),
  });
}

const expressionType: unique symbol = Symbol("Expression");
const expressions = new WeakSet<object>();
export interface Expr<C extends IR.Column = IR.Column, I = never, R = unknown> {
  readonly column: C;
  readonly node: IR.Expression;
  readonly [expressionType]:
    | { readonly input: (input: I) => void; readonly services: R }
    | undefined;
}
type ExprMeta<E extends Expr> = NonNullable<E[typeof expressionType]>;
type ExprInput<E extends Expr> = RequiredInput<ExprMeta<E>["input"]>;
type ExprServices<E extends Expr> = ExprMeta<E>["services"];
type Columns<F extends IR.Fields> = {
  readonly [K in keyof F]: Expr<F[K], NoInputs, never>;
};
type Selection = Readonly<Record<string, Expr>>;
type Selected<F extends Selection> = {
  readonly [K in keyof F as IR.SqlFieldName<K>]: F[K]["column"];
};
function expr<C extends IR.Column, I, R>(
  column: C,
  node: IR.Expression,
): Expr<C, I, R> {
  return register(
    { column, node: Object.freeze(node), [expressionType]: undefined },
    expressions,
  );
}

function columns<F extends IR.Fields>(fields: F, binder: symbol): Columns<F> {
  return Object.freeze(
    Object.fromEntries(
      Object.entries(fields).map(([name, column]) => [
        name,
        expr(column, { _tag: "Column", binder, name }),
      ]),
    ),
  ) as Columns<F>;
}

export function param<const Name extends string, C extends IR.Column>(
  name: Name,
  column: C,
): Expr<
  C,
  Readonly<Record<Name, InputValue<C>>>,
  C["schema"]["EncodingServices"]
> {
  if (!Scalar.isScalar(column))
    throw new TypeError("Expected a scalar descriptor");
  return expr(column, { _tag: "Param", name, id: Symbol(name), column });
}
export function literal<C extends IR.Column>(
  column: C,
  value: NoInfer<InputValue<C>>,
): Expr<C, NoInputs, C["schema"]["EncodingServices"]> {
  if (!Scalar.isScalar(column))
    throw new TypeError("Expected a scalar descriptor");
  return expr(column, { _tag: "Literal", column, value });
}
type DomainMismatch<
  A extends IR.Column,
  B extends IR.Column,
> = A extends IR.Column
  ? B extends IR.Column
    ? [NonNullable<IR.ColumnValue<A>>] extends [NonNullable<IR.ColumnValue<B>>]
      ? never
      : [NonNullable<IR.ColumnValue<B>>] extends [
            NonNullable<IR.ColumnValue<A>>,
          ]
        ? never
        : true
    : never
  : never;
type Comparable<A extends Expr, B extends Expr> = [
  | IR.StorageMismatch<A["column"], B["column"]>
  | DomainMismatch<A["column"], B["column"]>,
] extends [never]
  ? unknown
  : never;

type LiteralOperand = string | number | bigint | boolean | null;
type ComparisonOperand = Expr | LiteralOperand;
type LiteralCheck<A extends Expr, B extends ComparisonOperand> = [
  Exclude<B, Expr>,
] extends [InputValue<A["column"]>]
  ? unknown
  : never;
type ComparisonCheck<
  A extends Expr,
  B extends ComparisonOperand,
> = LiteralCheck<A, B> & Comparable<A, Extract<B, Expr>>;
type ComparisonColumn<
  A extends Expr,
  B extends ComparisonOperand,
> = Operators.BooleanResult<A["column"] | Extract<B, Expr>["column"]>;
type ComparisonResult<
  A extends Expr,
  B extends ComparisonOperand,
  C extends IR.Column = ComparisonColumn<A, B>,
> = Expr<
  C,
  ExprInput<A> & ExprInput<Extract<B, Expr>>,
  | ExprServices<A>
  | ExprServices<Extract<B, Expr>>
  | ([Exclude<B, Expr>] extends [never]
      ? never
      : A["column"]["schema"]["EncodingServices"])
>;

function comparisonOperand(anchor: Expr, value: ComparisonOperand): Expr {
  if (
    value === null ||
    typeof value === "string" ||
    typeof value === "number" ||
    typeof value === "bigint" ||
    typeof value === "boolean"
  ) {
    return literal(checked(anchor, expressions).column, value);
  }
  return value;
}

export function eq<A extends Expr, B extends ComparisonOperand>(
  left: A,
  right: B & NoInfer<ComparisonCheck<A, B>>,
): ComparisonResult<A, B> {
  const lhs = checked(left, expressions);
  const rhs = checked(comparisonOperand(lhs, right), expressions);
  const output = Operators.operatorOutput("eq", [lhs.column, rhs.column]);
  return expr(output as ComparisonColumn<A, B>, {
    _tag: "Eq",
    left: lhs.node,
    right: rhs.node,
  });
}
type Canonical<T extends IR.SqlType, N extends boolean = boolean> = Expr<
  {
    [K in T]: IR.Column & {
      readonly sqlType: K;
      readonly representation: K;
      readonly nullable: N;
    };
  }[T]
>;
type Numeric = Canonical<Operators.NumericType>;

function scalarCall<C extends IR.Column, I, R>(
  operator: IR.ScalarOperator,
  operands: readonly Expr[],
): Expr<C, I, R> {
  const args = Object.freeze(
    operands.map((value) => checked(value, expressions).node),
  );
  const node = { _tag: "ScalarCall", operator, args } as IR.ScalarCall;
  return expr(
    Operators.operatorOutput(
      operator,
      operands.map((value) => value.column),
    ) as C,
    node,
  );
}

function comparison(operator: "ne" | "lt" | "lte" | "gt" | "gte") {
  return function <A extends Expr, B extends ComparisonOperand>(
    left: A,
    right: B & NoInfer<ComparisonCheck<A, B>>,
  ): ComparisonResult<A, B> {
    return scalarCall(operator, [left, comparisonOperand(left, right)]);
  };
}
export const ne = comparison("ne");
export const lt = comparison("lt");
export const lte = comparison("lte");
export const gt = comparison("gt");
export const gte = comparison("gte");

function logical(operator: "and" | "or") {
  return function <const E extends readonly Predicate[]>(
    ...operands: E
  ): Expr<
    Operators.BooleanResult<E[number]["column"]>,
    ExprInput<E[number]>,
    ExprServices<E[number]>
  > {
    return scalarCall(operator, operands);
  };
}
export const and = logical("and");
export const or = logical("or");
export function not<E extends Predicate>(
  value: E,
): Expr<Operators.BooleanResult<E["column"]>, ExprInput<E>, ExprServices<E>> {
  return scalarCall("not", [value]);
}

export function between<
  A extends Expr,
  B extends ComparisonOperand,
  C extends ComparisonOperand,
>(
  value: A,
  lower: B & NoInfer<ComparisonCheck<A, B>>,
  upper: C & NoInfer<ComparisonCheck<A, C>>,
): ComparisonResult<A, B | C> {
  return scalarCall("between", [
    value,
    comparisonOperand(value, lower),
    comparisonOperand(value, upper),
  ]);
}
export function inList<
  A extends Expr,
  const L extends readonly ComparisonOperand[],
>(
  value: A,
  options: L &
    NoInfer<{
      readonly [K in keyof L]: ComparisonCheck<A, L[K]>;
    }>,
): ComparisonResult<
  A,
  L[number],
  L["length"] extends 0 ? typeof Scalar.bool : ComparisonColumn<A, L[number]>
> {
  return scalarCall("inList", [
    value,
    ...options.map((option) => comparisonOperand(value, option)),
  ]);
}
export function like<
  A extends Canonical<"text">,
  B extends Canonical<"text"> | LiteralOperand,
>(value: A, pattern: B & NoInfer<LiteralCheck<A, B>>): ComparisonResult<A, B> {
  return scalarCall("like", [value, comparisonOperand(value, pattern)]);
}

function arithmetic(
  operator: "add" | "subtract" | "multiply" | "divide" | "mod",
) {
  return function <A extends Numeric, B extends Numeric>(
    left: A,
    right: B,
  ): Expr<
    Operators.NumericResult<A["column"], B["column"]>,
    ExprInput<A> & ExprInput<B>,
    ExprServices<A> | ExprServices<B>
  > {
    return scalarCall(operator, [left, right]);
  };
}
export const add = arithmetic("add");
export const subtract = arithmetic("subtract");
export const multiply = arithmetic("multiply");
export const divide = arithmetic("divide");
export const mod = arithmetic("mod");

export function reinterpret<
  E extends Expr,
  C extends IR.Column & {
    readonly sqlType: NoInfer<SingleLiteral<E["column"]["sqlType"]>>;
    readonly nullable: true extends NoInfer<E["column"]["nullable"]>
      ? true
      : boolean;
  },
>(expression: E, destination: C): Expr<C, ExprInput<E>, ExprServices<E>> {
  if (!Scalar.isScalar(destination))
    throw new TypeError("Expected a scalar descriptor");
  return expr(destination, {
    _tag: "Reinterpret",
    expression: checked(expression, expressions).node,
    column: destination,
  });
}
export function isNull<A extends Expr>(
  value: A,
): Expr<typeof Scalar.bool, ExprInput<A>, ExprServices<A>> {
  return expr(Scalar.bool, {
    _tag: "IsNull",
    expression: checked(value, expressions).node,
  });
}
type Predicate = Canonical<"boolean">;
type Filtered<Q extends Query, P extends Predicate> = Query<
  Q["fields"],
  Input<Q> & ExprInput<P>,
  Needs<Q>,
  Encoding<Q> | ExprServices<P>
>;
function filterQuery<Q extends Query, P extends Predicate>(
  input: Q,
  predicate: (row: Columns<Q["fields"]>) => P,
): Filtered<Q, P> {
  const binder = Symbol("where");
  return query({
    _tag: "Where",
    fields: input.fields,
    input: readNode(input),
    binder,
    predicate: checked(predicate(columns(input.fields, binder)), expressions)
      .node,
  });
}
// In a pipe the preceding query types the callback. A standalone transform
// learns the full query contract when it is applied.
export const where = dual<
  <Q extends Query<F>, P extends Predicate, F extends IR.Fields = Q["fields"]>(
    predicate: (row: Columns<F>) => P,
  ) => Query<F> extends Q
    ? <Self extends Q>(input: Self) => Filtered<Self, P>
    : (input: Q) => Filtered<Q, P>,
  typeof filterQuery
>(2, filterQuery);

function project<S extends Selection>(selection: S) {
  const entries = Object.entries(selection);
  const fields = Object.freeze(
    Object.fromEntries(entries.map(([name, value]) => [name, value.column])),
  ) as Selected<S>;
  const projection = Object.freeze(
    Object.fromEntries(
      entries.map(([name, value]) => [name, checked(value, expressions).node]),
    ),
  );
  return { fields, projection };
}
type Projected<Q extends Query, S extends Selection> = Query<
  Selected<S>,
  Input<Q> & ExprInput<EntryValue<S>>,
  Needs<Q>,
  Encoding<Q> | ExprServices<EntryValue<S>>
>;
function selectQuery<Q extends Query, S extends Selection>(
  input: Q,
  pick: (row: Columns<Q["fields"]>) => S,
): Projected<Q, S> {
  const binder = Symbol("select");
  const { fields, projection } = project(pick(columns(input.fields, binder)));
  return query({
    _tag: "Select",
    fields,
    input: readNode(input),
    binder,
    projection,
  });
}
export const select = dual<
  <Q extends Query<F>, S extends Selection, F extends IR.Fields = Q["fields"]>(
    pick: (row: Columns<F>) => S,
  ) => Query<F> extends Q
    ? <Self extends Q>(input: Self) => Projected<Self, S>
    : (input: Q) => Projected<Q, S>,
  typeof selectQuery
>(2, selectQuery);

type Join<K extends IR.JoinKind> = <
  L extends Query,
  R extends Query,
  P extends Predicate,
  S extends Selection,
>(
  left: L,
  right: R,
  predicate: (l: Columns<L["fields"]>, r: Columns<R["fields"]>) => P,
  pick: (
    l: Columns<JoinFields<K, L["fields"], R["fields"]>[0]>,
    r: Columns<JoinFields<K, L["fields"], R["fields"]>[1]>,
  ) => S,
) => Query<
  Selected<S>,
  Input<L> & Input<R> & ExprInput<P> & ExprInput<EntryValue<S>>,
  Needs<L> | Needs<R>,
  Encoding<L> | Encoding<R> | ExprServices<P> | ExprServices<EntryValue<S>>
>;

function join<K extends IR.JoinKind>(kind: K): Join<K> {
  return (left, right, predicate, pick) => {
    const leftBinder = Symbol("join.left");
    const rightBinder = Symbol("join.right");
    const on = checked(
      predicate(
        columns(left.fields, leftBinder),
        columns(right.fields, rightBinder),
      ),
      expressions,
    ).node;
    const [lhs, rhs] = joinProjectionFields(kind, left.fields, right.fields);
    const { fields, projection } = project(
      pick(columns(lhs, leftBinder), columns(rhs, rightBinder)),
    );
    return query({
      _tag: "Join",
      kind,
      fields,
      left: readNode(left),
      right: readNode(right),
      leftBinder,
      rightBinder,
      on,
      projection,
    });
  };
}
export const innerJoin = join("inner");
export const leftJoin = join("left");
export const rightJoin = join("right");
export const fullJoin = join("full");

export function distinct<Q extends Query>(
  input: Q,
): Query<Q["fields"], Input<Q>, Needs<Q>, Encoding<Q>> {
  return query({
    _tag: "Distinct",
    input: readNode(input),
    fields: input.fields,
  });
}

type CompatibleOperand<
  Op extends IR.SetOperator,
  L extends Query,
  R extends Query,
> = R &
  NoInfer<
    [SetMismatch<Op, L["fields"], R["fields"]>] extends [never]
      ? unknown
      : never
  >;

type SetOperation<Op extends IR.SetOperator> = <
  L extends Query,
  R extends Query,
>(
  left: L,
  right: CompatibleOperand<Op, L, R>,
) => Query<
  SetFields<Op, L["fields"], R["fields"]>,
  Input<L> & Input<R>,
  Needs<L> | Needs<R>,
  Encoding<L> | Encoding<R>
>;

function setOperation<Op extends IR.SetOperator>(
  operator: Op,
): SetOperation<Op> {
  return function <L extends Query, R extends Query>(
    left: L,
    right: CompatibleOperand<Op, L, R>,
  ) {
    const fields = setOutputFields<Op, L["fields"], R["fields"]>(
      operator,
      left.fields,
      right.fields,
    );
    return query({
      _tag: "Set",
      operator,
      fields,
      left: readNode(left),
      right: readNode(right),
    });
  };
}

export const union = setOperation("union");
export const intersect = setOperation("intersect");
export const except = setOperation("except");

type OrderedScalar = Scalar.Scalar<
  Operators.NumericType | "text",
  Schema.Top,
  boolean
>;
type AggregateSelector<F extends IR.Fields, E extends Expr> = (
  row: Columns<F>,
) => E;

function aggregateRows<F extends IR.Fields>(fields: F, scope: symbol) {
  function argument<E extends Expr>(
    select: AggregateSelector<F, E>,
  ): { readonly column: E["column"]; readonly argument: IR.AggregateArgument } {
    const binder = Symbol("aggregate.row");
    const value = checked(select(columns(fields, binder)), expressions);
    return {
      column: value.column,
      argument: Object.freeze({ binder, expression: value.node }),
    };
  }
  function count(): Expr<typeof Scalar.int8, NoInputs, never>;
  function count<E extends Expr>(
    select: AggregateSelector<F, E>,
  ): Expr<typeof Scalar.int8, ExprInput<E>, ExprServices<E>>;
  function count<E extends Expr>(select?: AggregateSelector<F, E>): Expr {
    return expr(Scalar.int8, {
      _tag: "AggregateCall",
      scope,
      name: "count",
      ...(select !== undefined && { argument: argument(select).argument }),
    });
  }
  function sum<E extends Numeric>(select: AggregateSelector<F, E>) {
    const value = argument(select);
    type T = E["column"]["sqlType"];
    const type: T = value.column.sqlType;
    return expr<
      (typeof Operators.sumColumns)[T],
      ExprInput<E>,
      ExprServices<E>
    >(Operators.sumColumns[type] ?? Operators.averageColumn, {
      _tag: "AggregateCall",
      scope,
      name: "sum",
      argument: value.argument,
    });
  }
  function avg<E extends Numeric>(select: AggregateSelector<F, E>) {
    return expr<typeof Operators.averageColumn, ExprInput<E>, ExprServices<E>>(
      Operators.averageColumn,
      {
        _tag: "AggregateCall",
        scope,
        name: "avg",
        argument: argument(select).argument,
      },
    );
  }
  function extremum(name: "min" | "max") {
    return <E extends Expr<OrderedScalar>>(select: AggregateSelector<F, E>) => {
      const value = argument(select);
      const output = nullableField(value.column);
      return expr<typeof output, ExprInput<E>, ExprServices<E>>(output, {
        _tag: "AggregateCall",
        scope,
        name,
        argument: value.argument,
      });
    };
  }
  return Object.freeze({
    count,
    sum,
    avg,
    min: extremum("min"),
    max: extremum("max"),
  });
}

type GroupContext<F extends IR.Fields, K extends Selection> = {
  readonly key: Columns<Selected<K>>;
  readonly rows: ReturnType<typeof aggregateRows<F>>;
};

function aggregateQuery<
  Q extends Query,
  K extends Selection,
  S extends Selection,
>(
  operation: IR.GroupOperation,
  input: Q,
  group: (row: Columns<Q["fields"]>) => K,
  pick: (group: GroupContext<Q["fields"], K>) => S,
): Query<
  Selected<S>,
  Input<Q> & ExprInput<EntryValue<K>> & ExprInput<EntryValue<S>>,
  Needs<Q>,
  Encoding<Q> | ExprServices<EntryValue<K>> | ExprServices<EntryValue<S>>
> {
  const binder = Symbol("group.input");
  const keyBinder = Symbol("group.key");
  const aggregateScope = Symbol("aggregate.scope");
  const keys = project(group(columns(input.fields, binder)));
  const { fields, projection } = project(
    pick({
      key: columns(keys.fields, keyBinder),
      rows: aggregateRows(input.fields, aggregateScope),
    }),
  );
  return query({
    ...operation,
    input: readNode(input),
    binder,
    keyBinder,
    aggregateScope,
    keyFields: keys.fields,
    group: keys.projection,
    fields,
    projection,
  });
}

export function aggregate<
  Q extends Query,
  K extends Selection,
  S extends Selection,
>(
  input: Q,
  group: (row: Columns<Q["fields"]>) => K,
  pick: (group: GroupContext<Q["fields"], K>) => S,
) {
  return aggregateQuery({ _tag: "Aggregate" }, input, group, pick);
}

type Counted<Q extends Query, S extends Selection, Name extends string> = Query<
  Selected<S> & Readonly<Record<Name, typeof Scalar.int8>>,
  Input<Q> & ExprInput<EntryValue<S>>,
  Needs<Q>,
  Encoding<Q> | ExprServices<EntryValue<S>>
>;
function countQuery<
  Q extends Query,
  S extends Selection = {},
  const Name extends string = string,
>(
  input: Q,
  group: (
    row: Columns<Q["fields"]>,
  ) => S & { readonly [K in NoInfer<Name>]?: never },
  countName: Name & SingleLiteral<Name>,
): Counted<Q, S, Name>;
function countQuery<Q extends Query>(
  input: Q,
  group: (row: Columns<Q["fields"]>) => Selection,
  countName: string,
) {
  return aggregateQuery(
    { _tag: "GroupCount", countName },
    input,
    group,
    ({ key, rows }) => ({ ...key, [countName]: rows.count() }),
  );
}
export const groupCount = dual<
  <
    Q extends Query<F>,
    S extends Selection,
    const Name extends string,
    F extends IR.Fields = Q["fields"],
  >(
    group: (row: Columns<F>) => S & { readonly [K in NoInfer<Name>]?: never },
    countName: Name & SingleLiteral<Name>,
  ) => Query<F> extends Q
    ? <Self extends Q>(input: Self) => Counted<Self, S, Name>
    : (input: Q) => Counted<Q, S, Name>,
  typeof countQuery
>(3, countQuery);

export interface Ordering<E extends Expr = Expr> {
  readonly expression: E;
  readonly direction: "ASC" | "DESC";
}
export function asc<E extends Expr>(expression: E): Ordering<E> {
  return Object.freeze({ expression, direction: "ASC" });
}
export function desc<E extends Expr>(expression: E): Ordering<E> {
  return Object.freeze({ expression, direction: "DESC" });
}
type Ordered<Q extends Query, O extends readonly Ordering[]> = Query<
  Q["fields"],
  Input<Q> & ExprInput<O[number]["expression"]>,
  Needs<Q>,
  Encoding<Q> | ExprServices<O[number]["expression"]>
>;
function orderQuery<Q extends Query, const O extends readonly Ordering[]>(
  input: Q,
  by: (row: Columns<Q["fields"]>) => O,
): Ordered<Q, O> {
  const binder = Symbol("order");
  const order = by(columns(input.fields, binder)).map(
    ({ expression, direction }) =>
      Object.freeze({
        expression: checked(expression, expressions).node,
        direction,
      }),
  );
  return query({
    _tag: "Order",
    fields: input.fields,
    input: readNode(input),
    binder,
    order: Object.freeze(order),
  });
}
export const orderBy = dual<
  <
    Q extends Query<F>,
    const O extends readonly Ordering[],
    F extends IR.Fields = Q["fields"],
  >(
    by: (row: Columns<F>) => O,
  ) => Query<F> extends Q
    ? <Self extends Q>(input: Self) => Ordered<Self, O>
    : (input: Q) => Ordered<Q, O>,
  typeof orderQuery
>(2, orderQuery);
type Limit = Canonical<"int4" | "int8", false>;
export function take<Q extends Query, E extends Limit>(
  input: Q,
  limit: E,
): Query<
  Q["fields"],
  Input<Q> & ExprInput<E>,
  Needs<Q>,
  Encoding<Q> | ExprServices<E>
> {
  return query({
    _tag: "Take",
    fields: input.fields,
    input: readNode(input),
    limit: checked(limit, expressions).node,
  });
}

interface Bound<Name = unknown, I = never, N = unknown, R = unknown> {
  readonly name: Name;
  readonly input: (input: I) => void;
  readonly needs: N;
  readonly services: R;
}
const providerType: unique symbol = Symbol("Provider");
const sourceProviders = new WeakSet<object>();
export interface SourceProvider<
  B extends Bound = Bound,
  Supplied extends object = object,
> {
  readonly bindings: readonly IR.Binding[];
  readonly [providerType]:
    | { readonly possible: B; readonly guaranteed: Supplied }
    | undefined;
}
type ProviderMeta<P extends SourceProvider> = NonNullable<
  P[typeof providerType]
>;
type BindingOf<P extends SourceProvider> = ProviderMeta<P>["possible"];
type Guaranteed<P extends SourceProvider> = keyof ProviderMeta<P>["guaranteed"];

type MergedGuarantees<P extends readonly SourceProvider[]> =
  P extends readonly [
    infer First extends SourceProvider,
    ...infer Rest extends readonly SourceProvider[],
  ]
    ? Record<Guaranteed<First> | keyof MergedGuarantees<Rest>, true>
    : {};
type BoundImplementation<Id, Q extends Query> = Q extends Query
  ? Bound<Id, Input<Q>, Needs<Q>, Encoding<Q>>
  : never;
export function bind<
  const Id extends string | symbol,
  const F extends IR.Fields,
  Q extends Query<CompatibleFields<NoInfer<F>>>,
>(
  logical: Logical<string, F, Id>,
  implementation: Q,
): SourceProvider<BoundImplementation<Id, Q>, Record<SingleLiteral<Id>, true>> {
  return register(
    {
      bindings: Object.freeze([
        Object.freeze({
          relation: checked(logical, declarations),
          implementation: readNode(implementation),
        }),
      ]),
      [providerType]: undefined,
    },
    sourceProviders,
  );
}
export function merge<const P extends readonly SourceProvider[]>(
  ...providers: P
): SourceProvider<BindingOf<P[number]>, MergedGuarantees<P>> {
  return register(
    {
      bindings: Object.freeze(
        providers.flatMap((p) => checked(p, sourceProviders).bindings),
      ),
      [providerType]: undefined,
    },
    sourceProviders,
  );
}
type Overlapping<B extends Bound, N> = B extends Bound
  ? [B["name"] & N] extends [never]
    ? never
    : B
  : never;
type Requirements = Pick<Bound, "input" | "needs" | "services">;
type Supplied<
  C extends Requirements,
  P extends SourceProvider,
  Reachable extends Bound = Overlapping<BindingOf<P>, C["needs"]>,
> = {
  readonly input: RequiredInput<C["input"] | Reachable["input"]>;
  readonly needs: Exclude<C["needs"], Guaranteed<P>> | Reachable["needs"];
  readonly services: C["services"] | Reachable["services"];
};
type SuppliedBinding<
  B extends Bound,
  P extends SourceProvider,
> = B extends Bound
  ? Bound<
      B["name"],
      Supplied<B, P>["input"],
      Supplied<B, P>["needs"],
      Supplied<B, P>["services"]
    >
  : never;

function provideDependencies<
  P extends SourceProvider,
  D extends SourceProvider,
>(
  provider: P,
  dependencies: D,
): SourceProvider<
  SuppliedBinding<BindingOf<P>, D>,
  ProviderMeta<P>["guaranteed"]
> {
  const bindings = checked(dependencies, sourceProviders).bindings;
  return register(
    {
      bindings: Object.freeze(
        checked(provider, sourceProviders).bindings.map(
          ({ relation, implementation }) =>
            Object.freeze({
              relation,
              implementation: withBindings(implementation, bindings),
            }),
        ),
      ),
      [providerType]: undefined,
    },
    sourceProviders,
  );
}

export const Provider = Object.freeze({
  bind,
  merge,
  provide: provideDependencies,
});

function withBindings(
  input: IR.RelNode,
  bindings: readonly IR.Binding[],
): IR.RelNode {
  return Object.freeze({
    _tag: "Provide",
    fields: input.fields,
    input,
    bindings,
  });
}

type Provided<
  Q extends Statement,
  P extends SourceProvider,
  C extends Supplied<Meta<Q>, P> = Supplied<Meta<Q>, P>,
> = Q extends Query
  ? Query<Q["fields"], C["input"], C["needs"], C["services"]>
  : Q extends Returning
    ? Returning<Q["fields"], C["input"], C["needs"], C["services"]>
    : Command<C["input"], C["needs"], C["services"]>;
function provideStatement<Q extends Statement, P extends SourceProvider>(
  input: Q,
  provider: P,
): Provided<Q, P>;
function provideStatement(
  input: Statement,
  provider: SourceProvider,
): Statement {
  const statement = checked(input, statements);
  const bindings = checked(provider, sourceProviders).bindings;
  const relation =
    statement.kind === "read" ? statement.node : statement.node.input;
  const provided = withBindings(relation, bindings);
  if (statement.kind === "read") return query(provided);
  return register(
    {
      ...statement,
      node: Object.freeze({ ...statement.node, input: provided }),
    },
    statements,
  );
}
export const provide = dual<
  <P extends SourceProvider>(
    provider: P,
  ) => <Q extends Statement>(input: Q) => Provided<Q, P>,
  typeof provideStatement
>(2, provideStatement);

type InsertInput<F extends IR.Fields, Q extends Query> = Q &
  NoInfer<[InsertMismatch<F, Q["fields"]>] extends [never] ? unknown : never>;

export function insertInto<const F extends IR.Fields, Q extends Query>(
  target: Physical<F>,
  input: InsertInput<F, Q>,
): Command<Input<Q>, Needs<Q>, Encoding<Q>>;
export function insertInto<
  const F extends IR.Fields,
  Q extends Query,
  S extends Selection,
>(
  target: Physical<F>,
  input: InsertInput<F, Q>,
  returning: (row: Columns<F>) => S,
): Returning<
  Selected<S>,
  Input<Q> & ExprInput<EntryValue<S>>,
  Needs<Q>,
  Encoding<Q> | ExprServices<EntryValue<S>>
>;
export function insertInto<F extends IR.Fields>(
  target: Physical<F>,
  input: Query,
  returning?: (row: Columns<F>) => Selection,
): Statement {
  const binder = Symbol("returning");
  const { fields, projection } = project(
    returning?.(columns(target.fields, binder)) ?? {},
  );
  const node: IR.Insert = {
    _tag: "Insert",
    fields,
    target: checked(target, tables),
    input: readNode(input),
    ...(returning && { returning: Object.freeze({ binder, projection }) }),
  };
  return register(
    {
      kind: returning ? ("returning" as const) : ("command" as const),
      fields,
      node: Object.freeze(node),
      [queryType]: undefined,
    },
    statements,
  );
}
