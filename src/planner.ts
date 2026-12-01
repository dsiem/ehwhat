import { Result } from "effect";
import {
  isCanonicalNumeric,
  sumColumns,
  averageColumn,
  operatorIssue,
  operatorOutput,
  operatorSql,
} from "./scalar-operators.js";
import {
  aggregateSql,
  cast,
  exactDuckDBDecimal,
  identifier,
  marker,
} from "./sql-dialect.js";
import { SharedDefinitions } from "./postgres-definitions.js";
import {
  columnValue,
  combineRows,
  derived,
  distinctRows,
  fullJoinInput,
  inputFor,
  resultItems,
  references,
  scan,
  selectList,
  statement,
  type Columns,
  type Select,
  type Value,
} from "./postgres-sql.js";
import type {
  Binding,
  Column,
  Expression,
  Fields,
  Operation,
  Projection,
  RelNode,
  Relation,
  Source,
  SqlType,
} from "./ir.js";
import {
  fail,
  PlanningError,
  singleDomainPolicy,
  type BindingOrigin,
  type Capability,
  type Cardinality,
  type CompiledQuery,
  type Explanation,
  type FeatureOrigin,
  type FixtureKey,
  type ParameterOrigin,
  type Path,
  type PlanOptions,
  type SqlTarget,
  type Dialect,
  type SourceAssumption,
  type SourceOrigin,
  type SqlArgument,
} from "./planner-contracts.js";
import {
  checkKeys,
  descriptorAccepts,
  dropExistence,
  fieldAt,
  hasKey,
  joinKeys,
  joinCardinality,
  distinctFacts,
  setFacts,
  storageExpression,
  groupedKeys,
  declaredKeys,
  explainKeys,
  limitedCardinality,
  projectKeys,
  type KeyEvidence,
  upperOne,
} from "./planner-facts.js";
import {
  joinProjectionFields,
  validateSetOperands,
} from "./relational-fields.js";

export {
  PlanningError,
  postgresCapabilities,
  sparkCapabilities,
  duckdbCapabilities,
} from "./planner-contracts.js";
export type {
  Capability,
  Cardinality,
  CompiledQuery,
  Explanation,
  FixtureKey,
  PlanningFailure,
  PlanOptions,
  PostgresTarget,
  SparkTarget,
  DuckDBTarget,
  SqlTarget,
  Dialect,
  SourceAssumption,
  SqlArgument,
} from "./planner-contracts.js";

type Param = Extract<Expression, { _tag: "Param" }>;
type Literal = Extract<Expression, { _tag: "Literal" }>;

interface RelationFacts {
  readonly fields: Fields;
  readonly order: Explanation["ordering"];
  readonly keys: KeyEvidence;
  readonly cardinality: Cardinality;
}

interface RelationSql extends RelationFacts {
  // Bind slots and facts are fixed during planning. Build the SELECT once
  // every consumer is known, so a shared input can refer to its CTE.
  readonly build: () => Select;
}

type Scope = readonly (readonly [
  binder: symbol,
  fields: Fields,
  mode?: "aggregate",
])[];
type ValueSql = (...rows: (Columns | undefined)[]) => Value;

interface ScopedBinding {
  readonly binding: Binding;
  readonly parent: ProviderScope;
  readonly localIds: ReadonlySet<symbol>;
}

type Provide = Extract<RelNode, { _tag: "Provide" }>;

class ProviderScope {
  readonly children = new Map<Provide, ProviderScope>();
  constructor(
    readonly bindings: ReadonlyMap<symbol, ScopedBinding> = new Map(),
  ) {}
}

interface ScalarSql {
  readonly representation: Column["representation"];
  readonly value: ValueSql;
  readonly sqlType: SqlType;
  readonly nullable: boolean;
}

interface ParameterUse extends ParameterOrigin {
  readonly id: symbol;
  readonly index: number;
}

export function compile(
  operation: Operation,
  target: SqlTarget,
  options: PlanOptions = {},
): Result.Result<CompiledQuery, PlanningError> {
  try {
    return Result.succeed(
      new Compiler(target, operation).compile(singleDomainPolicy(options)),
    );
  } catch (error) {
    if (error instanceof PlanningError) {
      return Result.fail(error);
    }
    throw error;
  }
}

class Compiler {
  private readonly arguments: SqlArgument[] = [];
  private readonly fixtureKeys: FixtureKey[] = [];
  private readonly sources: SourceAssumption[] = [];
  private readonly features: FeatureOrigin[] = [];
  private readonly bindings: BindingOrigin[] = [];
  private readonly parameters = new Map<string, ParameterUse>();
  private readonly declarations = new Map<Relation["identity"], Relation>();
  private readonly activeBindings = new Set<ScopedBinding>();
  private nextAlias = 0;
  private perUseOperations = 0;

  private readonly definitions = new SharedDefinitions<
    ProviderScope,
    RelationSql
  >();
  private readonly rootScope = new ProviderScope();

  private readonly dialect: Dialect;

  constructor(
    private readonly target: SqlTarget,
    private readonly operation: Operation,
  ) {
    this.dialect = target.dialect ?? "postgres";
  }

  compile(requestedSingleDomain: boolean): CompiledQuery {
    const { operation } = this;
    const singleDomain = requestedSingleDomain || operation._tag === "Insert";
    const relation =
      operation._tag === "Insert"
        ? this.insert(operation)
        : this.read(this.relation(operation, this.rootScope, []));

    if (
      singleDomain &&
      new Set(this.sources.map(({ domain }) => domain)).size > 1
    ) {
      fail(
        "MultipleSourceDomains",
        [operation._tag],
        "This statement requires a single source domain",
      );
    }

    const { sql, origins } = this.definitions.finish(
      relation.statement,
      this.alias,
    );
    return {
      sql,
      arguments: this.arguments,
      fields: operation.fields,
      sources: this.sources,
      fixtureKeys: this.fixtureKeys,
      explanation: {
        target: this.target.id,
        dialect: this.dialect,
        operation: operation._tag === "Insert" ? "insert" : "read",
        singleDomain,
        definitions: origins,
        sources: this.sources.map(
          ({ fields: _fields, keys: _keys, ...origin }) => origin,
        ),
        features: this.features,
        bindings: this.bindings,
        parameters: Array.from(
          this.parameters.values(),
          ({ name, sqlType, path }) => ({ name, sqlType, path }),
        ),
        keys: explainKeys(relation.keys, relation.fields),
        cardinality: relation.cardinality,
        ordering:
          relation.order === "partial" && upperOne(relation.cardinality)
            ? "total"
            : relation.order,
      },
    };
  }

  private readonly alias = (): string => `q${this.nextAlias++}`;

  private registerRelation(relation: Relation, path: Path): void {
    const previous = this.declarations.get(relation.identity);
    if (previous && previous !== relation) {
      fail(
        "AmbiguousRelation",
        path,
        `Relations ${previous.name} and ${relation.name} share an inference identity. Reuse one declaration or assign distinct unique-symbol identities.`,
      );
    }
    this.declarations.set(relation.identity, relation);
  }

  private require(capability: Capability, path: Path): void {
    const configured: readonly Capability[] = this.target.capabilities;
    if (
      !configured.includes(capability) ||
      (this.dialect === "spark" && capability === "returning")
    ) {
      fail(
        "UnsupportedFeature",
        path,
        `Target ${this.target.id} does not support ${capability}`,
      );
    }
    this.features.push({ capability, path });
  }

  private source(
    source: Source,
    access: SourceOrigin["access"],
    path: Path,
  ): string {
    const [schema, table] = source.table;
    if (
      source.table.length !== 2 ||
      schema === undefined ||
      table === undefined
    ) {
      fail(
        "InvalidIdentifier",
        path,
        "Physical tables require exactly a schema and table name",
      );
    }

    const domains = this.target.domains.filter(
      ({ domain }) => domain === source.domain,
    );
    const binding = domains[0];
    if (domains.length !== 1 || !binding || binding.database.length === 0) {
      fail(
        "IncompatibleSource",
        path,
        `Target ${this.target.id} has no unambiguous ${this.dialect === "spark" ? "Spark catalog" : "database"} for source domain ${source.domain}`,
      );
    }

    checkKeys(source.keys, source.fields, path);
    // A row policy can be volatile even when the visible query uses only built-ins.
    this.perUseOperations++;
    this.sources.push({
      domain: source.domain,
      database: binding.database,
      table: [schema, table],
      access,
      path,
      fields: source.fields,
      keys: source.keys,
    });
    const parts =
      this.dialect === "postgres"
        ? [schema, table]
        : [binding.database, schema, table];
    return parts.map((name) => identifier(this.dialect, name, path)).join(".");
  }

  private argument(
    expression: Param | Literal,
    path: Path,
    nonnegative = false,
  ): string {
    let index = this.arguments.length;
    if (expression._tag === "Literal" && !expression.column.pureEncoder)
      this.perUseOperations++;
    if (expression._tag === "Param") {
      const provided = this.parameters.get(expression.name);
      if (provided && provided.id !== expression.id) {
        fail(
          "ParameterConflict",
          path,
          `Parameter ${expression.name} is separately declared at ${provided.path.join(" / ")} and ${path.join(" / ")}`,
        );
      }
      if (provided) {
        index = provided.index;
      } else {
        this.parameters.set(expression.name, {
          id: expression.id,
          name: expression.name,
          sqlType: expression.column.sqlType,
          index,
          path,
        });
      }
    }

    if (index === this.arguments.length || nonnegative) {
      this.arguments[index] = { ...expression, nonnegative };
    }
    return marker(this.dialect, index, expression.column.sqlType, path);
  }

  private scalar(
    expression: Expression,
    scope: Scope,
    path: Path,
    nonnegative = false,
  ): ScalarSql {
    switch (expression._tag) {
      case "Column": {
        const index = scope.findIndex(
          ([binder, , mode]) =>
            mode !== "aggregate" && binder === expression.binder,
        );
        const row = scope[index];
        const column = row && fieldAt(row[1], expression.name);
        if (!column) {
          return fail(
            "ScopeEscape",
            path,
            `Column ${expression.name} is outside its legal binder scope`,
          );
        }
        return {
          value: (...rows) => columnValue(rows[index], expression.name, path),
          sqlType: column.sqlType,
          nullable: column.nullable,
          representation: column.representation,
        };
      }
      case "AggregateCall":
        return this.aggregateCall(expression, scope, path);
      case "Param":
      case "Literal": {
        const sql = this.argument(expression, path, nonnegative);
        return { ...expression.column, value: () => ({ sql }) };
      }
      case "Reinterpret": {
        const input = this.scalar(
          expression.expression,
          scope,
          [...path, "Reinterpret"],
          nonnegative,
        );
        const { sqlType, nullable, representation } = expression.column;
        if (input.sqlType !== sqlType || (input.nullable && !nullable)) {
          return fail(
            "InvalidExpression",
            path,
            "Reinterpreting a field requires the same SQL type and cannot narrow nullability",
          );
        }
        return { value: input.value, sqlType, nullable, representation };
      }
      case "Eq": {
        const left = this.scalar(expression.left, scope, [...path, "Eq.left"]);
        const right = this.scalar(expression.right, scope, [
          ...path,
          "Eq.right",
        ]);
        const issue = operatorIssue("eq", [left, right]);
        if (issue) return fail("InvalidExpression", path, issue);
        return {
          ...operatorOutput("eq", [left, right]),
          value: (...rows) => ({
            sql: operatorSql(
              "eq",
              [left.value(...rows).sql, right.value(...rows).sql],
              this.dialect,
              "boolean",
            ),
          }),
        };
      }
      case "ScalarCall": {
        const operands = expression.args.map((argument, index) =>
          this.scalar(argument, scope, [
            ...path,
            expression.operator,
            String(index),
          ]),
        );
        const issue = operatorIssue(expression.operator, operands);
        if (issue) return fail("InvalidExpression", path, issue);
        const output = operatorOutput(expression.operator, operands);
        return {
          ...output,
          value: (...rows) => ({
            sql: operatorSql(
              expression.operator,
              operands.map((value) => value.value(...rows).sql),
              this.dialect,
              output.sqlType,
            ),
          }),
        };
      }
      case "IsNull": {
        const input = this.scalar(expression.expression, scope, [
          ...path,
          "IsNull",
        ]);
        return {
          value: (...rows) => ({
            sql: `(${input.value(...rows).sql} IS NULL)`,
          }),
          sqlType: "boolean",
          representation: "boolean",
          nullable: false,
        };
      }
    }
  }

  private aggregateCall(
    call: Extract<Expression, { _tag: "AggregateCall" }>,
    scope: Scope,
    path: Path,
  ): ScalarSql {
    const index = scope.findIndex(
      ([binder, , mode]) => mode === "aggregate" && binder === call.scope,
    );
    const entry = scope[index];
    if (!entry)
      return fail(
        "ScopeEscape",
        path,
        "Aggregate function is outside its group projection",
      );
    const argument =
      call.argument &&
      this.scalar(
        call.argument.expression,
        [[call.argument.binder, entry[1]]],
        [...path, call.name],
      );
    const value: ValueSql = (...rows) => ({
      sql: aggregateSql(
        this.dialect,
        call.name,
        argument ? argument.value(rows[index]).sql : "*",
        argument?.sqlType,
      ),
    });
    switch (call.name) {
      case "count":
        return {
          value,
          sqlType: "int8",
          representation: "int8",
          nullable: false,
        };
      case "sum":
      case "avg": {
        if (!argument || !isCanonicalNumeric(argument))
          return fail(
            "InvalidExpression",
            path,
            `${call.name} requires a canonical numeric argument`,
          );
        const output =
          call.name === "sum" ? sumColumns[argument.sqlType] : averageColumn;
        return { ...output, value };
      }
      case "min":
      case "max":
        if (
          !argument ||
          !["text", "int4", "int8", "numeric"].includes(argument.sqlType)
        )
          return fail(
            "InvalidExpression",
            path,
            `${call.name} requires an ordered argument`,
          );
        return { ...argument, value, nullable: true };
      default:
        return fail("InvalidExpression", path, "Unknown aggregate function");
    }
  }

  private predicate(
    expression: Expression,
    scope: Scope,
    path: Path,
  ): ValueSql {
    const predicate = this.scalar(expression, scope, path);
    if (
      predicate.sqlType !== "boolean" ||
      predicate.representation !== "boolean"
    ) {
      fail(
        "InvalidExpression",
        path,
        "A query predicate must use the SQL boolean representation",
      );
    }
    return predicate.value;
  }

  private projections(
    fields: Fields,
    projection: Projection,
    scope: Scope,
    path: Path,
  ): (...rows: Columns[]) => Columns {
    const values = Object.entries(projection).map(([field, expression]) => {
      const origin = [...path, field];
      const result = this.scalar(expression, scope, origin);
      const expected = fieldAt(fields, field);
      if (!expected || !descriptorAccepts(expected, result)) {
        fail(
          "InvalidExpression",
          origin,
          `Projection ${field} does not match its SQL output descriptor`,
        );
      }
      return [field, result.value] as const;
    });
    return (...rows) =>
      new Map(values.map(([field, value]) => [field, value(...rows)]));
  }

  private read(relation: RelationSql) {
    return {
      ...relation,
      statement: () => {
        const query = relation.build();
        return statement(
          query,
          resultItems(this.dialect, relation.fields, query.columns, ["result"]),
        );
      },
    };
  }

  private relation(
    node: RelNode,
    providers: ProviderScope,
    origin: Path,
  ): RelationSql {
    const path = [...origin, node._tag];
    const cached = this.definitions.lookup(node, providers, path);
    if (cached) return cached;
    const before = this.perUseOperations;
    const result = this.lower(node, providers, path);
    if (this.perUseOperations !== before) return result;
    return this.definitions.remember(node, providers, path, result);
  }

  private lower(
    node: RelNode,
    providers: ProviderScope,
    path: Path,
  ): RelationSql {
    const fields = node.fields;
    switch (node._tag) {
      case "From":
        return this.logical(node, providers, path);
      case "Table":
        return this.table(node.source, path);
      case "Values":
        return this.values(node, path);
      case "Join":
        return this.join(node, providers, path);
      case "Distinct": {
        this.require("distinct", path);
        const input = this.relation(node.input, providers, path);
        return {
          fields,
          order: "none",
          ...distinctFacts(fields, input),
          build: () => distinctRows(input.build(), fields, this.alias),
        };
      }
      case "Set": {
        this.require(node.operator, path);
        const left = this.relation(node.left, providers, [...path, "left"]);
        const right = this.relation(node.right, providers, [...path, "right"]);
        const issue = validateSetOperands(
          node.operator,
          left.fields,
          right.fields,
        );
        if (issue) fail("InvalidSetOperation", path, issue);
        return {
          fields,
          order: "none",
          ...setFacts(node.operator, fields, left, right),
          build: () =>
            combineRows(
              node.operator,
              fields,
              left.build(),
              right.build(),
              this.alias,
            ),
        };
      }
      case "GroupCount":
      case "Aggregate":
        return this.aggregate(node, providers, path);
      case "Where": {
        const input = this.relation(node.input, providers, path);
        const scope: Scope = [[node.binder, input.fields]];
        const condition = this.predicate(node.predicate, scope, [
          ...path,
          "predicate",
        ]);
        return {
          ...input,
          build: () => {
            const query = inputFor(input.build(), "Where", this.alias);
            const predicate = condition(query.columns).sql;
            if (query.aggregate) {
              const { groupBy, having } = query.aggregate;
              return {
                ...query,
                aggregate: { groupBy, having: [...having, predicate] },
              };
            }
            return { ...query, where: [...query.where, predicate] };
          },
          cardinality: dropExistence(input.cardinality),
        };
      }
      case "Select": {
        const input = this.relation(node.input, providers, path);
        const scope: Scope = [[node.binder, input.fields]];
        const projection = this.projections(
          fields,
          node.projection,
          scope,
          path,
        );
        return {
          ...input,
          fields,
          build: () => {
            const query = inputFor(input.build(), "Select", this.alias);
            return { ...query, columns: projection(query.columns) };
          },
          keys: projectKeys(input.keys, node.binder, node.projection),
        };
      }
      case "Order": {
        this.require("order", path);
        const input = this.relation(node.input, providers, path);
        if (!node.order.length) return input;
        const scope: Scope = [[node.binder, input.fields]];
        const sorts = node.order.map(({ expression, direction }, index) => ({
          value: this.scalar(expression, scope, [...path, String(index)]).value,
          direction,
        }));
        const total = hasKey(
          input.keys,
          node.order.flatMap(({ expression }) => {
            const value = storageExpression(expression);
            return value._tag === "Column" ? [value.name] : [];
          }),
        );
        return {
          ...input,
          order: total ? "total" : "partial",
          build: () => {
            const query = inputFor(input.build(), "Order", this.alias);
            return {
              ...query,
              order: sorts.map(({ value, direction }) => ({
                value: value(query.columns),
                direction,
              })),
            };
          },
        };
      }
      case "Take": {
        this.require("take", path);
        const input = this.relation(node.input, providers, path);
        const limit = this.limit(node.limit, [...path, "limit"]);
        // Separate unordered or tied limits may choose different subsets.
        if (!upperOne(input.cardinality) && input.order !== "total")
          this.perUseOperations++;
        return {
          ...input,
          build: () => ({
            ...inputFor(input.build(), "Take", this.alias),
            limit,
          }),
          cardinality: limitedCardinality(input.cardinality, node.limit),
        };
      }
      case "Provide":
        return this.relation(
          node.input,
          this.providerScope(node, providers, path),
          path,
        );
    }
  }

  private providerScope(
    node: Provide,
    parent: ProviderScope,
    path: Path,
  ): ProviderScope {
    const existing = parent.children.get(node);
    if (existing) return existing;
    const bindings = new Map(parent.bindings);
    const localIds = new Set<symbol>();
    for (const binding of node.bindings) {
      const { id, name } = binding.relation;
      this.registerRelation(binding.relation, [...path, name]);
      if (localIds.has(id)) {
        fail(
          "DuplicateBinding",
          [...path, name],
          `Relation ${name} has multiple implementations in one provider`,
        );
      }
      localIds.add(id);
      bindings.set(id, { binding, parent, localIds });
    }
    const scope = new ProviderScope(bindings);
    parent.children.set(node, scope);
    return scope;
  }

  private limit(expression: Expression, path: Path): string {
    const limit = this.scalar(expression, [], path, true);
    if (
      limit.nullable ||
      limit.representation !== limit.sqlType ||
      (limit.sqlType !== "int4" && limit.sqlType !== "int8")
    ) {
      return fail(
        "InvalidExpression",
        path,
        "LIMIT requires a non-nullable integer",
      );
    }
    const value = limit.value().sql;
    return this.dialect === "spark" && limit.sqlType === "int8"
      ? cast("spark", value, "int4", path)
      : value;
  }

  private logical(
    node: Extract<RelNode, { _tag: "From" }>,
    providers: ProviderScope,
    path: Path,
  ): RelationSql {
    const { relation } = node;
    const origin = [...path, relation.name];
    this.registerRelation(relation, origin);
    checkKeys(relation.keys, relation.fields, origin);
    const scoped = providers.bindings.get(relation.id);
    if (!scoped) {
      const active = [...this.activeBindings];
      if (active.some(({ binding }) => binding.relation.id === relation.id)) {
        return fail(
          "CyclicBinding",
          origin,
          `Implementation of relation ${relation.name} depends on itself`,
        );
      }
      const owner = active.at(-1);
      if (owner?.localIds.has(relation.id)) {
        const name = owner.binding.relation.name;
        return fail(
          "UnresolvedRelation",
          origin,
          `${name} needs ${relation.name} from an enclosing provider. Both are bound in the same provider. Apply the binding for ${name} first, then supply ${relation.name} to the result with Q.provide.`,
        );
      }
      return fail(
        "UnresolvedRelation",
        origin,
        `No implementation for logical relation ${relation.name}`,
      );
    }
    if (this.activeBindings.has(scoped)) {
      return fail(
        "CyclicBinding",
        origin,
        `Cyclic implementation of relation ${relation.name}`,
      );
    }

    this.bindings.push({ relation: relation.name, path: origin });
    this.activeBindings.add(scoped);
    const input = this.relation(
      scoped.binding.implementation,
      scoped.parent,
      origin,
    );
    this.activeBindings.delete(scoped);

    for (const [name, required] of Object.entries(relation.fields)) {
      const actual = fieldAt(input.fields, name);
      if (!actual || !descriptorAccepts(required, actual)) {
        fail(
          "IncompatibleBinding",
          [...origin, name],
          `Implementation of ${relation.name} does not provide a compatible storage representation for ${name}`,
        );
      }
    }
    for (const key of relation.keys) {
      if (!hasKey(input.keys, key) && !upperOne(input.cardinality)) {
        fail(
          "MissingKeyEvidence",
          origin,
          `Implementation of ${relation.name} does not preserve key (${key.join(", ")})`,
        );
      }
    }

    const extra = declaredKeys(relation.keys);
    return {
      ...input,
      fields: node.fields,
      build: () => {
        const query = input.build();
        const fields = Object.keys(node.fields);
        if (fields.length === query.columns.size) return query;
        const source = inputFor(query, "Select", this.alias);
        return {
          ...source,
          columns: new Map(
            fields.map((field) => [
              field,
              columnValue(source.columns, field, origin),
            ]),
          ),
        };
      },
      keys:
        upperOne(input.cardinality) && relation.keys.length
          ? (aliases) => [...input.keys(aliases), ...extra(aliases)]
          : input.keys,
      cardinality: input.cardinality,
    };
  }

  private tableColumns(fields: Fields, alias: string, path: Path): Columns {
    return new Map(
      Object.entries(fields).map(([name, column]) => {
        const label = identifier(this.dialect, name, [...path, name]);
        const sql = `${alias}.${label}`;
        return [
          name,
          this.dialect === "duckdb" && column.sqlType === "text"
            ? { sql: `(${sql} COLLATE "binary")` }
            : { sql, label },
        ];
      }),
    );
  }

  private table(source: Source, path: Path): RelationSql {
    const table = this.source(source, "read", path);
    const fields = source.fields;
    return {
      build: () => {
        const alias = this.alias();
        return scan(
          this.dialect,
          `${table} ${alias}`,
          this.tableColumns(fields, alias, path),
        );
      },
      fields,
      order: "none",
      keys: declaredKeys(source.keys),
      cardinality: "unbounded",
    };
  }

  private values(
    node: Extract<RelNode, { _tag: "Values" }>,
    path: Path,
  ): RelationSql {
    this.require("values", path);
    checkKeys(node.keys, node.fields, path);
    const entries = Object.entries(node.fields);
    const keyRows = node.keys.map(() => Array<readonly number[]>());
    const rows = node.rows.map((row, index) => {
      const rowPath = [...path, String(index)];
      const rowArguments = new Map<string, number>();
      const values = entries.map(([name, column]) => {
        if (!Object.hasOwn(row, name)) {
          fail(
            "InvalidFixture",
            [...rowPath, name],
            `Fixture row does not contain field ${name}`,
          );
        }
        rowArguments.set(name, this.arguments.length);
        return this.argument({ _tag: "Literal", value: row[name], column }, [
          ...rowPath,
          name,
        ]);
      });

      for (const [keyIndex, key] of node.keys.entries()) {
        const argumentsForKey = key.map((field) => {
          const index = rowArguments.get(field);
          if (index === undefined) {
            fail(
              "InvalidFixture",
              [...rowPath, field],
              `Fixture key field ${field} is absent`,
            );
          }
          return index;
        });
        keyRows[keyIndex]?.push(argumentsForKey);
      }

      return `(${values.length ? values.join(", ") : "1"})`;
    });

    for (const [index, fields] of node.keys.entries()) {
      this.fixtureKeys.push({ fields, rows: keyRows[index] ?? [], path });
    }

    const labels = new Map(entries.map(([name], index) => [name, `c${index}`]));
    const names = labels.size ? [...labels.values()].join(", ") : "unit";
    const empty = entries.map(([name, { sqlType }]) =>
      cast(this.dialect, "NULL", sqlType, [...path, name]),
    );
    const source = rows.length
      ? `VALUES ${rows.join(", ")}`
      : `SELECT ${selectList(empty)} WHERE FALSE`;
    return {
      build: () => {
        const alias = this.alias();
        return scan(
          this.dialect,
          `(${source}) ${alias}(${names})`,
          references(alias, labels),
        );
      },
      fields: node.fields,
      order: "none",
      keys: declaredKeys(node.keys),
      cardinality:
        rows.length === 0
          ? "zero"
          : rows.length === 1
            ? "exactly-one"
            : "unbounded",
    };
  }

  private join(
    node: Extract<RelNode, { _tag: "Join" }>,
    providers: ProviderScope,
    path: Path,
  ): RelationSql {
    this.require(node.kind === "inner" ? "join" : "outerJoin", path);
    const left = this.relation(node.left, providers, [...path, "left"]);
    const right = this.relation(node.right, providers, [...path, "right"]);
    const scope: Scope = [
      [node.leftBinder, left.fields],
      [node.rightBinder, right.fields],
    ];
    const predicate = this.predicate(node.on, scope, [...path, "on"]);
    const [leftFields, rightFields] = joinProjectionFields(
      node.kind,
      left.fields,
      right.fields,
    );
    const projection = this.projections(
      node.fields,
      node.projection,
      [
        [node.leftBinder, leftFields],
        [node.rightBinder, rightFields],
      ],
      path,
    );
    return {
      build: () => {
        let lhs: Select;
        let rhs: Select;
        let match = "";
        if (node.kind === "full" && this.dialect === "postgres") {
          const leftInput = fullJoinInput(left.build(), this.alias);
          const rightInput = fullJoinInput(right.build(), this.alias);
          lhs = leftInput.query;
          rhs = rightInput.query;
          match = `${leftInput.match} OPERATOR(pg_catalog.=) ${rightInput.match}`;
        } else if (node.kind === "inner") {
          lhs = inputFor(left.build(), "Join", this.alias);
          rhs = inputFor(right.build(), "Join", this.alias);
        } else {
          lhs = derived(left.build(), this.alias);
          rhs = derived(right.build(), this.alias);
        }
        const condition = predicate(lhs.columns, rhs.columns).sql;
        const on = match ? `${match} AND (${condition})` : condition;
        const keyword =
          node.kind === "inner" ? "JOIN" : `${node.kind.toUpperCase()} JOIN`;
        const from = `(${lhs.from} ${keyword} ${rhs.from} ON ${on})`;
        return {
          ...scan(this.dialect, from, projection(lhs.columns, rhs.columns)),
          where: [...lhs.where, ...rhs.where],
        };
      },
      fields: node.fields,
      order: "none",
      keys: joinKeys(node, left, right),
      cardinality: joinCardinality(node, left, right),
    };
  }

  private aggregate(
    node: Extract<RelNode, { _tag: "Aggregate" | "GroupCount" }>,
    providers: ProviderScope,
    path: Path,
  ): RelationSql {
    this.require(node._tag === "GroupCount" ? "groupCount" : "aggregate", path);
    const input = this.relation(node.input, providers, path);
    const group = this.projections(
      node.keyFields,
      node.group,
      [[node.binder, input.fields]],
      [...path, "group"],
    );
    const projection = this.projections(
      node.fields,
      node.projection,
      [
        [node.keyBinder, node.keyFields],
        [node.aggregateScope, input.fields, "aggregate"],
      ],
      path,
    );
    return {
      build: () => {
        const query = inputFor(input.build(), "Aggregate", this.alias);
        const groups = group(query.columns);
        return {
          ...query,
          columns: projection(groups, query.columns),
          aggregate: {
            groupBy: Array.from(groups.values(), (value) => value.sql),
            having: [],
          },
          order: [],
        };
      },
      fields: node.fields,
      order: "none",
      keys: projectKeys(
        groupedKeys(input.keys, node.binder, node.group),
        node.keyBinder,
        node.projection,
      ),
      cardinality: Object.keys(node.group).length
        ? input.cardinality
        : "exactly-one",
    };
  }

  private insert(
    operation: Extract<Operation, { _tag: "Insert" }>,
  ): RelationFacts & { readonly statement: (clauses: string[]) => string } {
    const path = ["Insert"];
    if (this.target.access !== "read-write") {
      fail("ReadOnlyTarget", path, `Target ${this.target.id} is read-only`);
    }
    this.require("insert", path);
    const table = this.source(operation.target, "write", [...path, "target"]);
    const input = this.relation(operation.input, this.rootScope, [
      ...path,
      "input",
    ]);
    const fields = operation.target.fields;
    const keys = Object.keys(input.fields);
    if (keys.length === 0) {
      fail(
        "InvalidInsert",
        path,
        "INSERT SELECT requires at least one input field",
      );
    }
    const targetNames = keys.map((name) => {
      const expected = fieldAt(fields, name);
      const actual = fieldAt(input.fields, name);
      if (!expected || !actual || !descriptorAccepts(expected, actual)) {
        fail(
          "InvalidInsert",
          [...path, name],
          `Insert input field ${name} does not match the target storage representation or nullability`,
        );
      }
      return identifier(this.dialect, name, [...path, name]);
    });
    const insert = (target: string) => {
      const query = input.build();
      const items = keys.map((name, index) => {
        const value = columnValue(query.columns, name, path).sql;
        return this.dialect === "duckdb" && fields[name]?.sqlType === "numeric"
          ? exactDuckDBDecimal(
              value,
              `(SELECT ${targetNames[index]} FROM ${table} LIMIT 0)`,
            )
          : value;
      });
      return `INSERT INTO ${target} (${targetNames.join(", ")}) ${statement(query, items)}`;
    };
    const base = { fields: operation.fields, order: "none" as const };
    const returning = operation.returning;
    if (!returning) {
      return {
        ...base,
        statement: () => insert(table),
        keys: declaredKeys([]),
        cardinality: "zero",
      };
    }

    const returningPath = [...path, "RETURNING"];
    this.require("returning", returningPath);
    const scope: Scope = [[returning.binder, fields]];
    const output = this.projections(
      operation.fields,
      returning.projection,
      scope,
      returningPath,
    );
    return {
      ...base,
      statement: (clauses) => {
        const alias = this.alias();
        const columns = this.tableColumns(fields, alias, returningPath);
        const items = resultItems(
          this.dialect,
          operation.fields,
          output(columns),
          returningPath,
        );
        if (this.dialect === "duckdb") {
          // A DuckDB RETURNING clause cannot bind parameters. Its outer SELECT can.
          clauses.push(`${alias} AS (${insert(table)} RETURNING *)`);
          return `SELECT ${selectList(items)} FROM ${alias}`;
        }
        return `${insert(`${table} AS ${alias}`)} RETURNING ${selectList(items)}`;
      },
      keys: projectKeys(
        declaredKeys(operation.target.keys),
        returning.binder,
        returning.projection,
      ),
      cardinality: dropExistence(input.cardinality),
    };
  }
}
