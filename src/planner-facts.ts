import type {
  Column,
  Expression,
  Fields,
  Keys,
  SetOperator,
  Projection,
  RelNode,
} from "./ir.js";
import { fail, type Cardinality, type Path } from "./planner-contracts.js";
import * as Scalar from "./scalar.js";

export function fieldAt(fields: Fields, name: string): Column | undefined {
  return Object.hasOwn(fields, name) ? fields[name] : undefined;
}

export function checkKeys(keys: Keys, fields: Fields, path: Path): void {
  for (const key of keys) {
    if (
      key.length === 0 ||
      new Set(key).size !== key.length ||
      key.some((name) => {
        const field = fieldAt(fields, name);
        return !field || field.nullable;
      })
    ) {
      fail(
        "MissingKeyEvidence",
        path,
        `Invalid key (${key.join(", ")}); each field must exist and be non-nullable`,
      );
    }
  }
}

export function descriptorAccepts(
  expected: Column,
  actual: Pick<Column, "sqlType" | "nullable" | "representation">,
): boolean {
  return (
    expected.sqlType === actual.sqlType &&
    expected.representation === actual.representation &&
    (expected.nullable || !actual.nullable)
  );
}

// Each request maps available input fields to the output names that can witness
// uniqueness. A projection can thus expose any alias requested by its consumer.
export type KeyEvidence = (aliases: ReadonlyMap<string, string>) => Keys;

function namesOf(fields: Iterable<string>): ReadonlyMap<string, string> {
  return new Map(Array.from(fields, (field) => [field, field]));
}

function minimalKeys(keys: Keys): Keys {
  const minimal: (readonly string[])[] = [];
  for (const key of [...keys].sort((a, b) => a.length - b.length)) {
    if (!minimal.some((prior) => prior.every((field) => key.includes(field)))) {
      minimal.push(key);
    }
  }
  return minimal;
}

export function declaredKeys(keys: Keys): KeyEvidence {
  const minimal = minimalKeys(keys);
  return (aliases) =>
    minimal.flatMap((key) => {
      const names: string[] = [];
      for (const field of key) {
        const alias = aliases.get(field);
        if (alias === undefined) return [];
        names.push(alias);
      }
      return [names];
    });
}

export function hasKey(
  evidence: KeyEvidence,
  fields: readonly string[],
): boolean {
  return evidence(namesOf(fields)).length > 0;
}

export function explainKeys(evidence: KeyEvidence, fields: Fields): Keys {
  return minimalKeys(evidence(namesOf(Object.keys(fields))));
}

export function storageExpression(expression: Expression) {
  while (expression._tag === "Reinterpret") expression = expression.expression;
  return expression;
}

export function projectKeys(
  evidence: KeyEvidence,
  binder: symbol,
  projection: Projection,
): KeyEvidence {
  const origins = new Map<string, string>();
  for (const [output, projected] of Object.entries(projection)) {
    const expression = storageExpression(projected);
    if (expression._tag === "Column" && expression.binder === binder) {
      origins.set(output, expression.name);
    }
  }
  return throughAliases(evidence, origins);
}

function throughAliases(
  evidence: KeyEvidence,
  origins: ReadonlyMap<string, string>,
): KeyEvidence {
  return (aliases) => {
    const inputs = new Map<string, string>();
    for (const [name, alias] of aliases) {
      const origin = origins.get(name);
      if (origin !== undefined && !inputs.has(origin))
        inputs.set(origin, alias);
    }
    return inputs.size ? evidence(inputs) : [];
  };
}

export function groupedKeys(
  input: KeyEvidence,
  binder: symbol,
  group: Projection,
): KeyEvidence {
  const firstAlias = new Map<string, string>();
  const origins = new Map<string, string>();
  for (const [name, projected] of Object.entries(group)) {
    const expression = storageExpression(projected);
    if (expression._tag === "Column" && expression.binder === binder) {
      const first = firstAlias.get(expression.name) ?? name;
      firstAlias.set(expression.name, first);
      origins.set(name, first);
    } else {
      origins.set(name, name);
    }
  }
  if (!origins.size) return declaredKeys([]);
  const tuple = throughAliases(
    declaredKeys([[...new Set(origins.values())]]),
    origins,
  );
  const projected = projectKeys(input, binder, group);
  return (aliases) => [...projected(aliases), ...tuple(aliases)];
}

function joinedFields(expression: Expression, binder: symbol): string[] {
  const predicate = storageExpression(expression);
  if (predicate._tag === "ScalarCall" && predicate.operator === "and")
    return predicate.args.flatMap((term) => joinedFields(term, binder));
  if (predicate._tag !== "Eq") return [];
  const left = storageExpression(predicate.left);
  const right = storageExpression(predicate.right);
  if (
    left._tag !== "Column" ||
    right._tag !== "Column" ||
    left.binder === right.binder
  ) {
    return [];
  }
  const operand = left.binder === binder ? left : right;
  return operand.binder === binder ? [operand.name] : [];
}

interface RowFacts {
  readonly keys: KeyEvidence;
  readonly cardinality: Cardinality;
}

export function joinKeys(
  node: Extract<RelNode, { _tag: "Join" }>,
  left: RowFacts,
  right: RowFacts,
): KeyEvidence {
  const keepsLeft =
    upperOne(right.cardinality) ||
    hasKey(right.keys, joinedFields(node.on, node.rightBinder));
  const keepsRight =
    upperOne(left.cardinality) ||
    hasKey(left.keys, joinedFields(node.on, node.leftBinder));
  const leftKeys = projectKeys(left.keys, node.leftBinder, node.projection);
  const rightKeys = projectKeys(right.keys, node.rightBinder, node.projection);
  return (aliases) => {
    if (node.kind === "full") {
      if (left.cardinality === "zero") return rightKeys(aliases);
      if (right.cardinality === "zero") return leftKeys(aliases);
      return [];
    }
    const preserveLeft = node.kind !== "right" && keepsLeft;
    const preserveRight = node.kind !== "left" && keepsRight;
    if (preserveLeft || preserveRight) {
      return [
        ...(preserveLeft ? leftKeys(aliases) : []),
        ...(preserveRight ? rightKeys(aliases) : []),
      ];
    }
    // One pair witnesses the requested fields. Enumerating all pairs would
    // expand the product of candidate keys at every many-to-many join.
    const leftKey = leftKeys(aliases)[0];
    if (!leftKey) return [];
    const rightKey = rightKeys(aliases)[0];
    return rightKey ? [[...leftKey, ...rightKey]] : [];
  };
}

export function joinCardinality(
  node: Extract<RelNode, { _tag: "Join" }>,
  left: RowFacts,
  right: RowFacts,
): Cardinality {
  const l = left.cardinality;
  const r = right.cardinality;
  if (node.kind === "full") {
    if (l === "zero") return r;
    if (r === "zero") return l;
    return "unbounded";
  }
  if (node.kind === "left" || node.kind === "right") {
    const preserved = node.kind === "left" ? l : r;
    const other = node.kind === "left" ? r : l;
    if (preserved === "zero") return "zero";
    if (other === "zero") return preserved;
    if (upperOne(preserved) && upperOne(other)) return preserved;
    return "unbounded";
  }
  if (l === "zero" || r === "zero") return "zero";
  return upperOne(l) && upperOne(r) ? "at-most-one" : "unbounded";
}

export function distinctFacts(fields: Fields, input: RowFacts): RowFacts {
  const names = Object.keys(fields);
  if (!names.length)
    return {
      keys: declaredKeys([]),
      cardinality: upperOne(input.cardinality)
        ? input.cardinality
        : "at-most-one",
    };
  const tuple = declaredKeys([names]);
  return {
    keys: (aliases) => minimalKeys([...input.keys(aliases), ...tuple(aliases)]),
    cardinality: input.cardinality,
  };
}

export function setFacts(
  operator: SetOperator,
  fields: Fields,
  left: RowFacts,
  right: RowFacts,
): RowFacts {
  let cardinality: Cardinality = "unbounded";
  let keys: KeyEvidence = declaredKeys([]);
  if (operator === "union") {
    if (left.cardinality === "zero") cardinality = right.cardinality;
    else if (right.cardinality === "zero") cardinality = left.cardinality;
  } else if (operator === "intersect") {
    keys =
      left.keys === right.keys
        ? left.keys
        : (aliases) => [...left.keys(aliases), ...right.keys(aliases)];
    if (left.cardinality === "zero" || right.cardinality === "zero")
      cardinality = "zero";
    else if (upperOne(left.cardinality) || upperOne(right.cardinality))
      cardinality = "at-most-one";
  } else {
    keys = left.keys;
    if (left.cardinality === "zero") cardinality = "zero";
    else if (right.cardinality === "zero") cardinality = left.cardinality;
    else cardinality = dropExistence(left.cardinality);
  }
  return distinctFacts(fields, { keys, cardinality });
}

export function upperOne(cardinality: Cardinality): boolean {
  return cardinality !== "unbounded";
}

export function dropExistence(cardinality: Cardinality): Cardinality {
  return cardinality === "exactly-one" ? "at-most-one" : cardinality;
}

export function limitedCardinality(
  input: Cardinality,
  limit: Expression,
): Cardinality {
  if (input === "zero") {
    return input;
  }
  if (
    limit._tag === "Literal" &&
    (limit.column === Scalar.int4 || limit.column === Scalar.int8)
  ) {
    if (limit.value === 0 || limit.value === 0n) {
      return "zero";
    }
    if (
      input === "exactly-one" &&
      ((typeof limit.value === "number" && limit.value > 0) ||
        (typeof limit.value === "bigint" && limit.value > 0n))
    ) {
      return input;
    }
    if (limit.value === 1 || limit.value === 1n) {
      return "at-most-one";
    }
  }
  return dropExistence(input);
}
