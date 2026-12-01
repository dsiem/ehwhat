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
import { completed, evaluate, type Steps } from "./planner-traversal.js";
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

// Each request maps available input fields to the output names that can witness
// uniqueness. A projection can thus expose any alias requested by its consumer.
export type KeyEvidence = (aliases: ReadonlyMap<string, string>) => Steps<Keys>;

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
    completed(
      minimal.flatMap((key) => {
        const names: string[] = [];
        for (const field of key) {
          const alias = aliases.get(field);
          if (alias === undefined) return [];
          names.push(alias);
        }
        return [names];
      }),
    );
}

export function hasKey(
  evidence: KeyEvidence,
  fields: readonly string[],
): boolean {
  return evaluate(evidence(namesOf(fields))).length > 0;
}

export function explainKeys(evidence: KeyEvidence, fields: Fields): Keys {
  return minimalKeys(evaluate(evidence(namesOf(Object.keys(fields)))));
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
  return function* (aliases) {
    const inputs = new Map<string, string>();
    for (const [name, alias] of aliases) {
      const origin = origins.get(name);
      if (origin !== undefined && !inputs.has(origin))
        inputs.set(origin, alias);
    }
    return inputs.size ? yield evidence(inputs) : [];
  };
}

export function unionKeys(left: KeyEvidence, right: KeyEvidence): KeyEvidence {
  return function* (aliases) {
    return [...(yield left(aliases)), ...(yield right(aliases))];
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
  return unionKeys(projected, tuple);
}

function joinedFields(expression: Expression, binder: symbol): string[] {
  const pending = [expression];
  const fields: string[] = [];
  let term: Expression | undefined;
  while ((term = pending.pop()) !== undefined) {
    const predicate = storageExpression(term);
    if (
      predicate._tag === "ScalarCall" &&
      (predicate.operator === "and" ||
        (predicate.operator === "or" && predicate.args.length === 1))
    ) {
      for (const arg of predicate.args) pending.push(arg);
    } else if (predicate._tag === "Eq") {
      const left = storageExpression(predicate.left);
      const right = storageExpression(predicate.right);
      if (
        left._tag === "Column" &&
        right._tag === "Column" &&
        left.binder !== right.binder
      ) {
        if (left.binder === binder) fields.push(left.name);
        if (right.binder === binder) fields.push(right.name);
      }
    }
  }
  return fields;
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
  // Consumers of nested joins often ask for the same key witnesses. Keep the
  // latest reply, including alias order since it chooses the first witness.
  let previous: { request: string; keys: Keys } | undefined;
  const find: KeyEvidence = function* (aliases) {
    if (node.kind === "full") {
      if (left.cardinality === "zero") return yield rightKeys(aliases);
      if (right.cardinality === "zero") return yield leftKeys(aliases);
      return [];
    }
    const preserveLeft = node.kind !== "right" && keepsLeft;
    const preserveRight = node.kind !== "left" && keepsRight;
    if (preserveLeft || preserveRight) {
      return [
        ...(preserveLeft ? yield leftKeys(aliases) : []),
        ...(preserveRight ? yield rightKeys(aliases) : []),
      ];
    }
    // One pair witnesses the requested fields. Enumerating all pairs would
    // expand the product of candidate keys at every many-to-many join.
    const leftKey = (yield leftKeys(aliases))[0];
    if (!leftKey) return [];
    const rightKey = (yield rightKeys(aliases))[0];
    return rightKey ? [[...leftKey, ...rightKey]] : [];
  };
  return function* (aliases) {
    const request = JSON.stringify([...aliases]);
    if (previous?.request === request) return previous.keys;
    const keys = yield find(aliases);
    previous = { request, keys };
    return keys;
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
  const keys = unionKeys(input.keys, declaredKeys([names]));
  return {
    keys: function* (aliases) {
      return minimalKeys(yield keys(aliases));
    },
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
      left.keys === right.keys ? left.keys : unionKeys(left.keys, right.keys);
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
