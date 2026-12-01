import type { RelNode } from "./ir.js";
import type { DefinitionOrigin, Path } from "./planner-contracts.js";
import { completed, evaluate } from "./planner-traversal.js";
import { stored, type BuildSelect } from "./sql-select.js";

interface Definition {
  readonly uses: [Path, ...Path[]];
  build: BuildSelect;
}

export class SharedDefinitions<
  S extends object,
  R extends { readonly build: BuildSelect },
> {
  private readonly scopes = new Map<
    S,
    Map<RelNode, { result: R; definition: Definition }>
  >();
  private readonly completed: Definition[] = [];

  lookup(node: RelNode, scope: S, path: Path): R | undefined {
    const entry = this.scopes.get(scope)?.get(node);
    entry?.definition.uses.push(path);
    return entry?.result;
  }

  remember(node: RelNode, scope: S, path: Path, result: R): R {
    const definition: Definition = {
      build: result.build,
      uses: [path],
    };
    const reference = {
      ...result,
      build: function* () {
        return yield definition.build();
      } satisfies BuildSelect,
    };
    let entries = this.scopes.get(scope);
    if (!entries) {
      entries = new Map();
      this.scopes.set(scope, entries);
    }
    entries.set(node, { result: reference, definition });
    this.completed.push(definition);
    return reference;
  }

  finish(
    statement: (clauses: string[]) => string,
    alias: () => string,
  ): {
    sql: string;
    origins: readonly DefinitionOrigin[];
  } {
    const clauses: string[] = [];
    const origins: DefinitionOrigin[] = [];
    // Resolve shared children before building queries that consume them.
    for (const definition of this.completed) {
      if (definition.uses.length < 2) continue;
      const name = `rel${clauses.length}`;
      const source = stored(evaluate(definition.build()));
      clauses.push(`${name} AS (${source.sql})`);
      definition.build = () => completed(source.read(name, alias()));
      origins.push({ name, path: definition.uses[0], uses: definition.uses });
    }
    const sql = statement(clauses);
    return {
      sql: clauses.length ? `WITH ${clauses.join(", ")} ${sql}` : sql,
      origins,
    };
  }
}
