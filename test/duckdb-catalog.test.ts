import assert from "node:assert/strict";
import { test } from "node:test";
import { Effect } from "effect";
import { Compute, Q, Scalar, duckdbCapabilities } from "ehwhat";
import { makeClient } from "ehwhat/duckdb";

const config = (database: string) =>
  ({
    database,
    target: {
      id: "reports",
      dialect: "duckdb",
      access: "read-write",
      domains: [{ domain: "sales", database }],
      capabilities: duckdbCapabilities,
    },
  }) as const;

test("DuckDB validates the actual base table, nullability, scalar type and complete non-null keys", async () => {
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const sql = yield* makeClient();
        const compute = Compute.make(sql, config("memory"));
        yield* sql.unsafe(
          'CREATE TABLE records ("Id" INTEGER NOT NULL, n INTEGER, UNIQUE (id, n))',
        );
        yield* sql.unsafe("CREATE VIEW record_view AS SELECT * FROM records");
        yield* sql.unsafe("ATTACH ':memory:' AS other");
        yield* sql.unsafe(
          'CREATE TABLE other.main.records ("Id" INTEGER PRIMARY KEY, n VARCHAR NOT NULL)',
        );
        yield* sql.unsafe(
          "CREATE TABLE other.main.foreign_table (n INTEGER PRIMARY KEY)",
        );

        const table = ["main", "records"] as const;
        const id = { Id: Scalar.int4 };
        yield* compute.plan(Q.table(Q.source("sales", table, id)));

        const missingKey = yield* Effect.flip(
          compute.plan(Q.table(Q.source("sales", table, id, [["Id"]]))),
        );
        assert.equal(missingKey._tag, "CatalogError");
        assert.match(missingKey.message, /unique key/);
        const nullable = yield* Effect.flip(
          compute.plan(Q.table(Q.source("sales", table, { n: Scalar.int4 }))),
        );
        assert.equal(nullable._tag, "CatalogError");
        assert.match(nullable.message, /NOT NULL/);
        for (const bad of [
          Q.table(Q.source("sales", table, { Id: Scalar.int8 })),
          Q.table(Q.source("sales", ["main", "record_view"], id)),
          Q.table(
            Q.source("sales", ["main", "foreign_table"], { n: Scalar.int4 }),
          ),
        ]) {
          assert.equal(
            (yield* Effect.flip(compute.plan(bad)))._tag,
            "CatalogError",
          );
        }
        const empty = Q.values(id, []);
        assert.equal(
          (yield* Effect.flip(Compute.make(sql, config("other")).plan(empty)))
            ._tag,
          "CatalogError",
        );
      }),
    ),
  );
});

test("DuckDB uses binary text comparisons for collated columns and fixture keys", async () => {
  await Effect.runPromise(
    Effect.scoped(
      Effect.gen(function* () {
        const sql = yield* makeClient();
        const compute = Compute.make(sql, config("memory"));
        yield* sql.unsafe(
          "CREATE TABLE names (name VARCHAR COLLATE NOCASE PRIMARY KEY)",
        );
        yield* sql.unsafe("INSERT INTO names VALUES ('a'), ('A')");
        const fields = { name: Scalar.text };
        const source = Q.source("sales", ["main", "names"], fields, [["name"]]);
        const query = Q.where(Q.table(source), (row) =>
          Q.eq(row.name, Q.literal(Scalar.text, "a")),
        );
        assert.deepEqual(yield* compute.run(query), [{ name: "a" }]);
        yield* sql.unsafe("SET GLOBAL default_collation = nocase");
        const fixtures = Q.values(
          fields,
          [{ name: "A" }, { name: "a" }],
          [["name"]],
        );
        const rejected = yield* Effect.flip(compute.plan(fixtures));
        assert.equal(rejected._tag, "CatalogError");
        assert.match(rejected.message, /collation/);
      }),
    ),
  );
});
