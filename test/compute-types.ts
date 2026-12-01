import { Context, Effect } from "effect";
import { Compute, Q, Scalar, postgresCapabilities } from "ehwhat";

class Reader extends Context.Service<Reader, Compute.Compute<"reader">>()(
  "app/Reader",
) {}
class Writer extends Context.Service<Writer, Compute.Compute<"writer">>()(
  "app/Writer",
) {}

export function layers() {
  const config = {
    database: "reports",
    target: {
      id: "reader",
      access: "read-only",
      capabilities: postgresCapabilities,
      domains: [],
    },
  } as const;
  const reader = Compute.layer(Reader, config);
  // @ts-expect-error The selected service requires the writer target.
  Compute.layer(Writer, config);
  return reader;
}

export const mismatchedLayerPlan = Effect.gen(function* () {
  const reader = yield* Reader;
  const writer = yield* Writer;
  const plan = yield* reader.plan(Q.values({ n: Scalar.int4 }, [{ n: 1 }]));
  // @ts-expect-error A reader plan cannot execute on the writer.
  return yield* writer.exactlyOne(plan, {});
});

export function planningRequirements(
  compute: Compute.Compute<"reader">,
  useTable: boolean,
  widened: Q.Statement,
) {
  const users = Q.relation("Users", { id: Scalar.int4 });
  const read = Q.take(Q.from(users), Q.param("limit", Scalar.int4));
  const table = Q.source("app", ["public", "users"], users.fields);
  const closed = Q.provide(read, Q.bind(users, Q.table(table)));
  const either = useTable ? closed : read;
  // @ts-expect-error Users must be supplied before planning this read.
  compute.plan(read);
  // @ts-expect-error One branch still requires Users.
  compute.plan(either);
  // @ts-expect-error Widening a statement erases proof that its relations are supplied.
  compute.plan(widened);
  // @ts-expect-error Insert inputs must also have their relations supplied.
  compute.plan(Q.insertInto(table, read));
  // @ts-expect-error A returning projection preserves the input's requirements.
  compute.plan(Q.insertInto(table, read, (row) => row));

  compute.plan(closed);
  compute.planDynamic(widened);
  const rows = Q.values({ id: Scalar.int4 }, [{ id: 1 }]);
  const maybeParameterized = useTable ? rows : closed;
  compute.run(rows);
  compute.run(closed, { limit: 1 });
  compute.run(maybeParameterized, { limit: 1 });
  // @ts-expect-error Users must be supplied before running this read.
  compute.run(read, { limit: 1 });
  // @ts-expect-error The limit parameter is required.
  compute.run(closed);
  // @ts-expect-error One possible read needs the limit parameter.
  compute.run(maybeParameterized);
  // @ts-expect-error The limit parameter must be a number.
  compute.run(closed, { limit: "1" });
  // @ts-expect-error The shortcut is for reads.
  compute.run(Q.insertInto(table, rows, (row) => row));
  return Effect.gen(function* () {
    const plan = yield* compute.planDynamic(either);
    // @ts-expect-error Dynamic planning preserves the limit parameter.
    compute.execute(plan, {});
    const row = yield* compute.exactlyOne(plan, { limit: 1 });
    return row.id satisfies number;
  });
}
