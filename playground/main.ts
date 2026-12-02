import "./style.css";
import type {
  Lesson,
  LessonInput,
  PlaygroundRequest,
  PlaygroundResponse,
  ResultRow,
} from "./protocol.js";

function element<T extends HTMLElement = HTMLElement>(id: string): T {
  const match = document.querySelector<T>(`#${id}`);
  if (!match) throw new Error(`Missing playground element ${id}`);
  return match;
}

const lessons = {
  read: {
    title: "Run a query",
    intro:
      "Read a directory of three users with compute.run. Change the limit to see how many rows come back in user ID order.",
    control: "Row limit",
    options: [
      { label: "0", input: { lesson: "read", limit: 0 } },
      { label: "1", input: { lesson: "read", limit: 1 } },
      { label: "2", input: { lesson: "read", limit: 2 } },
      { label: "3", input: { lesson: "read", limit: 3 } },
    ],
    next: "plan",
  },
  plan: {
    title: "Plan and execute",
    intro:
      "Use compute.plan to inspect the SQL and its parameters before reading any rows. Choose a limit to pass the same plan and a new input to compute.execute.",
    control: "Execution",
    options: [
      { label: "Plan only", input: { lesson: "plan", limit: null } },
      { label: "Limit 1", input: { lesson: "plan", limit: 1 } },
      { label: "Limit 3", input: { lesson: "plan", limit: 3 } },
    ],
    next: "source",
  },
  source: {
    title: "Swap a source",
    intro:
      "The directory reads from a logical Users relation. Switch its provider and inspect the plan to see where the rows came from.",
    control: "Users provider",
    options: [
      { label: "Inline rows", input: { lesson: "source", source: "inline" } },
      {
        label: "PostgreSQL table",
        input: { lesson: "source", source: "table" },
      },
    ],
    next: "tenant",
  },
  tenant: {
    title: "Find the tenant bug",
    intro:
      "Mei has one west order and one east order. Ravi has two west orders. Which orders should count toward the west leaderboard?",
    control: "Orders provider",
    options: [
      { label: "All orders", input: { lesson: "tenant", filtered: false } },
      {
        label: "West orders only",
        input: { lesson: "tenant", filtered: true },
      },
    ],
    next: "aggregate",
  },
  aggregate: {
    title: "Count orders by tenant",
    intro:
      "Group the four orders by tenant and count the rows in each group. Change the minimum order count to filter the groups. Inspect the plan to see the SQL HAVING clause.",
    control: "Minimum orders",
    options: [
      { label: "1", input: { lesson: "aggregate", minOrders: 1n } },
      { label: "2", input: { lesson: "aggregate", minOrders: 2n } },
      { label: "4", input: { lesson: "aggregate", minOrders: 4n } },
    ],
    next: "filters",
  },
  filters: {
    title: "Combine filters",
    intro:
      "Filter the directory by west tenant and names starting with M. Choose whether users must match both conditions, either condition, or neither.",
    control: "Conditions to match",
    options: [
      { label: "Both", input: { lesson: "filters", match: "both" } },
      { label: "Either", input: { lesson: "filters", match: "either" } },
      { label: "Neither", input: { lesson: "filters", match: "neither" } },
    ],
    next: "arithmetic",
  },
  arithmetic: {
    title: "Calculate columns",
    intro:
      "Pack each product into boxes of the same size. Integer division gives the number of full boxes. The remainder gives the number of loose units.",
    control: "Units per box",
    options: [
      { label: "4", input: { lesson: "arithmetic", boxSize: 4 } },
      { label: "6", input: { lesson: "arithmetic", boxSize: 6 } },
      { label: "12", input: { lesson: "arithmetic", boxSize: 12 } },
    ],
    next: "sets",
  },
  sets: {
    title: "Combine result sets",
    intro:
      "Mei ordered in both tenants, and Ravi ordered twice in west. Find customers who ordered in either tenant, in both, or only in west. Each set operator returns distinct rows.",
    control: "Set operator",
    options: [
      { label: "Union", input: { lesson: "sets", operator: "union" } },
      { label: "Intersect", input: { lesson: "sets", operator: "intersect" } },
      { label: "Except", input: { lesson: "sets", operator: "except" } },
    ],
    next: "read",
  },
} satisfies {
  [Key in Lesson]: {
    title: string;
    intro: string;
    control: string;
    options: [
      { label: string; input: Extract<LessonInput, { lesson: Key }> },
      ...{ label: string; input: Extract<LessonInput, { lesson: Key }> }[],
    ];
    next: Lesson;
  };
};

const runtime = element("runtime");
const title = element("lesson-title");
const options = element("options");
const resultPane = element("results");
const observation = element("observation");
const count = element("row-count");
const metadata = element("metadata");
const sql = element("sql");
const inspector = element<HTMLDetailsElement>("inspector");
const nextLink = element<HTMLAnchorElement>("next");
const selectedOptions: Partial<Record<Lesson, number>> = { read: 2 };
let worker: Worker | undefined;
let requestId = 0;

function selectedLesson(): Lesson {
  const key = location.hash.slice(1);
  return isLesson(key) ? key : "read";
}

function isLesson(key: string): key is Lesson {
  return Object.hasOwn(lessons, key);
}

function selectedInput(lesson: Lesson): LessonInput {
  const { options } = lessons[lesson];
  return (options[selectedOptions[lesson] ?? 0] ?? options[0]).input;
}

const firstUsersCode = `const ordered = Q.orderBy(inline, (user) => [
  Q.asc(user.id),
]);
const firstUsers = Q.take(
  ordered, Q.param("limit", Scalar.int4),
);`;

function codeFor(input: LessonInput): string {
  switch (input.lesson) {
    case "read":
      return `${firstUsersCode}

yield* compute.run(firstUsers, { limit: ${input.limit} });`;
    case "plan":
      return `${firstUsersCode}

const plan = yield* compute.plan(firstUsers);
const { sql, explanation } = plan;${
        input.limit === null
          ? ""
          : `

const rows = yield* compute.execute(plan, {
  limit: ${input.limit},
});`
      }`;
    case "source":
      return `const directory = Q.orderBy(
  Q.from(Users), (user) => [Q.asc(user.id)],
);

const source = ${input.source === "inline" ? 'Q.values(\n  Users.fields, directoryRows, [["id"]],\n)' : "Q.table(usersTable)"};
const query = Q.provide(
  directory, Provider.bind(Users, source),
);

yield* compute.run(query);`;
    case "tenant":
      return `${
        input.filtered
          ? `const westOrders = Q.where(orderRecords,
  (order) => Q.eq(order.tenant, tenantId),
);

`
          : ""
      }const query = Q.provide(leaderboard,
  Provider.merge(
    Provider.bind(Users, westUsers),
    Provider.bind(Orders, ${input.filtered ? "westOrders" : "orderRecords"}),
  ),
);

yield* compute.run(query, {
  tenantId: "west", limit: 2,
});`;
    case "aggregate":
      return `const orderCounts = Q.aggregate(
  orderRecords,
  (order) => ({ tenant: order.tenant }),
  ({ key, rows }) => ({
    tenant: key.tenant,
    orders: rows.count(),
  }),
);
const minOrders = Q.param("minOrders", Scalar.int8);
const eligible = Q.where(orderCounts, (row) =>
  Q.gte(row.orders, minOrders),
);
const query = Q.orderBy(eligible, (row) => [
  Q.asc(row.tenant),
]);

yield* compute.run(query, { minOrders: ${input.minOrders}n });`;
    case "filters": {
      const predicate = {
        both: "Q.and(inWest, startsWithM)",
        either: "Q.or(inWest, startsWithM)",
        neither: "Q.not(Q.or(inWest, startsWithM))",
      }[input.match];
      return `const matching = Q.where(userRecords, (user) => {
  const inWest = Q.eq(
    user.tenant, Q.literal(Scalar.text, "west"),
  );
  const startsWithM = Q.like(
    user.name, Q.literal(Scalar.text, "M%"),
  );
  return ${predicate};
});
const query = Q.orderBy(matching, (user) => [
  Q.asc(user.id),
]);

yield* compute.run(query);`;
    }
    case "arithmetic":
      return `const boxSize = Q.param("boxSize", Scalar.int4);
const packed = Q.select(inventory, (row) => ({
  product: row.product,
  units: row.units,
  fullBoxes: Q.divide(row.units, boxSize),
  looseUnits: Q.mod(row.units, boxSize),
}));
const query = Q.orderBy(packed, (row) => [
  Q.asc(row.product),
]);

yield* compute.run(query, { boxSize: ${input.boxSize} });`;
    case "sets":
      return `const customersIn = (tenant: string) => {
  const orders = Q.where(orderRecords, (order) =>
    Q.eq(order.tenant, Q.literal(Scalar.text, tenant)),
  );
  return Q.select(orders, (order) => ({
    userId: order.userId,
  }));
};
const west = customersIn("west");
const east = customersIn("east");
const customers = Q.${input.operator}(west, east);
const query = Q.orderBy(customers, (row) => [
  Q.asc(row.userId),
]);

yield* compute.run(query);`;
  }
}

function showCode(sourceText: string) {
  const code = element("code");
  const parts = sourceText.split(
    /("(?:[^"\\]|\\.)*"|\b(?:const|yield|Q|Provider|Scalar|compute|\d+)\b)/g,
  );
  code.replaceChildren(
    ...parts.map((part, index) => {
      if (index % 2 === 0) return document.createTextNode(part);
      const token = document.createElement("span");
      token.className = part.startsWith('"')
        ? "str"
        : /^(const|yield|\d+)$/.test(part)
          ? "kw"
          : "op";
      token.textContent = part;
      return token;
    }),
  );
}

function drawTable(rows: readonly ResultRow[] | null) {
  if (!rows?.length) {
    const message = document.createElement("p");
    message.className = "message";
    message.textContent =
      rows === null
        ? "Choose a limit to execute the plan."
        : "The query returned zero rows.";
    resultPane.replaceChildren(message);
    return;
  }
  const columns = Object.keys(rows[0]!);
  const table = document.createElement("table");
  table.setAttribute("aria-label", "Query result");
  const header = table.createTHead().insertRow();
  for (const name of columns) {
    const cell = document.createElement("th");
    cell.scope = "col";
    cell.textContent = name;
    header.append(cell);
  }
  const body = table.createTBody();
  for (const row of rows) {
    const tr = body.insertRow();
    for (const name of columns) {
      const value = row[name];
      tr.insertCell().textContent =
        typeof value === "bigint" ? `${value}n` : String(value);
    }
  }
  resultPane.replaceChildren(table);
}

function showFailure(message: string) {
  resultPane.setAttribute("aria-busy", "false");
  runtime.textContent = "Worker error";
  runtime.dataset.ready = "false";
  count.textContent = "Error";
  const detail = document.createElement("p");
  detail.className = "message";
  detail.textContent = message;
  const retry = document.createElement("button");
  retry.textContent = "Retry query";
  retry.onclick = () => {
    worker?.terminate();
    worker = undefined;
    run();
  };
  resultPane.replaceChildren(detail, retry);
  observation.replaceChildren();
  sql.textContent = "The plan is unavailable.";
  metadata.replaceChildren();
}

function showResponse(response: PlaygroundResponse) {
  if (response.id !== requestId) return;
  if ("error" in response) {
    showFailure(response.error);
    return;
  }
  runtime.textContent = "PostgreSQL ready";
  runtime.dataset.ready = "true";
  resultPane.setAttribute("aria-busy", "false");
  count.textContent =
    response.rows === null
      ? "Plan ready"
      : `${response.rows.length} ${response.rows.length === 1 ? "row" : "rows"}`;
  drawTable(response.rows);
  const input = selectedInput(selectedLesson());
  observation.textContent =
    input.lesson === "source"
      ? input.source === "table"
        ? "PostgreSQL read these users from public.users."
        : "These users came from the inline values in the provider."
      : input.lesson === "tenant"
        ? input.filtered
          ? "Ravi ranks first. Counting west orders gives Ravi two and Mei one."
          : "Mei wins the tie on user ID because her east order counted toward the west ranking."
        : "";
  sql.textContent = response.sql;
  metadata.replaceChildren();
  for (const [label, values] of [
    ["Parameters", response.parameters],
    ["Bindings", response.bindings],
    ["Tables", response.sources],
  ] as const) {
    const group = document.createElement("div");
    const term = document.createElement("dt");
    term.textContent = label;
    const value = document.createElement("dd");
    value.textContent = values.join(", ") || "None";
    group.append(term, value);
    metadata.append(group);
  }
}

function run() {
  const input = selectedInput(selectedLesson());
  const request: PlaygroundRequest = {
    ...input,
    id: ++requestId,
  };
  showCode(codeFor(input));
  count.textContent =
    input.lesson === "plan" && input.limit === null ? "Planning…" : "Running…";
  resultPane.setAttribute("aria-busy", "true");
  resultPane.replaceChildren();
  observation.replaceChildren();
  metadata.replaceChildren();
  sql.textContent = "Planning query…";
  try {
    if (!worker) {
      runtime.textContent = "Starting PostgreSQL…";
      worker = new Worker(new URL("./query.worker.ts", import.meta.url), {
        type: "module",
      });
      worker.onmessage = ({ data }: MessageEvent<PlaygroundResponse>) =>
        showResponse(data);
      worker.onerror = (error) => {
        error.preventDefault();
        worker?.terminate();
        worker = undefined;
        showFailure(error.message || "The database worker could not start.");
      };
      worker.onmessageerror = () =>
        showFailure("The browser could not read the worker response.");
    }
    worker.postMessage(request);
  } catch (error) {
    showFailure(String(error));
  }
}

function drawLesson() {
  const lesson = selectedLesson();
  const info = lessons[lesson];
  document.title = `${info.title} · ehwhat playground`;
  title.textContent = info.title;
  element("intro").textContent = info.intro;
  element("control-label").textContent = info.control;
  for (const link of document.querySelectorAll<HTMLAnchorElement>("nav a")) {
    if (link.hash === `#${lesson}`) link.setAttribute("aria-current", "page");
    else link.removeAttribute("aria-current");
  }
  const selection = selectedOptions[lesson] ?? 0;
  options.replaceChildren(
    ...info.options.map(({ label: name }, index) => {
      const label = document.createElement("label");
      const radio = document.createElement("input");
      radio.type = "radio";
      radio.name = "lesson-control";
      radio.checked = index === selection;
      radio.value = String(index);
      radio.onchange = () => {
        selectedOptions[lesson] = index;
        run();
      };
      const text = document.createElement("span");
      text.textContent = name;
      label.append(radio, text);
      return label;
    }),
  );
  inspector.open = lesson === "plan";
  nextLink.href = `#${info.next}`;
  nextLink.textContent =
    info.next === "read"
      ? "Return to first lesson →"
      : `Next · ${lessons[info.next].title} →`;
  run();
}

window.addEventListener("hashchange", () => {
  drawLesson();
  title.focus();
});
drawLesson();
