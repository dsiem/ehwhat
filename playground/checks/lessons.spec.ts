import { expect, test } from "@playwright/test";

test("retry the current lesson after a database download fails", async ({
  context,
  page,
}) => {
  const asset = /\/pglite-[^/]+\.wasm$/;
  await context.route(asset, (route) => route.abort());
  await page.goto("/#aggregate");
  const retry = page.getByRole("button", { name: "Retry query" });
  await expect(retry).toBeVisible();
  await expect(page.locator("#results")).toHaveAttribute("aria-busy", "false");
  await context.unroute(asset);
  await retry.click();
  await expect(page.locator("tbody tr")).toHaveText(["east1n", "west3n"]);
});

test("Next moves keyboard focus to the new lesson on mobile", async ({
  page,
}) => {
  await page.setViewportSize({ width: 375, height: 667 });
  await page.goto("/#source");
  await page
    .getByRole("link", { name: "Next · Find the tenant bug" })
    .press("Enter");
  const heading = page.getByRole("heading", { name: "Find the tenant bug" });
  await expect(heading).toBeFocused();
  await expect(heading).toBeInViewport({ ratio: 1 });
  await page.keyboard.press("Tab");
  await expect(page.getByRole("radio", { name: "All orders" })).toBeFocused();
});

test("inspect the read, source, and tenant lessons", async ({ page }) => {
  await page.goto("/");
  const resultRows = page.locator("tbody tr");
  await expect(resultRows).toHaveCount(2);
  await page.locator("label").filter({ hasText: /^0$/ }).click();
  await expect(page.getByText("The query returned zero rows.")).toBeVisible();
  await page.locator("label").filter({ hasText: /^3$/ }).click();
  await expect(resultRows).toHaveCount(3);
  const names = await resultRows.allTextContents();
  await page.getByText("Inspect plan", { exact: false }).first().click();
  await expect(page.locator("#metadata")).toContainText("limit");
  await expect(page.locator("#sql")).toContainText("LIMIT");

  await page.locator('nav a[href="#source"]').click();
  await expect(resultRows).toHaveText(names);
  await page.locator("summary").click();
  await expect(page.locator("#sql")).toContainText("VALUES");
  await page.getByText("PostgreSQL table", { exact: true }).click();
  await expect(page.locator("#metadata")).toContainText("public.users");
  await expect(resultRows).toHaveText(names);
  await expect(page.locator("#sql")).toContainText('"public"."users"');

  await page.locator('nav a[href="#tenant"]').click();
  await expect(resultRows.first()).toContainText("Mei");
  await page.getByText("West orders only", { exact: true }).click();
  await expect(resultRows.first()).toContainText("Ravi");
  await expect(resultRows.last()).toContainText("1n");
  await page.getByText("All orders", { exact: true }).click();
  await expect(resultRows.first()).toContainText("Mei");
  await expect(resultRows.last()).toContainText("2n");

  await page.setViewportSize({ width: 375, height: 812 });
  await page.locator("summary").click();
  expect(
    await page.evaluate(() => document.documentElement.scrollWidth),
  ).toBeLessThanOrEqual(375);
});

test("inspect a plan before executing it with different limits", async ({
  page,
}) => {
  await page.goto("/");
  await page.getByRole("link", { name: "Next · Plan and execute" }).click();

  const code = page.locator("#code");
  const sql = page.locator("#sql");
  const resultRows = page.locator("tbody tr");
  await expect(
    page.getByText("Choose a limit to execute the plan."),
  ).toBeVisible();
  await expect(resultRows).toHaveCount(0);
  await expect(code).toContainText("compute.plan(firstUsers)");
  await expect(page.locator("#metadata")).toContainText("limit");
  await expect(sql).toBeVisible();
  await expect(sql).toContainText(/LIMIT\s+\$\d+/);
  const parameterizedSql = await sql.innerText();

  await page.getByText("Limit 1", { exact: true }).click();
  await expect(code).toContainText("compute.execute(plan");
  await expect(code).toContainText("limit: 1");
  await expect(resultRows).toHaveCount(1);
  await expect(resultRows.first()).toContainText("Mei");
  await expect(sql).toHaveText(parameterizedSql);

  await page.getByText("Limit 3", { exact: true }).click();
  await expect(code).toContainText("limit: 3");
  await expect(resultRows).toHaveCount(3);
  await expect(resultRows.last()).toContainText("Ravi");
  await expect(sql).toHaveText(parameterizedSql);

  await page.getByText("Plan only", { exact: true }).click();
  await expect(
    page.getByText("Choose a limit to execute the plan."),
  ).toBeVisible();
  await expect(resultRows).toHaveCount(0);
  await expect(sql).toHaveText(parameterizedSql);
});

test("count orders by tenant and filter the groups", async ({ page }) => {
  await page.goto("/#aggregate");

  const resultRows = page.locator("tbody tr");
  await expect(resultRows).toHaveText(["east1n", "west3n"]);
  const minimumOrders = page.getByRole("group", { name: "Minimum orders" });
  await minimumOrders.getByText("2", { exact: true }).click();
  await expect(resultRows).toHaveText(["west3n"]);
  await page.locator("summary").click();
  await expect(page.locator("#sql")).toContainText("GROUP BY");
  await expect(page.locator("#sql")).toContainText("HAVING");
  await expect(page.locator("#metadata")).toContainText("minOrders");

  await minimumOrders.getByText("4", { exact: true }).click();
  await expect(page.getByText("The query returned zero rows.")).toBeVisible();
});
