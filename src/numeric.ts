export const numericPattern =
  /^[\t\n\v\f\r ]*(?:[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?|NaN|[+-]?Inf(?:inity)?)[\t\n\v\f\r ]*$/i;

export function numericKey(value: string): string {
  const text = value.trim().toLowerCase();
  if (text === "nan") return "NaN";
  if (/^[+-]?inf(?:inity)?$/.test(text))
    return text.startsWith("-") ? "-Infinity" : "Infinity";
  const [mantissa = "", exponent = "0"] = text.split("e");
  const fraction = mantissa.indexOf(".");
  const digits = mantissa.replace(/^[+-]/, "").replace(".", "");
  const significant = digits.replace(/^0+/, "");
  if (significant === "") return "0";
  let end = significant.length;
  while (significant[end - 1] === "0") end--;
  const coefficient = significant.slice(0, end);
  const scale = fraction < 0 ? 0 : mantissa.length - fraction - 1;
  const trailing = significant.length - end;
  const power = BigInt(exponent) - BigInt(scale) + BigInt(trailing);
  return `${text.startsWith("-") ? "-" : ""}${coefficient}e${power}`;
}

function fixedDecimal(precision: number, scale: number) {
  return { precision, scale, sqlType: `DECIMAL(${precision},${scale})` };
}

export const fixedDecimals = {
  duckdb: fixedDecimal(28, 9),
  spark: fixedDecimal(38, 18),
};

// Both engines round excess scale on CAST. Check the coefficient after
// normalization so encoding preserves both the value and its fixture keys.
export function encodeFixedDecimal(
  value: string,
  dialect: "duckdb" | "spark",
): string | undefined {
  const key = numericKey(value);
  if (key === "0") return key;
  const exponentAt = key.indexOf("e");
  if (exponentAt < 0) return undefined;
  const sign = key.startsWith("-") ? "-" : "";
  const digits = key.slice(sign.length, exponentAt);
  const power = Number(key.slice(exponentAt + 1));
  const point = digits.length + power;
  const { precision, scale } = fixedDecimals[dialect];
  if (power < -scale || point > precision - scale) return undefined;
  if (dialect === "spark") return key;

  // DuckDB can overflow on a scientific mantissa before applying its exponent.
  if (point <= 0) return sign + "0." + "0".repeat(-point) + digits;
  if (power >= 0) return sign + digits + "0".repeat(power);
  return sign + digits.slice(0, point) + "." + digits.slice(point);
}
