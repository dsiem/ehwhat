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

// Spark rounds excess scale on CAST. Check the normalized coefficient first
// so binding a value cannot change its value or its fixture key.
export function sparkDecimal(value: string): string | undefined {
  const key = numericKey(value);
  if (key === "0") return key;
  const [coefficient, exponent] = key.split("e");
  if (coefficient === undefined || exponent === undefined) return undefined;
  const power = BigInt(exponent);
  const digits = coefficient.startsWith("-")
    ? coefficient.length - 1
    : coefficient.length;
  return power >= -18n && BigInt(digits) + power <= 20n ? key : undefined;
}
