export type LessonInput =
  | { lesson: "read"; limit: number }
  | { lesson: "plan"; limit: number | null }
  | { lesson: "source"; source: "inline" | "table" }
  | { lesson: "tenant"; filtered: boolean }
  | { lesson: "aggregate"; minOrders: bigint };

export type Lesson = LessonInput["lesson"];
export type ResultRow = Record<string, string | number | bigint>;

export type PlaygroundRequest = LessonInput & { id: number };

export type PlaygroundResponse =
  | {
      id: number;
      rows: readonly ResultRow[] | null;
      sql: string;
      parameters: string[];
      bindings: string[];
      sources: string[];
    }
  | { id: number; error: string };
