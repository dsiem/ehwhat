// Each operator yields its dependencies in evaluation order. Resuming the
// parents here keeps nested queries off the JavaScript call stack.
export type Steps<A> = Generator<Steps<A>, A, A>;

// Leaves return immediately and share the same traversal protocol as operators.
// oxlint-disable-next-line require-yield
export function* completed<A>(value: A): Steps<A> {
  return value;
}

export function evaluate<A>(plan: Steps<A>): A {
  const parents: Steps<A>[] = [];
  let step = plan.next();
  for (;;) {
    if (step.done) {
      const parent = parents.pop();
      if (!parent) return step.value;
      plan = parent;
      step = plan.next(step.value);
    } else {
      parents.push(plan);
      plan = step.value;
      step = plan.next();
    }
  }
}
