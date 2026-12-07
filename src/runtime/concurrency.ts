/**
 * Read up to `depth` batches ahead while the consumer processes the current one.
 * Results keep source order and memory stays bounded by the prefetch depth.
 */
export async function* prefetch<T>(source: AsyncIterable<T>, depth: number): AsyncGenerator<T> {
  if (!Number.isFinite(depth) || depth < 1) {
    yield* source;
    return;
  }

  const iterator = source[Symbol.asyncIterator]();
  const pending: Array<Promise<IteratorResult<T>>> = [];
  let done = false;

  const fill = (): void => {
    while (!done && pending.length < depth) {
      const next = iterator.next();
      pending.push(next);
      void next.then(
        (result) => {
          if (result.done) done = true;
        },
        () => {
          done = true;
        },
      );
    }
  };

  try {
    fill();
    while (pending.length > 0) {
      const result = await pending.shift()!;
      if (result.done) break;
      fill();
      yield result.value;
    }
  } finally {
    await iterator.return?.();
  }
}

/** Run `fn` over items with at most `limit` in flight; results keep input order. */
export async function mapLimit<T, R>(items: T[], limit: number, fn: (item: T, index: number) => Promise<R>): Promise<R[]> {
  const results = new Array<R>(items.length);
  const width = Math.max(1, Math.min(Math.floor(limit), items.length));
  let next = 0;
  const workers = Array.from({ length: width }, async () => {
    for (;;) {
      const index = next++;
      if (index >= items.length) return;
      results[index] = await fn(items[index]!, index);
    }
  });
  await Promise.all(workers);
  return results;
}
