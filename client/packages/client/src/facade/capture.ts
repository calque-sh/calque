export function requireRecord(value: unknown, label: string): void {
  if (typeof value !== "object" || value === null || Array.isArray(value))
    throw new TypeError(`${label} must be an object`);
}

/**
 * Captures the own data properties of one application record whose keys are
 * all in `allowed`. Accessors never run and the prototype is never read, so
 * the session receives only what the caller wrote down.
 */
export function captureRecord(
  value: unknown,
  allowed: ReadonlySet<string>,
  label: string,
): Readonly<Record<string, unknown>> {
  requireRecord(value, label);
  const captured: Record<string, unknown> = Object.create(null) as Record<
    string,
    unknown
  >;
  for (const key of Reflect.ownKeys(value as object)) {
    if (typeof key !== "string" || !allowed.has(key))
      throw new TypeError(`${label} names a column that is not writable`);
    const descriptor = Object.getOwnPropertyDescriptor(value, key);
    if (!descriptor || !("value" in descriptor))
      throw new TypeError(`${label} columns must be plain data properties`);
    captured[key] = descriptor.value;
  }
  return Object.freeze(captured);
}

/** Refuses a call that leaves out any column in `required`. */
export function requireEvery(
  captured: Readonly<Record<string, unknown>>,
  required: readonly string[],
  label: string,
): void {
  for (const column of required)
    if (!Object.hasOwn(captured, column))
      throw new TypeError(`${label} must carry ${column}`);
}
