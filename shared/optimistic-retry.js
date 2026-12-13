/**
 * @template T
 * @param {(attempt: number) => Promise<T>} operation
 * @param {{
 *   attempts: number,
 *   isRetryableError?: (err: unknown) => boolean,
 *   onExhausted: () => T | Promise<T>,
 * }} options
 * @returns {Promise<T>}
 */
export async function withOptimisticRetries(operation, {
  attempts,
  isRetryableError = () => false,
  onExhausted,
}) {
  for (let attempt = 0; attempt < attempts; attempt += 1) {
    try {
      return await operation(attempt);
    } catch (err) {
      if (!isRetryableError(err)) throw err;
    }
  }
  return await onExhausted();
}
