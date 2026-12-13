/** Minimal structured logger: one JSON object per line. */
export function createLogger(name, { stream = process.stdout } = {}) {
  const write = (level) => (msg, fields = {}) =>
    stream.write(`${JSON.stringify({ time: new Date().toISOString(), level, name, msg, ...fields })}\n`);
  return { info: write('info'), warn: write('warn'), error: write('error') };
}
