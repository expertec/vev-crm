export function timeMs(value) {
  if (value == null) return 0;
  const ms = value.toMillis?.() ?? new Date(value).getTime();
  return Number.isFinite(ms) ? ms : 0;
}

export function pendingPromiseAt(lead) {
  const promise = lead.followUp;
  return promise && (!promise.status || promise.status === 'pending') ? timeMs(promise.nextAt) : 0;
}
