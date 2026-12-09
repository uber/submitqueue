/** Known active states allow a confirmed request; future states fail closed. */
export function canRequestCancellation(status: string): boolean {
  return ["accepted", "started", "validating", "validated", "batching", "batched", "speculating", "speculated", "cancelling"].includes(status);
}
