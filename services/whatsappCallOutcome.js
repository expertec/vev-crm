export function callOutcome(endReason, answered = false) {
  if (endReason?.by === 'connection') return 'connection_lost';
  if (endReason?.by === 'media') return 'failed';
  if (endReason?.by === 'local') return answered ? 'completed' : 'cancelled';
  if (answered) return 'completed';
  const reason = String(endReason?.reason || '').toLowerCase();
  if (/busy|occupied/.test(reason)) return 'busy';
  if (/reject|declin/.test(reason)) return 'declined';
  if (/timeout|timed.?out|unanswered|no.?answer|no.?response/.test(reason)) return 'no_answer';
  // A peer ending an offer is not enough evidence that the person rejected it.
  return 'not_connected';
}
