/* AIT foreground processing: opt in at the operation, never infer work from fetch/input. */
(() => {
  'use strict';
  if (window.AITProcessing) return;
  const messages = Object.freeze({
    saving: 'Saving... Please wait.', retrieving: 'Retrieving records...',
    calculating: 'Calculating...', report: 'Preparing report...', pdf: 'Preparing PDF...',
    email: 'Sending email...', upload: 'Uploading document...'
  });
  const operations = new Map();
  let dialog, timer;
  function create() {
    if (dialog) return;
    dialog = document.createElement('dialog');
    dialog.id = 'ait-processing';
    dialog.setAttribute('aria-labelledby', 'ait-processing-heading');
    dialog.setAttribute('aria-describedby', 'ait-processing-message');
    dialog.innerHTML = '<style>#ait-processing{border:1px solid #cbd5e1;border-radius:12px;padding:2rem;color:#0f172a;text-align:center;max-width:calc(100vw - 2rem)}#ait-processing::backdrop{background:rgba(15,23,42,.35)}.ait-processing-spinner{display:block;width:2rem;height:2rem;margin:0 auto 1rem;border:4px solid #cbd5e1;border-top-color:#166534;border-radius:50%;animation:ait-processing-spin .8s linear infinite}@keyframes ait-processing-spin{to{transform:rotate(360deg)}}@media(prefers-reduced-motion:reduce){.ait-processing-spinner{animation:none}}</style><span class="ait-processing-spinner" aria-hidden="true"></span><strong id="ait-processing-heading">Please Wait</strong><p id="ait-processing-message" role="status" aria-live="polite"></p>';
    dialog.addEventListener('cancel', event => event.preventDefault());
    document.body.append(dialog);
  }
  function show() {
    clearTimeout(timer);
    const first = operations.values().next().value;
    if (!first) return;
    create();
    dialog.querySelector('[role=status]').textContent = first.label;
    if (!dialog.open) dialog.showModal();
  }
  function begin(message = 'saving', options = {}) {
    const token = {};
    operations.set(token, {label: messages[message] || message});
    if (operations.size === 1) {
      const delay = Number.isFinite(options.delay) ? Math.max(0, options.delay) : 250;
      timer = setTimeout(show, delay);
    }
    return token;
  }
  function end(token) {
    if (!operations.delete(token)) return;
    if (operations.size) { if (dialog?.open) show(); return; }
    clearTimeout(timer);
    if (dialog?.open) dialog.close();
  }
  function reset() {
    operations.clear(); clearTimeout(timer);
    if (dialog?.open) dialog.close();
  }
  async function run(message, operation, options) {
    const token = begin(message, options);
    try { return await operation(); } finally { end(token); }
  }
  window.AITProcessing = Object.freeze({messages, begin, end, run,
    get busy() { return operations.size > 0; }});
  window.addEventListener('pagehide', reset);
  window.addEventListener('pageshow', reset);
})();
