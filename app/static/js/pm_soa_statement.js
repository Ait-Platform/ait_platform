const printButton = document.querySelector('[data-print-statement]');
printButton?.addEventListener('click', async () => {
  const pdfUrl = printButton.dataset.printPdfUrl;
  if (!pdfUrl) {
    window.print();
    return;
  }
  printButton.disabled = true;
  try {
    const response = await fetch(pdfUrl, { credentials: 'same-origin' });
    const contentType = response.headers.get('content-type') || '';
    if (!response.ok || !contentType.includes('application/pdf')) {
      window.open(pdfUrl, '_blank', 'noopener');
      return;
    }
    const blobUrl = URL.createObjectURL(await response.blob());
    const existing = document.getElementById('soa-print-frame');
    if (existing) existing.remove();
    const frame = document.createElement('iframe');
    frame.id = 'soa-print-frame';
    frame.title = 'Statement of Account Print Preview';
    frame.style.position = 'fixed';
    frame.style.right = '0';
    frame.style.bottom = '0';
    frame.style.width = '1px';
    frame.style.height = '1px';
    frame.style.opacity = '0';
    frame.style.pointerEvents = 'none';
    frame.style.border = '0';
    frame.src = blobUrl;
    frame.addEventListener('load', () => {
      try {
        frame.contentWindow?.focus();
        frame.contentWindow?.print();
      } catch (_err) {
        window.open(blobUrl, '_blank', 'noopener');
      }
      setTimeout(() => URL.revokeObjectURL(blobUrl), 60000);
    }, { once: true });
    document.body.appendChild(frame);
  } catch (_err) {
    window.open(pdfUrl, '_blank', 'noopener');
  } finally {
    printButton.disabled = false;
  }
});

const statementPeriodForm = document.getElementById('statement-period-form');
const monthInput = statementPeriodForm?.querySelector('input[name="month"]');
monthInput?.addEventListener('change', () => {
  const fromInput = statementPeriodForm.querySelector('input[name="from"]');
  const toInput = statementPeriodForm.querySelector('input[name="to"]');
  if (fromInput) fromInput.value = '';
  if (toInput) toInput.value = '';
});

const statementEmailForm = document.getElementById('statement-email-form');
statementEmailForm?.addEventListener('submit', (event) => {
  if (statementEmailForm.dataset.submitted === '1') {
    event.preventDefault();
    return;
  }
  statementEmailForm.dataset.submitted = '1';
  statementEmailForm.querySelectorAll('button').forEach((button) => { button.disabled = true; });
});
