document.querySelector('[data-print-statement]')?.addEventListener('click', () => window.print());

const statementEmailForm = document.getElementById('statement-email-form');
statementEmailForm?.addEventListener('submit', (event) => {
  if (statementEmailForm.dataset.submitted === '1') {
    event.preventDefault();
    return;
  }
  statementEmailForm.dataset.submitted = '1';
  statementEmailForm.querySelectorAll('button').forEach((button) => { button.disabled = true; });
});
