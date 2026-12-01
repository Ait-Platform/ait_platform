document.querySelector('[data-print-statement]')?.addEventListener('click', () => window.print());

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
