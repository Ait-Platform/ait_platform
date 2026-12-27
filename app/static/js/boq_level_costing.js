/* Scope navigation only; never restore a previous selection or save on change. */
(() => {
  'use strict';
  const form = document.getElementById('level-costing-selection');
  if (!form) return;
  const block = document.getElementById('costing-block');
  const level = document.getElementById('costing-level');
  const navigate = () => {
    const url = new URL(form.action || window.location.href);
    url.search = '';
    for (const [key, value] of new FormData(form)) {
      if (value) url.searchParams.set(key, value);
    }
    window.location.assign(url.href);
  };
  block.addEventListener('change', () => { level.value = ''; navigate(); });
  level.addEventListener('change', navigate);
  const type = document.getElementById('additional-cost-type');
  const addForm = document.getElementById('level-additional-form');
  if (addForm) addForm.addEventListener('keydown', event => {
    if (event.key === 'Enter' && event.target.matches('input')) event.preventDefault();
  });
  if (type) {
    const quantity = document.getElementById('additional-quantity');
    const unit = document.getElementById('additional-unit');
    type.addEventListener('change', () => {
      const lump = type.value === 'item_lump_sum';
      quantity.readOnly = lump;
      unit.disabled = lump;
      if (lump) { quantity.value = '1'; unit.value = 'Sum'; }
    });
  }
})();
