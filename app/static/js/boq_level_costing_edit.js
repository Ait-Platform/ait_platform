/* Open the existing owned saved-item editor; persistence stays in its Save flow. */
(() => {
  'use strict';
  const id = new URL(window.location.href).searchParams.get('edit_item_id');
  if (!id || !/^\d+$/.test(id)) return;
  const button = Array.from(document.querySelectorAll('[data-edit-item]'))
    .find(element => element.dataset.editItem === id);
  if (button) button.click();
})();
