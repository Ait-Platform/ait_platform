/* Add from Item Pricing invokes the existing owned capture action; never Save. */
(() => {
  'use strict';
  const button = document.getElementById('boq-service-add') || document.getElementById('boq-schedule-add');
  if (button && !button.disabled) button.click();
})();
