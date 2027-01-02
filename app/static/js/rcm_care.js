(function () {
  'use strict';
  document.querySelectorAll('[data-staff-action]').forEach(function (button) {
    button.addEventListener('click', function () {
      document.getElementById('staff-access-action').value = button.dataset.staffAction;
    });
  });
  var share = document.getElementById('share');
  var panel = document.querySelector('[data-care-shared]');
  if (share && panel) {
    var update = function () { panel.hidden = !share.checked; };
    share.addEventListener('change', update);
    update();
  }
}());
