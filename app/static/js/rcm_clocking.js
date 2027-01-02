/* Location only on an explicit punch; no background tracking or automatic Save. */
(function () {
  'use strict';
  var form = document.querySelector('[data-clock-form]');
  if (form && form.dataset.gpsRequired === 'true') {
    var pending = false, authorised = false;
    window.addEventListener('pageshow', function () {
      pending = false; authorised = false;
      ['latitude', 'longitude', 'accuracy'].forEach(function (key) { form.elements[key].value = ''; });
    });
    form.addEventListener('submit', function (event) {
      if (authorised) { authorised = false; return; }
      event.preventDefault();
      event.stopImmediatePropagation();
      if (pending) return;
      var message = form.querySelector('[data-clock-message]');
      if (!window.isSecureContext || !navigator.geolocation) {
        message.textContent = 'Secure browser location is unavailable. No punch was saved; ask the operator to review an exception.';
        return;
      }
      pending = true;
      message.textContent = 'Checking device-reported location?';
      navigator.geolocation.getCurrentPosition(function (position) {
        pending = false;
        form.elements.latitude.value = position.coords.latitude;
        form.elements.longitude.value = position.coords.longitude;
        form.elements.accuracy.value = position.coords.accuracy;
        authorised = true;
        form.requestSubmit();
      }, function () {
        pending = false;
        message.textContent = 'Location was denied or unavailable. No punch was saved. Retry or ask the operator to review an exception.';
      }, { enableHighAccuracy: true, maximumAge: 0, timeout: 15000 });
    });
  }
  var select = document.querySelector('[data-attendance-selection]');
  function filters() {
    if (!select) return;
    document.querySelectorAll('[data-report-filter]').forEach(function (label) {
      var show = label.dataset.reportFilter.split(' ').indexOf(select.value) !== -1;
      label.hidden = !show;
      label.querySelectorAll('input,select').forEach(function (field) { field.disabled = !show; });
    });
  }
  if (select) { select.addEventListener('change', filters); filters(); }
}());
