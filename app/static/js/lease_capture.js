(function () {
  'use strict';
  const importSaved=document.getElementById('sc-import-saved');
  if(importSaved)setTimeout(()=>{importSaved.hidden=true;},8000);
  const form = document.getElementById('certificate-form');
  if (!form) return;
  const ignored = new Set(['csrf_token','version','registration_token','capture_return','capture_return_section','capture_return_party','lessor_count','lessee_count']);
  function state() {
    return JSON.stringify(Array.from(form.querySelectorAll('input[name],select[name],textarea[name]'))
      .filter(input => !ignored.has(input.name) && !(['checkbox','radio'].includes(input.type) && !input.checked) && input.value !== '')
      .map(input => [input.name,input.value]));
  }
  let originalState = state();
  let submitting = false;
  let scEntryDirty = () => false;
  const workspace = document.getElementById('capture-workspace');
  const closeBtn = document.getElementById('capture-close');
  const dirty = () => !(workspace && workspace.hidden) && (state() !== originalState || scEntryDirty());
  const back = document.querySelector('[data-capture-back]');
  const unsaved = document.getElementById('capture-unsaved-dialog');
  let destination = back;
  function collapseWorkspace() {
    if (workspace) workspace.hidden = true;
    document.querySelectorAll('[data-capture-section]').forEach(link => link.removeAttribute('aria-current'));
    if (closeBtn && closeBtn.dataset.closeUrl) {
      window.history?.replaceState(null, '', closeBtn.dataset.closeUrl);
    }
  }
  document.querySelectorAll('[data-capture-back],[data-capture-section]').forEach(link => link.addEventListener('click', function (event) {
    if (event.ctrlKey || event.metaKey || event.shiftKey || event.altKey || !dirty()) return;
    event.preventDefault();destination = link;unsaved.showModal();
  }));
  if (closeBtn) {
    closeBtn.addEventListener('click', function () {
      if (dirty()) {
        destination = closeBtn;
        unsaved.showModal();
        return;
      }
      collapseWorkspace();
    });
  }
  document.getElementById('capture-save-back').addEventListener('click', function () {
    unsaved.close();
    if (!form.reportValidity()) return;
    const returnPartyInput = document.getElementById('capture-return-party');
    if (destination && destination.dataset && destination.dataset.partyTab) {
      document.getElementById('capture-return').value = 'party';
      document.getElementById('capture-return-section').value = '';
      if (returnPartyInput) returnPartyInput.value = destination.dataset.partyTab;
    } else {
      document.getElementById('capture-return').value = destination.dataset.captureReturn || (destination.dataset.captureSection ? 'section' : 'back');
      document.getElementById('capture-return-section').value = destination.dataset.captureSection || '';
      if (returnPartyInput) returnPartyInput.value = '';
    }
    const clauseSave = document.getElementById('sc-save-clause');
    if (clauseSave) clauseSave.click();else form.requestSubmit(document.getElementById('capture-save'));
  });
  document.getElementById('capture-discard-back').addEventListener('click', function () {
    unsaved.close();
    submitting = true;
    if (destination && destination.dataset && destination.dataset.partyTab) {
      const targetUrl = new URL(form.getAttribute('action'), window.location.href);
      targetUrl.searchParams.set('party', destination.dataset.partyTab);
      window.location.assign(targetUrl.href);
      return;
    }
    if (destination === closeBtn && closeBtn && closeBtn.dataset.closeUrl) {
      window.location.assign(closeBtn.dataset.closeUrl);
      return;
    }
    window.location.assign(destination.href);
  });
  form.addEventListener('submit', function () { submitting = true; });
  window.addEventListener('beforeunload', function (event) {
    if (!submitting && dirty()) { event.preventDefault();event.returnValue = ''; }
  });
  document.querySelectorAll('[data-close-dialog]').forEach(button => button.addEventListener('click', function () {
    document.getElementById(button.dataset.closeDialog).close();
  }));
  const commencement = document.getElementById('field_COMMENCEMENT_DATE');
  const duration = document.getElementById('field_DURATION_MONTHS');
  if (commencement && duration) {
    let timer, requestNumber = 0;
    function calculate() {
      clearTimeout(timer);
      const current = ++requestNumber;
      timer = setTimeout(async function () {
        const url = new URL(form.getAttribute('action'), window.location.href);
        url.searchParams.set('calculate','1');url.searchParams.set('COMMENCEMENT_DATE',commencement.value);
        url.searchParams.set('DURATION_MONTHS',duration.value);
        try {
          const response = await fetch(url,{credentials:'same-origin'});
          if (!response.ok) return;
          const data = await response.json();if (current !== requestNumber) return;
          ['expiry_date','renewal_notice_date'].forEach(key => {
            const output = document.getElementById('display_' + key.toUpperCase());
            if (output) output.textContent = data.dates[key] || '[' + key.toUpperCase() + ']';
          });
          const conflicts = document.getElementById('period-conflicts');
          conflicts.hidden = !data.differences.length;
          document.getElementById('period-differences').textContent = data.differences.map(row => row.label + ': saved ' + row.saved + '; calculated ' + row.calculated).join('\n');
          conflicts.querySelector('input').checked = false;
        } catch (error) { /* Save still performs authoritative calculation and validation. */ }
      },200);
    }
    commencement.addEventListener('input',calculate);commencement.addEventListener('change',calculate);duration.addEventListener('input',calculate);
  }

  const unitSelect = document.getElementById('premises-unit-select');
  const portionField = document.getElementById('field_LEASED_PORTION_DESCRIPTION');
  const unitModal = document.getElementById('unit-register-modal');
  const openUnitModalBtn = document.getElementById('open-unit-register-modal');
  if (unitSelect && portionField) {
    let lastAutoLabel = unitSelect.selectedOptions[0]?.dataset.label || '';
    unitSelect.addEventListener('change', function () {
      const opt = unitSelect.selectedOptions[0];
      const label = opt && opt.value ? (opt.dataset.label || opt.textContent.trim()) : '';
      if (label) {
        portionField.value = label;
        lastAutoLabel = label;
      } else if (!portionField.value.trim() || portionField.value.trim() === lastAutoLabel) {
        portionField.value = '';
        lastAutoLabel = '';
      }
    });
  }
  if (unitModal && openUnitModalBtn) {
    const unitForm = document.getElementById('unit-register-form');
    const unitIdInput = document.getElementById('unit-register-id');
    const unitIdentInput = document.getElementById('unit-identifier-input');
    const unitDescInput = document.getElementById('unit-description-input');
    const unitResetBtn = document.getElementById('unit-register-reset');
    const unitSaveBtn = document.getElementById('unit-register-save');
    const unitErrorEl = document.getElementById('unit-register-error');
    const unitStatusEl = document.getElementById('unit-register-status');
    const unitRowsBody = document.getElementById('unit-register-rows');
    const unitDataScript = document.getElementById('capture-property-units');
    let units = unitDataScript ? JSON.parse(unitDataScript.textContent) : [];

    function resetUnitForm() {
      if (unitIdInput) unitIdInput.value = '';
      if (unitIdentInput) unitIdentInput.value = '';
      if (unitDescInput) unitDescInput.value = '';
      if (unitResetBtn) unitResetBtn.hidden = true;
      if (unitSaveBtn) unitSaveBtn.textContent = 'Save Unit';
    }

    function renderUnits(selectedId) {
      if (unitRowsBody) {
        unitRowsBody.replaceChildren();
        if (!units.length) {
          const cell = unitRowsBody.insertRow().insertCell();
          cell.colSpan = 3;
          cell.textContent = 'No units registered yet. Add a unit above, or leave premises as Whole property.';
        } else {
          units.forEach(u => {
            const tr = unitRowsBody.insertRow();
            tr.dataset.unitRow = String(u.unit_id);
            tr.insertCell().textContent = u.identifier;
            tr.insertCell().textContent = u.description || '\u2014';
            const act = tr.insertCell();
            const btn = document.createElement('button');
            btn.type = 'button';
            btn.className = 'unit-edit-btn';
            btn.textContent = 'Edit';
            btn.addEventListener('click', () => {
              unitIdInput.value = String(u.unit_id);
              unitIdentInput.value = u.identifier;
              unitDescInput.value = u.description || '';
              if (unitResetBtn) unitResetBtn.hidden = false;
              if (unitSaveBtn) unitSaveBtn.textContent = 'Save Changes';
              if (unitErrorEl) unitErrorEl.hidden = true;
              if (unitStatusEl) unitStatusEl.hidden = true;
              unitIdentInput.focus();
            });
            act.append(btn);
          });
        }
      }
      if (unitSelect) {
        const keep = selectedId !== undefined ? String(selectedId || '') : unitSelect.value;
        unitSelect.replaceChildren(new Option('Whole property (no specific unit)', ''));
        units.forEach(u => {
          const opt = new Option(u.label, String(u.unit_id));
          opt.dataset.identifier = u.identifier;
          opt.dataset.description = u.description || '';
          opt.dataset.label = u.label;
          unitSelect.add(opt);
        });
        unitSelect.value = keep;
        if (keep && portionField) {
          const active = units.find(u => String(u.unit_id) === keep);
          if (active) portionField.value = active.label;
        }
      }
    }

    openUnitModalBtn.addEventListener('click', () => {
      resetUnitForm();
      if (unitErrorEl) unitErrorEl.hidden = true;
      if (unitStatusEl) unitStatusEl.hidden = true;
      renderUnits();
      unitModal.showModal();
      if (unitIdentInput) unitIdentInput.focus();
    });
    if (unitResetBtn) {
      unitResetBtn.addEventListener('click', () => {
        resetUnitForm();
        if (unitIdentInput) unitIdentInput.focus();
      });
    }
    if (unitForm) {
      unitForm.addEventListener('submit', async function (event) {
        event.preventDefault();
        if (unitErrorEl) unitErrorEl.hidden = true;
        if (unitStatusEl) unitStatusEl.hidden = true;
        const body = new URLSearchParams(new FormData(unitForm));
        try {
          const response = await fetch(unitForm.getAttribute('action'), {
            method: 'POST',
            credentials: 'same-origin',
            headers: { Accept: 'application/json', 'X-Requested-With': 'fetch' },
            body,
          });
          const payload = await response.json();
          if (!response.ok || !payload.ok) {
            throw new Error(payload.error || 'Could not save unit.');
          }
          units = payload.units || [];
          const keepSelection = unitSelect ? unitSelect.value : '';
          const updatedSelection = unitIdInput.value && keepSelection === String(payload.unit.unit_id)
            ? String(payload.unit.unit_id)
            : keepSelection;
          renderUnits(updatedSelection);
          resetUnitForm();
          if (unitStatusEl) {
            unitStatusEl.textContent = 'Unit saved: ' + payload.unit.label;
            unitStatusEl.hidden = false;
          }
        } catch (err) {
          if (unitErrorEl) {
            unitErrorEl.textContent = err.message || 'Could not save unit.';
            unitErrorEl.hidden = false;
          }
        }
      });
    }
    renderUnits();
  }

  const scEditor = document.getElementById('sc-editor');
  if (scEditor) {
    const mode = document.getElementById('sc-mode');
    const list = document.getElementById('sc-clauses');
    const count = document.getElementById('sc-count');
    const rows = document.getElementById('sc-table-rows');
    const entry = document.getElementById('sc-entry');
    const heading = document.getElementById('sc-heading');
    const custom = document.getElementById('sc-custom');
    const body = document.getElementById('sc-text');
    const status = document.getElementById('sc-entry-status');
    const add = document.getElementById('sc-add');
    const readOnly = scEditor.dataset.frozen === '1';
    const clauses = JSON.parse(document.getElementById('sc-saved-clauses').textContent);
    let editing = -1, entryInitial = '', richBlocks=null, richPatches=[];
    const rich=document.getElementById('sc-rich-text');
    document.getElementById('sc-import')?.addEventListener('pm-sc-import-opening',event=>{if(dirty() || !entry.hidden){event.preventDefault();document.getElementById('sc-table-status').textContent='Save or cancel the open clause before importing.';}});
    const entryState = () => JSON.stringify([heading.value,custom.value,body.value,richPatches]);
    scEntryDirty = () => !entry.hidden && entryState() !== entryInitial;
    function closeEntry() { entry.hidden = true;entry.disabled = true;status.textContent = ''; }
    function openEntry(index) {
      if (readOnly) return;
      editing = index;
      const clause = clauses[index];
      heading.value = clause ? clause.heading_type : '';
      custom.value = clause && clause.heading_type === 'Custom' ? clause.heading : '';
      body.value = clause ? clause.text : '';
      if(clause?.imported)custom.removeAttribute('maxlength');else custom.maxLength=200;
      richBlocks=clause?.blocks ? JSON.parse(JSON.stringify(clause.blocks)) : null;richPatches=clause?.block_edits ? JSON.parse(JSON.stringify(clause.block_edits)) : [];
      rich.replaceChildren();rich.hidden=!richBlocks;body.hidden=!!richBlocks;
      if(richBlocks)window.PMSCRich.draw(rich,richBlocks,true,()=>{body.value=window.PMSCRich.plain(richBlocks);},richPatches);
      document.getElementById('sc-custom-wrap').hidden = heading.value !== 'Custom';
      document.getElementById('sc-entry-number').textContent = clause?.imported ? (clause.reference || clause.number || 'Imported entry') : clause?.number || 'SC-' + String(index < 0 ? clauses.length + 1 : index + 1).padStart(2,'0');
      entry.hidden = false;entry.disabled = false;status.textContent = '';
      entryInitial = entryState();heading.focus();
    }
    function renderTable() {
      rows.replaceChildren();
      if (!clauses.length) {
        const cell = rows.insertRow().insertCell();cell.colSpan = 3;
        cell.textContent = 'No supplementary conditions recorded.';
      }
      clauses.forEach((clause,index) => {
        const row = rows.insertRow();
        row.insertCell().textContent = clause.imported ? (clause.reference || clause.number || '\u2014') : clause.number || 'SC-' + String(index + 1).padStart(2,'0');
        const titleCell = row.insertCell();titleCell.className = 'sc-clause-heading';
        titleCell.textContent = clause.imported ? (clause.heading || (clause.text || '').slice(0,120) || 'Table / image') : (clause.heading || clause.heading_type).toUpperCase();
        const button = document.createElement('button');button.type = 'button';button.textContent = 'Edit';button.className = 'sc-edit';button.disabled = readOnly;
        button.addEventListener('click',() => openEntry(index));row.insertCell().append(button);
      });
      add.disabled = readOnly;
    }
    function stageClauses() {
      list.replaceChildren();count.value = String(clauses.length);
      clauses.forEach((clause,index) => {
        Object.entries({sc_heading_type:clause.heading_type,sc_custom_heading:clause.heading_type === 'Custom' ? clause.heading : '',sc_text:clause.text,sc_block_edits:JSON.stringify(clause.block_edits || [])}).forEach(([key,value]) => {
          const input = document.createElement('input');input.type = 'hidden';input.name = key + '_' + (index + 1);input.value = value;list.append(input);
        });
      });
    }
    add.addEventListener('click',() => openEntry(-1));
    heading.addEventListener('change',() => {
      document.getElementById('sc-custom-wrap').hidden = heading.value !== 'Custom';
      // Seed new, empty clauses only; never replace existing wording or user edits.
      if (editing < 0 && heading.value === 'Deposit Refund \u2014 Lessee Banking Details' && !body.value.trim()) {
        body.value = [
          'Any refundable deposit due to the Lessee upon termination of the lease shall be paid into the following bank account nominated by the Lessee, subject to the deposit refund provisions of the Core Lease Agreement.',
          'Account Holder: __________________________',
          'Bank Name: ______________________________',
          'Account Number: _________________________',
          'Branch Code: ____________________________'
        ].join('\n');
      }
    });
    document.getElementById('sc-cancel').addEventListener('click',closeEntry);
    document.getElementById('sc-save-clause').addEventListener('click',function () {
      if (readOnly) return;
      if (!heading.value) {
        status.textContent = 'Choose a clause heading.';return;
      }
      const title = heading.value === 'Custom' ? (clauses[editing]?.imported ? custom.value : custom.value.trim()) : heading.value;
      const text = richBlocks ? body.value : body.value.trim();
      const imported=!!clauses[editing]?.imported;
      if ((!imported && !title) || (!text && !richBlocks && !title)) { status.textContent = 'Enter a clause heading and clause text.';return; }
      const clause = {...(clauses[editing] || {}),heading_type:heading.value,heading:title,text:text};
      if(richBlocks){clause.blocks=richBlocks;clause.block_edits=richPatches;}
      const proposed = clauses.slice();
      if (editing < 0) proposed.push(clause);else proposed[editing] = clause;
      clauses.splice(0,clauses.length,...proposed);mode.value = 'add';
      stageClauses();renderTable();closeEntry();
      form.requestSubmit();
    });
    form.addEventListener('submit',function (event) {
      if (scEntryDirty()) {
        event.preventDefault();submitting = false;
        status.textContent = 'Click Save Clause or Cancel before saving the lease.';
      }
    });
    renderTable();
  }
  const bank = document.getElementById('bank_detail_id');
  if (bank) {
    const accounts = JSON.parse(document.getElementById('capture-banks').textContent);
    const rows = document.getElementById('capture-bank-rows');
    const readonly = document.getElementById('capture-banking').dataset.readonly === '1';
    const status = document.getElementById('bank-selection-status');
    function renderAccounts() {
      rows.replaceChildren();
      if (!accounts.length) {
        const cell = rows.insertRow().insertCell();cell.colSpan = 4;
        cell.textContent = 'No bank accounts registered for this property. Please add an account in Banking Register.';
      }
      accounts.forEach(account => {
        const row = rows.insertRow();const assigned = String(account.bank_detail_id) === bank.value;
        row.style.backgroundColor = assigned ? '#dcfce7' : '';
        [account.bank_name,account.account_holder,'\u2022\u2022\u2022\u2022' + String(account.account_number || '').slice(-4)].forEach(value => {
          row.insertCell().textContent = value || 'Not recorded';
        });
        const actions = row.insertCell();
        const assign = document.createElement('button');assign.type = 'button';assign.textContent = 'Assign';assign.disabled = readonly;
        assign.addEventListener('click',function () {
          bank.value = String(account.bank_detail_id);
          document.getElementById('refresh-bank-snapshot').value = '1';
          renderAccounts();status.textContent = 'Assignment not yet saved. Click Save to keep it on this lease.';
        });actions.append(assign);
        if (assigned) { const label = document.createElement('strong');label.textContent = ' Assigned to this Lease';actions.append(label); }
      });
    }
    renderAccounts();
  }
  const count = document.getElementById('lessee-count');
  const groups = document.getElementById('capture-lessees');
  const prototype = document.getElementById('capture-lessee-template');
  const data = document.getElementById('capture-tenants');
  if (!count || !groups || !prototype) return;
  const tenants = data ? JSON.parse(data.textContent) : [];
  let operation = '';
  let newGroup = null;
  const choice = document.getElementById('party-tenant-choice');
  const selectionChanged = document.getElementById('tenant-selection-changed');
  const lessorsPanel = document.getElementById('party-lessors');
  const lesseesPanel = document.getElementById('party-lessees');
  const showLessorsBtn = document.getElementById('show-lessors');
  const showLesseesBtn = document.getElementById('show-lessees');
  let activePartyTab = (lessorsPanel && !lessorsPanel.hidden) ? 'lessors' : (lesseesPanel && !lesseesPanel.hidden) ? 'lessees' : '';
  function syncPartyButtons() {
    if (showLessorsBtn) showLessorsBtn.setAttribute('aria-pressed', activePartyTab === 'lessors' ? 'true' : 'false');
    if (showLesseesBtn) showLesseesBtn.setAttribute('aria-pressed', activePartyTab === 'lessees' ? 'true' : 'false');
  }
  function openPartySection(tabName) {
    activePartyTab = tabName;
    const initialMsg = document.getElementById('party-initial-message');
    if (initialMsg) initialMsg.hidden = true;
    if (lessorsPanel) lessorsPanel.hidden = tabName !== 'lessors';
    if (lesseesPanel) lesseesPanel.hidden = tabName !== 'lessees';
    if (tabName !== 'lessees') {
      document.getElementById('party-tenant-selection').hidden = true;
      groups.hidden = true;
      Array.from(groups.children).forEach(group => { group.hidden = true; });
      operation = tabName;
    } else if (operation !== 'select' && operation !== 'add') {
      document.getElementById('party-tenant-selection').hidden = true;
      groups.hidden = true;
      Array.from(groups.children).forEach(group => { group.hidden = true; });
      operation = 'lessees';
    }
    syncPartyButtons();
  }
  function show(operationName) {
    const initialMsg = document.getElementById('party-initial-message');
    if (initialMsg) initialMsg.hidden = true;
    if (operationName === 'lessors') {
      openPartySection('lessors');
      return;
    }
    activePartyTab = 'lessees';
    if (lessorsPanel) lessorsPanel.hidden = true;
    if (lesseesPanel) lesseesPanel.hidden = false;
    document.getElementById('party-tenant-selection').hidden = operationName !== 'select';
    groups.hidden = operationName !== 'add';
    Array.from(groups.children).forEach(group => { group.hidden = true; });
    operation = operationName;
    syncPartyButtons();
  }
  syncPartyButtons();
  function hasParticulars(group) {
    return Array.from(group.querySelectorAll('textarea')).some(input => input.value.trim() !== '');
  }
  function availableGroup() {
    const empty = Array.from(groups.children).find(group => !hasParticulars(group) && !group.querySelector('.register-choice')?.value);
    if (empty) return empty;
    if (groups.children.length >= 50) return null;
    const index = groups.children.length + 1;
    const holder = document.createElement('template');
    holder.innerHTML = prototype.innerHTML.replaceAll('LESSEE_1_', 'LESSEE_' + index + '_').replaceAll('Lessee 1', 'Lessee ' + index).replaceAll('tenant_register_id_1', 'tenant_register_id_' + index);
    const group = holder.content.firstElementChild;
    group.dataset.lesseeIndex = index;
    group.querySelector('legend').textContent = 'Lessee(s)';
    groups.appendChild(group);
    count.value = String(groups.children.length);
    return group;
  }
  function lesseeTypeLabels(group) {
    const type = group.querySelector('[data-lessee-type]');
    if (!type) return;
    const juristic = type.value === 'juristic_person';
    const representative = group.querySelector('.lessee-representative');
    if (representative) representative.hidden = !juristic && !Array.from(representative.querySelectorAll('textarea')).some(input => input.value.trim() !== '');
    group.querySelector('[data-lessee-label="LEGAL_NAME"]').textContent = juristic ? 'Registered Entity Name' : 'Full Name';
    group.querySelector('[data-lessee-label="IDENTITY_NUMBER"]').textContent = juristic ? 'Registration Number' : 'ID Number';
  }
  const current = document.getElementById('party-current-lessees');
  function removeGroup(group) {
        const registered = group.querySelector('.register-choice')?.value;
        if (choice.value === registered) { choice.value = '';selectionChanged.value = '0'; }
        group.remove();newGroup = null;
        Array.from(groups.children).forEach((item,offset) => {
          const index = offset + 1;item.dataset.lesseeIndex = String(index);
          item.querySelectorAll('[name],[id],[for],[data-field]').forEach(input => {
            for (const attribute of ['name','id','for']) {
              const value = input.getAttribute(attribute);
              if (value) input.setAttribute(attribute,value.replace(/LESSEE_\d+_/g,'LESSEE_'+index+'_').replace(/tenant_register_id_\d+/g,'tenant_register_id_'+index));
            }
            if (input.dataset.field) input.dataset.field = input.dataset.field.replace(/LESSEE_\d+_/g,'LESSEE_'+index+'_');
          });
        });
        count.value = String(groups.children.length);
        if (!groups.children.length) availableGroup();
        refreshSelected();
  }
  function refreshSelected() {
    if (!current) return;
    current.replaceChildren();
    Array.from(groups.children).forEach(group => {
      if (!hasParticulars(group) && !group.querySelector('.register-choice')?.value) return;
      const row = document.createElement('div');row.className = 'party-selected-row';
      const label = document.createElement('span');label.textContent = group.querySelector('textarea')?.value || 'Lessee(s)';
      const edit = document.createElement('button');edit.type = 'button';edit.textContent = 'Edit';
      edit.addEventListener('click',() => {show('add');group.hidden = false;group.querySelector('textarea')?.focus();});
      const remove = document.createElement('button');remove.type = 'button';remove.textContent = 'Remove';remove.disabled = form.dataset.frozen === '1';
      remove.addEventListener('click',() => {
        if (form.dataset.frozen === '1') return;
        removeGroup(group);
        document.getElementById('party-tenant-status').textContent = 'Selection changed. Save to keep it on this lease.';
      });
      row.append(label,edit,remove);current.appendChild(row);
    });
  }
  Array.from(groups.children).forEach(lesseeTypeLabels);
  refreshSelected();
  groups.addEventListener('input',refreshSelected);
  groups.addEventListener('change',function (event) {
    if (event.target.matches('[data-lessee-type]')) lesseeTypeLabels(event.target.closest('fieldset'));
  });
  function requestPartySwitch(tabBtn, tabName) {
    if (activePartyTab === tabName) return;
    if (dirty() && unsaved && typeof unsaved.showModal === 'function') {
      destination = tabBtn;
      unsaved.showModal();
      return;
    }
    openPartySection(tabName);
  }
  if (showLessorsBtn) showLessorsBtn.addEventListener('click', () => requestPartySwitch(showLessorsBtn, 'lessors'));
  if (showLesseesBtn) showLesseesBtn.addEventListener('click', () => requestPartySwitch(showLesseesBtn, 'lessees'));
  const editLessorRepBtn = document.getElementById('edit-lessor-representative');
  const lessorRepModal = document.getElementById('lessor-representative-modal');
  const lessorRepForm = document.getElementById('lessor-representative-form');
  const lessorRepDisplay = document.getElementById('lessor-rep-display');
  if (editLessorRepBtn && lessorRepModal && lessorRepForm) {
    const ownerSelect = document.getElementById('lessor-rep-owner-select');
    const nameInput = document.getElementById('lessor-rep-name');
    const idInput = document.getElementById('lessor-rep-id');
    const capInput = document.getElementById('lessor-rep-capacity');
    const errEl = document.getElementById('lessor-rep-error');
    const cancelBtn = document.getElementById('cancel-lessor-rep-modal');

    function restoreLessorRepFields() {
      if (nameInput) nameInput.value = nameInput.dataset.savedValue || '';
      if (idInput) idInput.value = idInput.dataset.savedValue || '';
      if (capInput) capInput.value = capInput.dataset.savedValue || '';
      if (ownerSelect && ownerSelect.tagName === 'SELECT' && ownerSelect.dataset.savedValue !== undefined) {
        ownerSelect.value = ownerSelect.dataset.savedValue;
      }
      if (errEl) errEl.hidden = true;
    }

    if (ownerSelect && ownerSelect.tagName === 'SELECT') {
      ownerSelect.dataset.savedValue = ownerSelect.value || '';
      ownerSelect.addEventListener('change', () => {
        const opt = ownerSelect.selectedOptions[0];
        if (opt && opt.value) {
          if (nameInput) nameInput.value = opt.dataset.name || '';
          if (idInput) idInput.value = opt.dataset.identity || '';
          if (capInput && !capInput.value.trim()) capInput.value = 'Owner';
        }
      });
    }

    function refreshRegisteredOwner(){
      if(Number(lessorRepForm.dataset.ownerPropertyId)!==26||!ownerSelect||ownerSelect.tagName!=='SELECT')return;
      const option=ownerSelect.selectedOptions[0],registered=Boolean(option&&option.value&&!option.disabled);
      if(registered){if(nameInput)nameInput.value=option.dataset.name||'';if(idInput)idInput.value=option.dataset.identity||'';}
      if(nameInput)nameInput.readOnly=registered;if(idInput)idInput.readOnly=registered;
    }
    ownerSelect?.addEventListener('change',refreshRegisteredOwner);
    editLessorRepBtn.addEventListener('click', () => {
      restoreLessorRepFields();refreshRegisteredOwner();
      lessorRepModal.showModal();
      if (nameInput) nameInput.focus();
    });
    if (cancelBtn) {
      cancelBtn.addEventListener('click', () => {
        restoreLessorRepFields();
        lessorRepModal.close();
      });
    }
    lessorRepForm.addEventListener('submit', async function (event) {
      event.preventDefault();
      if (errEl) errEl.hidden = true;
      const body = new URLSearchParams(new FormData(lessorRepForm));
      for (const field of ['version', 'draft_id', 'registration_token']) {
        const mainInput = form.querySelector('[name="' + field + '"]');
        if (mainInput) body.set(field, mainInput.value);
      }
      try {
        const response = await fetch(lessorRepForm.getAttribute('action'), {
          method: 'POST',
          credentials: 'same-origin',
          headers: { Accept: 'application/json', 'X-Requested-With': 'fetch' },
          body,
        });
        const payload = await response.json();
        if (!response.ok || !payload.saved) {
          throw new Error(payload.error || 'Could not save owner representative.');
        }
        const rep = payload.representative || {};
        if (nameInput) { nameInput.value = rep.signatory_name || ''; nameInput.dataset.savedValue = nameInput.value; }
        if (idInput) { idInput.value = rep.signatory_identity_number || ''; idInput.dataset.savedValue = idInput.value; }
        if (capInput) { capInput.value = rep.signatory_capacity || ''; capInput.dataset.savedValue = capInput.value; }
        if (ownerSelect && ownerSelect.tagName === 'SELECT') {
          ownerSelect.value = rep.owner_id != null ? String(rep.owner_id) : '';
          ownerSelect.dataset.savedValue = ownerSelect.value;
        }
        if (lessorRepDisplay) {
          if (rep.signatory_name || rep.signatory_identity_number) {
            let text = rep.signatory_name || '';
            if (rep.signatory_identity_number) text += (text ? ' \u00b7 ' : '') + rep.signatory_identity_number;
            if (rep.signatory_capacity) text += ' (' + rep.signatory_capacity + ')';
            lessorRepDisplay.textContent = text;
          } else {
            lessorRepDisplay.textContent = 'No owner representative appointed yet. Use Edit Representative to appoint or edit one.';
          }
        }
        const confirmNotice = document.getElementById('lessor-rep-confirm-notice');
        if (confirmNotice) confirmNotice.hidden = true;
        form.querySelector('[name="version"]').value = String(payload.version);
        form.querySelector('[name="draft_id"]').value = payload.draft_id;
        lessorRepForm.querySelector('[name="version"]').value = String(payload.version);
        lessorRepForm.querySelector('[name="draft_id"]').value = payload.draft_id;
        form.setAttribute('action', payload.capture_url);
        lessorRepForm.setAttribute('action', payload.capture_url);
        document.querySelectorAll('[data-capture-back],[data-capture-section]').forEach(link => {
          const url = new URL(link.href, window.location.href);
          url.searchParams.set('draft_id', payload.draft_id);
          link.href = url.href;
        });
        if (closeBtn && closeBtn.dataset.closeUrl) {
          const cu = new URL(closeBtn.dataset.closeUrl, window.location.href);
          cu.searchParams.set('draft_id', payload.draft_id);
          closeBtn.dataset.closeUrl = cu.href;
        }
        window.history?.replaceState(null, '', payload.capture_url);
        lessorRepModal.close();
      } catch (err) {
        if (errEl) {
          errEl.textContent = err.message || 'Could not save owner representative.';
          errEl.hidden = false;
        }
      }
    });
  }
  document.getElementById('select-tenant').addEventListener('click', function () {
    show('select');choice.focus();
  });
  document.getElementById('add-lessee').addEventListener('click', function () {
    if (!newGroup || (operation === 'add' && hasParticulars(newGroup))) newGroup = availableGroup();
    if (!newGroup) return;
    show('add');newGroup.hidden = false;
    const register = newGroup.querySelector('.register-choice');
    if (register) register.hidden = true;
    newGroup.querySelector('textarea')?.focus();
  });
  function showTenantDetails(tenant) {
    const host = document.getElementById('party-selected-details');
    host.replaceChildren();
    if (!tenant) return;
    const card = document.createElement('section');card.className = 'party-particulars';
    const heading = document.createElement('h3');heading.textContent = 'Selected tenant';card.appendChild(heading);
    const details = document.createElement('dl');
    const labels = {legal_name:'Name',party_type:'Party Type',entity_type:'Entity Type',identity_number:'Registration / ID Number',address:'Address',physical_address:'Physical Address',service_address:'Service Address',email:'Email',phone:'Phone',signatory_name:'Representative',signatory_identity_number:'Representative ID Number',signatory_capacity:'Representative Capacity (as recorded)',representative_email:'Representative Email',representative_phone:'Representative Phone'};
    Object.entries(labels).forEach(function (entry) {
      if (tenant.party_type === 'natural_person' && /^(signatory_|representative_)/.test(entry[0])) return;
      const value = tenant[entry[0]];
      if (value == null || String(value).trim() === '') return;
      const label = document.createElement('dt');label.textContent = entry[1];
      const content = document.createElement('dd');content.textContent = value;
      details.append(label,content);
    });
    card.appendChild(details);host.appendChild(card);
  }
  let selectionSaving = false;
  let savedChoice = choice.value;
  const selectionStatus = document.getElementById('party-tenant-status');
  function markTenantSaved() {
    const tenantField = name => /^(LESSEE_|tenant_register_id_|selected_tenant_id$|tenant_selection_changed$)/.test(name);
    const before = JSON.parse(originalState).filter(entry => !tenantField(entry[0]));
    const currentState = JSON.parse(state());
    const names = new Set(currentState.map(entry => entry[0]));
    originalState = JSON.stringify(currentState.flatMap(entry => {
      if (tenantField(entry[0])) return [entry];
      const original = before.find(row => row[0] === entry[0]);
      return original ? [original] : [];
    }).concat(before.filter(entry => !names.has(entry[0]))));
  }
  form.addEventListener('submit',function (event) {
    if (selectionSaving) { event.preventDefault();submitting = false;selectionStatus.textContent = 'Wait for the tenant selection to finish saving.'; }
  });
  choice.addEventListener('change',async function () {
    if (form.dataset.frozen === '1' || !choice.value || selectionSaving) return;
    const identifier = choice.value;
    selectionSaving = true;choice.disabled = true;
    selectionStatus.textContent = 'Saving…';
    const saveButton = document.getElementById('capture-save');
    if (saveButton) saveButton.disabled = true;
    try {
      const body = new URLSearchParams({action:'save_tenant_selection',selected_tenant_id:identifier});
      for (const name of ['csrf_token','version','registration_token']) {
        const input = form.querySelector('[name="'+name+'"]');
        if (input) body.set(name,input.value);
      }
      const response = await fetch(form.getAttribute('action'),{method:'POST',credentials:'same-origin',headers:{Accept:'application/json'},body});
      if (!response.ok) throw new Error('Selection not saved');
      const result = await response.json();
      if (result.saved !== true || String(result.tenant.tenant_id) !== identifier) throw new Error('Invalid save confirmation');
      const tenant = tenants.find(row => String(row.id) === identifier);
      if (tenant) Object.assign(tenant,result.tenant);
      Array.from(groups.children).forEach(group => group.remove());
      newGroup = null;count.value = '0';
      const target = availableGroup();
      const register = target.querySelector('.register-choice');
      register.value = identifier;
      register.dispatchEvent(new Event('change',{bubbles:true}));
      selectionChanged.value = '0';savedChoice = identifier;
      form.querySelector('[name="version"]').value = String(result.version);
      form.querySelector('[name="draft_id"]').value = result.draft_id;
      form.setAttribute('action',result.capture_url);
      document.querySelectorAll('[data-capture-back],[data-capture-section]').forEach(link => {
        const url = new URL(link.href,window.location.href);url.searchParams.set('draft_id',result.draft_id);link.href = url.href;
      });
      if (closeBtn && closeBtn.dataset.closeUrl) {
        const cu = new URL(closeBtn.dataset.closeUrl, window.location.href);
        cu.searchParams.set('draft_id', result.draft_id);
        closeBtn.dataset.closeUrl = cu.href;
      }
      window.history?.replaceState(null,'',result.capture_url);
      showTenantDetails(result.tenant);refreshSelected();markTenantSaved();
      const paymentReference = document.getElementById('tenant-payment-reference');
      if (paymentReference) paymentReference.textContent = 'Debtor Code: '+(result.tenant.debtor_code || '');
      selectionStatus.textContent = 'Saved';
    } catch (error) {
      choice.value = savedChoice;
      selectionStatus.textContent = 'Could not save the tenant selection. The previous selection is still shown. Reload before retrying if the lease changed.';
    } finally {
      selectionSaving = false;choice.disabled = false;
      if (saveButton) saveButton.disabled = false;
    }
  });
  if (form.dataset.hasErrors === '1') {
    newGroup = Array.from(groups.children).filter(hasParticulars).pop() || groups.firstElementChild;
    if (newGroup) {
      show('add');newGroup.hidden = false;
      const register = newGroup.querySelector('.register-choice');
      if (register) register.hidden = true;
    }
  }
  form.addEventListener('change', function (event) {
    const select = event.target.closest('.register-choice');
    if (!select || select.value === '') return;
    const tenant = tenants.find(row => String(row.id) === select.value);
    if (!tenant) return;
    const group = select.closest('fieldset');
    const type = group.querySelector('[data-lessee-type]');
    if (type) { type.value = tenant.party_type || '';lesseeTypeLabels(group); }
    const prefix = select.dataset.field.replace(/LEGAL_NAME$/, '');
    const fields = {LEGAL_NAME:'legal_name',IDENTITY_NUMBER:'identity_number',SIGNATORY_NAME:'signatory_name',SIGNATORY_IDENTITY_NUMBER:'signatory_identity_number',ADDRESS:'address',EMAIL:'email',PHONE:'phone'};
    Object.keys(fields).forEach(function (suffix) {
      const input = document.getElementById('field_' + prefix + suffix);
      if (input) input.value = tenant.party_type === 'natural_person' && suffix.startsWith('SIGNATORY_') ? '' : (tenant[fields[suffix]] || '');
    });
    lesseeTypeLabels(group);refreshSelected();
  });
}());
