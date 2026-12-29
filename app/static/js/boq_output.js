/* Existing Output routes; only applicable selection/capture controls are visible. */
(()=>{
  const form=document.getElementById('boq-output-selection');if(!form)return;
  const target=document.getElementById('boq-output-target'),value=document.getElementById('boq-output-value'),block=document.getElementById('boq-output-block');
  function sync(){
    const analysis=form.elements.report_type.value==='cost_analysis',quote=!analysis&&form.elements.presentation.value==='summary_client';for(const option of form.elements.scope_type.options)option.disabled=(analysis||quote)&&!['project','block','level'].includes(option.value);if(form.elements.scope_type.selectedOptions[0]?.disabled)form.elements.scope_type.value='project';if(analysis)form.elements.presentation.value='internal_working';
    const scope=form.elements.scope_type.value,needsTarget=['block','level','component','measurement'].includes(scope),needsValue=['activity','material'].includes(scope);
    target.hidden=!needsTarget;form.elements.scope_id.disabled=!needsTarget;form.elements.scope_id.required=needsTarget;
    target.querySelectorAll('optgroup').forEach(group=>{group.hidden=group.dataset.scope!==scope;group.disabled=group.hidden;});
    if(form.elements.scope_id.selectedOptions[0]?.parentElement.disabled)form.elements.scope_id.value='';
    value.hidden=!needsValue;form.elements.scope_value.disabled=!needsValue;form.elements.scope_value.required=needsValue;
    block.hidden=!['project','activity','material'].includes(scope);form.elements.block_filter_id.disabled=block.hidden;
    document.getElementById('boq-output-target-label').textContent=needsTarget?(form.elements.scope_id.selectedOptions[0]?.textContent||''):'';
  }
  form.elements.presentation.addEventListener('change',sync);form.elements.report_type.addEventListener('change',sync);form.elements.scope_type.addEventListener('change',sync);form.elements.scope_id.addEventListener('change',sync);sync();
  const toggle=document.getElementById('boq-output-email-toggle'),email=document.getElementById('boq-output-email');
  toggle?.addEventListener('click',()=>{email.hidden=!email.hidden;toggle.setAttribute('aria-expanded',String(!email.hidden));if(!email.hidden)email.elements.to_email.focus();});
})();
