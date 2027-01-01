/* Navigation/retrieval are explicit; only Save submits records. No access is inferred from legal people. */
(() => {
  'use strict';
  const selector=document.querySelector('[data-rcm-home-selector]');
  if(selector){
    const homeSelect=selector.querySelector('[name=home_id]'),roleSelect=selector.querySelector('[name=role]');
    homeSelect.addEventListener('change',()=>{if(roleSelect)roleSelect.value='';selector.requestSubmit();});
    if(roleSelect)roleSelect.addEventListener('change',()=>selector.requestSubmit());
  }
  const form=document.getElementById('home-administration-form');
  if(!form)return;
  const ready=form.dataset.extendedReady==='true',profileReady=form.dataset.profileReady==='true',homeId=form.dataset.homeId;
  const choice=form.elements.entity_choice,entityFields=Array.from(form.querySelectorAll('[data-entity-field]'));
  const edit=document.getElementById('edit-operating-entity'),message=document.getElementById('entity-message');
  const tbody=document.getElementById('entity-directors'),add=document.getElementById('add-entity-director');
  const save=document.querySelector('[form="home-administration-form"][type="submit"]');
  let entity=JSON.parse(document.getElementById('home-entity-data').textContent||'null');
  const linkedEntityId=entity?String(entity.id):'';
  let generation=0,busy=false,original='',previousCountry=form.elements.country_code.value;
  function snapshot(){return JSON.stringify(Array.from(new FormData(form).entries()));}
  function editable(enabled){
    entityFields.forEach(field=>{
      if(field.tagName==='SELECT')field.disabled=!enabled;
      else {field.disabled=!ready;field.readOnly=!enabled;}
    });
  }
  function rowActionsAllowed(){return Boolean(homeId&&entity&&entity.can_edit&&String(entity.id)===linkedEntityId);}
  function renderDirectors(){
    tbody.replaceChildren();
    const rows=entity?entity.directors:[];
    if(!rows.length){
      const tr=document.createElement('tr'),td=document.createElement('td');
      td.colSpan=5;td.className='p-3';td.textContent=entity?'No directors/proprietors captured yet.':'Select an operating entity. Save a new home/entity before managing this register.';
      tr.appendChild(td);tbody.appendChild(tr);
    }
    rows.forEach(row=>{
      const tr=document.createElement('tr');
      ['full_name','capacity','telephone','email'].forEach(key=>{const td=document.createElement('td');td.className='p-3';td.textContent=row[key]||'';tr.appendChild(td);});
      const actions=document.createElement('td');actions.className='p-3';
      if(rowActionsAllowed())['Edit','Remove'].forEach(action=>{
        const button=document.createElement('button');button.type='button';button.textContent=action;
        button.className=action==='Edit'?'mr-3 text-teal-900 underline':'text-red-700 underline';
        button.dataset[action==='Edit'?'editDirector':'removeDirector']=String(row.id);actions.appendChild(button);
      });
      tr.appendChild(actions);tbody.appendChild(tr);
    });
    add.disabled=!ready||!rowActionsAllowed();
  }
  function display(data){
    entity=data;form.elements.edit_entity.value='0';form.elements.entity_revision.value=data?String(data.revision):'';
    form.elements.entity_name.value=data?data.name||'':'';
    form.elements.entity_type.value=data?data.entity_type||'':'';
    form.elements.registration_number.value=data?data.registration_number||'':'';
    if(data&&!Array.from(form.elements.entity_country_code.options).some(option=>option.value===data.country_code)){
      const option=document.createElement('option');option.value=data.country_code;option.textContent=data.country_code;form.elements.entity_country_code.appendChild(option);
    }
    form.elements.entity_country_code.value=data?data.country_code:form.elements.country_code.value;
    editable(false);edit.hidden=!(data&&data.can_edit&&ready);renderDirectors();
  }
  edit.addEventListener('click',()=>{
    if(!entity||!entity.can_edit)return;
    form.elements.edit_entity.value='1';editable(true);edit.hidden=true;
    message.textContent='Editing this shared entity updates its legal details for every linked home. Home finances and permissions are unchanged.';
  });
  choice.addEventListener('change',async()=>{
    const token=++generation;message.textContent='';busy=false;
    if(choice.value===''||choice.value==='new'){
      display(null);
      if(choice.value==='new'){form.elements.edit_entity.value='1';editable(ready);}
      if(save)save.disabled=!profileReady;
      return;
    }
    if(!/^[1-9][0-9]*$/.test(choice.value))return;
    busy=true;if(save)save.disabled=true;display(null);
    try{
      const url=new URL(form.dataset.entityUrl,window.location.origin);url.pathname=url.pathname.replace(/\/0$/,'/'+choice.value);
      const response=await fetch(url,{credentials:'same-origin',headers:{Accept:'application/json'},cache:'no-store'});
      if(!response.ok)throw new Error('Entity retrieval failed');
      const data=await response.json();if(token!==generation)return;
      display(data);busy=false;if(save)save.disabled=!profileReady;
    }catch(error){
      if(token!==generation)return;
      busy=true;message.textContent='The saved entity could not be retrieved. Select it again before saving; nothing has been changed.';
    }
  });
  form.elements.country_code.addEventListener('change',()=>{
    if(choice.value==='new'&&form.elements.entity_country_code.value===previousCountry)form.elements.entity_country_code.value=form.elements.country_code.value;
    previousCountry=form.elements.country_code.value;
  });
  function cleanForDirector(){
    if(!rowActionsAllowed())return false;
    if(form.dataset.unsaved==='true'||form.elements.edit_entity.value==='1'||snapshot()!==original){message.textContent='Save home changes before editing directors/proprietors, so no unsaved details are lost.';if(save)save.focus();return false;}
    return true;
  }
  function openDirector(row){
    if(!cleanForDirector())return;
    const target=document.getElementById('director-form');
    target.elements.entity_id.value=String(entity.id);target.elements.entity_revision.value=String(entity.revision);
    target.elements.director_id.value=row?String(row.id):'';target.elements.revision.value=row?String(row.revision):'0';
    ['full_name','telephone','email'].forEach(key=>{target.elements[key].value=row?row[key]||'':'';});
    target.elements.capacity.value=row?row.capacity:'Director';
    document.getElementById('director-heading').textContent=row?'Edit Director / Proprietor':'Add Director / Proprietor';
    document.getElementById('director-dialog').showModal();target.elements.full_name.focus();
  }
  add.addEventListener('click',()=>openDirector(null));
  tbody.addEventListener('click',event=>{
    const button=event.target.closest('button');if(!button)return;
    const id=button.dataset.editDirector||button.dataset.removeDirector;
    const row=entity&&entity.directors.find(item=>String(item.id)===id);if(!row)return;
    if(button.dataset.editDirector){openDirector(row);return;}
    if(!cleanForDirector())return;
    const target=document.getElementById('remove-director-form');
    target.elements.entity_id.value=String(entity.id);target.elements.entity_revision.value=String(entity.revision);
    target.elements.director_id.value=String(row.id);target.elements.revision.value=String(row.revision);target.elements.confirmation.value='REMOVE';
    document.getElementById('remove-director-message').textContent='Remove '+row.full_name+' from this shared entity register? Linked homes retrieve the updated list. Historical records and system access are retained.';
    document.getElementById('remove-director-dialog').showModal();
  });
  document.querySelectorAll('[data-close-dialog]').forEach(button=>button.addEventListener('click',()=>document.getElementById(button.dataset.closeDialog).close()));
  let operation;
  [form,document.getElementById('director-form'),document.getElementById('remove-director-form')].filter(Boolean).forEach(target=>{
    target.addEventListener('keydown',event=>{if(event.key==='Enter'&&event.target.tagName==='INPUT')event.preventDefault();});
    target.addEventListener('submit',event=>{
      if(target.dataset.saving==='true'||(target===form&&(busy||!profileReady))){event.preventDefault();return;}
      target.dataset.saving='true';
      const button=target===form?save:target.querySelector('[type="submit"]');if(button)button.disabled=true;
      operation=window.AITProcessing?window.AITProcessing.begin('saving'):null;
    });
  });
  window.addEventListener('pageshow',()=>{
    [form,document.getElementById('director-form'),document.getElementById('remove-director-form')].filter(Boolean).forEach(target=>{
      target.dataset.saving='false';const button=target===form?save:target.querySelector('[type="submit"]');if(button)button.disabled=target===form&&(busy||!profileReady);
    });
    if(operation&&window.AITProcessing)window.AITProcessing.end(operation);
  });
  // Preserve submitted values if validation failed while editing/new capture.
  const editing=form.elements.edit_entity.value==='1',initialChoice=choice.value;
  if(entity&&!editing)display(entity);else {editable(ready&&(initialChoice==='new'||Boolean(entity&&entity.can_edit)));renderDirectors();edit.hidden=true;}
  if(editing&&ready){form.elements.edit_entity.value='1';editable(true);edit.hidden=true;}
  original=snapshot();
})();
