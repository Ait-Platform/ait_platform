/* Local visibility only; no financial persistence or requests during input. */
(() => {
 'use strict';
 const form=document.querySelector('[data-financial-entry]');
 if(!form)return;
 const category=form.elements.namedItem('category');
 function update(clear){
  const contribution=category.value==='contributions',allocated=contribution||category.value==='rent';
  form.querySelectorAll('[data-contribution-field],[data-allocation-field]').forEach(label=>{
   const visible=label.hasAttribute('data-contribution-field')?contribution:allocated;
   label.hidden=!visible;
   label.querySelectorAll('input,select').forEach(input=>{input.disabled=!visible;if(clear&&!visible)input.value=input.tagName==='SELECT'?'0':'';});
  });
 }
 const defaultsElement=document.getElementById('resident-contribution-defaults');
 const defaults=defaultsElement?JSON.parse(defaultsElement.textContent):{};
 const resident=form.elements.namedItem('resident_id'),amount=form.elements.namedItem('amount');
 function populate(){
  if(category.value!=='contributions')return;
  const saved=defaults[resident.value];
  amount.value=saved&&saved.amount!==null&&saved.currency===form.dataset.currency?saved.amount:'';
 }
 resident.addEventListener('change',populate);
 category.addEventListener('change',()=>{update(true);if(category.value==='contributions')populate();});
 update(false);
 if(form.dataset.edit!=='true'&&resident.value!=='0'&&!amount.value)populate();
})();
