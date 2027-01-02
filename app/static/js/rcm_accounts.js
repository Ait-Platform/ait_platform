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
 category.addEventListener('change',()=>update(true));update(false);
})();
