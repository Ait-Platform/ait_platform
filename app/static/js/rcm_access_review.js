/* Display and clear relationship-specific choices; the server validates every grant. */
(() => {
 'use strict';
 const form=document.querySelector('[data-relationship-review]');
 if(!form)return;
 const kind=form.elements.namedItem('kind');
 const fields=['duties','residents','capacity','permissions'];
 function show(clear){
  if(clear)fields.forEach(name=>{
   const input=form.elements.namedItem(name);
   if(!input)return;
   if(input.options)Array.from(input.options).forEach(option=>{option.selected=false;});
   else input.value='';
  });
  form.querySelectorAll('[data-relationship-fields]').forEach(section=>{
   section.hidden=!section.dataset.relationshipFields.split(' ').includes(kind.value);
   section.querySelectorAll('input,select,textarea').forEach(input=>{input.disabled=section.hidden;});
  });
  const residents=form.elements.namedItem('residents');
  const hadResidentSelection=Array.from(residents.options).some(option=>option.selected);
  residents.multiple=kind.value!=='resident';
  residents.size=kind.value==='resident'?1:4;
  if(kind.value==='resident'&&(clear||!hadResidentSelection))residents.selectedIndex=-1;
 }
 kind.addEventListener('change',()=>show(true));
 show(false);
})();
