/* Dependent scope selection; never creates building structure on navigation. */
(()=>{
 const form=document.getElementById('boq-register-scope');if(!form)return;
 const block=form.elements.block_id,level=form.elements.parent_id,component=form.elements.component_id;
 const tree=JSON.parse(document.getElementById('boq-register-tree').textContent),key='boq-scope-v3-'+form.elements.project_id.value+'-'+form.elements.shop_id.value;
 function save(){try{sessionStorage.setItem(key,JSON.stringify({block:block.value,level:level.value,component:component.value==='__add__'?'':component.value}));}catch(e){}}
 const cleanUrl=()=>{const url=new URL(form.action,location.href);for(const name of ['project_id','shop_id','tab'])url.searchParams.set(name,form.elements[name].value);return url;};
 function levels(){level.replaceChildren(new Option('Select Level',''));for(const entry of tree.find(entry=>String(entry.id)===block.value)?.levels||[])level.add(new Option(entry.name,entry.id));component.replaceChildren(new Option('Select Component',''));}
 block.addEventListener('change',()=>{levels();save();const url=cleanUrl();if(block.value)url.searchParams.set('block_id',block.value);location.assign(url);});
 level.addEventListener('change',()=>{component.value='';save();const url=cleanUrl();if(block.value)url.searchParams.set('block_id',block.value);if(level.value)url.searchParams.set('parent_id',level.value);location.assign(url);});
 component.addEventListener('change',()=>{if(component.value==='__add__'){component.value='';const button=document.createElement('button');Object.assign(button.dataset,{kind:'component',parent:level.value,name:'',edit:'0',url:form.dataset.addUrl});openBoqNodeModal(button);return;}save();form.requestSubmit();});
 document.addEventListener('click',event=>{if(event.target.closest('#boq-register-close'))component.value='';if(event.target.closest('#boq-applicable-items a'))save();});
 if(!new URL(location.href).searchParams.has('component_id')&&!new URL(location.href).searchParams.has('parent_id')&&!new URL(location.href).searchParams.has('block_id')){
  let prior;try{prior=JSON.parse(sessionStorage.getItem(key)||'null')}catch(e){}
  const owner=tree.find(entry=>String(entry.id)===prior?.block),floor=owner?.levels.find(entry=>String(entry.id)===prior?.level);
  if(floor&&floor.components.some(id=>String(id)===prior.component)){const url=cleanUrl();url.searchParams.set('component_id',prior.component);location.replace(url);}
 }
})();
