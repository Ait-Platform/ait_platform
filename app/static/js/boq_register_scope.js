/* Block/Level navigation only; never writes structure, measurements or costing. */
(()=>{
 const form=document.getElementById('boq-register-scope');if(!form)return;
 const block=form.elements.block_id,level=form.elements.parent_id,tree=JSON.parse(document.getElementById('boq-register-tree').textContent),key='boq-level-scope:'+form.elements.project_id.value+':'+form.elements.shop_id.value;
 function target(b,l){const url=new URL(form.action,location.href);for(const name of ['project_id','shop_id','tab'])url.searchParams.set(name,form.elements[name].value);if(b)url.searchParams.set('block_id',b);if(l)url.searchParams.set('parent_id',l);return url;}
 function remember(){try{sessionStorage.setItem(key,JSON.stringify({block:block.value,level:level.value}));}catch(_) {}}
 block.addEventListener('change',()=>{level.replaceChildren(new Option('Select Level',''));const levels=tree.find(b=>String(b.id)===block.value)?.levels||[];for(const entry of levels)level.add(new Option(entry.name,entry.id));if(levels.length)level.value=String(levels[0].id);remember();location.assign(target(block.value,level.value));});
 level.addEventListener('change',()=>{remember();location.assign(target(block.value,level.value));});
 const params=new URL(location.href).searchParams;if(!['component_id','parent_id','block_id'].some(k=>params.has(k))){try{const prior=JSON.parse(sessionStorage.getItem(key)||'null'),b=tree.find(b=>String(b.id)===prior?.block),l=b?.levels.find(l=>String(l.id)===prior?.level);if(l&&(String(b.id)!==block.value||String(l.id)!==level.value)){location.replace(target(b.id,l.id));return;}}catch(_) {}}
 remember();
})();
