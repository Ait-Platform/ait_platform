/* Shared RCM explicit-save binding; typing never submits or starts processing. */
(() => {
 'use strict';
 document.querySelectorAll('[data-rcm-save-form]').forEach(form=>{
  let operation;
  form.addEventListener('keydown',event=>{if(event.key==='Enter'&&event.target.tagName==='INPUT')event.preventDefault();});
  form.addEventListener('submit',event=>{
   if(form.dataset.saving==='true'){event.preventDefault();return;}
   form.dataset.saving='true';form.querySelectorAll('button[type=submit],button:not([type])').forEach(button=>{button.disabled=true;});
   operation=window.AITProcessing?window.AITProcessing.begin('saving'):null;
  });
  window.addEventListener('pageshow',()=>{
   form.dataset.saving='false';form.querySelectorAll('button[type=submit],button:not([type])').forEach(button=>{button.disabled=false;});
   if(operation&&window.AITProcessing)window.AITProcessing.end(operation);
  });
 });
})();
