/* Presentation-only header and immediate-parent navigation for local workspaces. */
(()=>{
  const heading=document.getElementById('boq-workspace-title'),back=document.getElementById('boq-project-back-btn');
  if(!heading||!back)return;
  const defaultHref=back.href;let parent=null,dirty=false;
  document.addEventListener('boq-capture-dirty',()=>{dirty=true;});
  document.addEventListener('boq-capture-clean',()=>{dirty=false;});
  function goBack(){
    if(!parent){window.location.assign(defaultHref);return;}
    if(dirty&&!window.confirm('Discard unsaved changes and go back?'))return;
    parent();
  }
  back.addEventListener('click',event=>{
    if(!parent||event.button!==0||event.ctrlKey||event.metaKey||event.shiftKey||event.altKey)return;
    event.preventDefault();goBack();
  });
  window.AITBOQWorkspaceHeader={
    set(label,onBack=null){
      heading.textContent=heading.dataset.prefix+' '+label;document.title=heading.textContent;
      parent=onBack;back.href=parent?window.location.href:defaultHref;
    },
    goBack
  };
})();
