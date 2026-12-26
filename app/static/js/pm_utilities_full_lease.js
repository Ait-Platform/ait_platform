/* Utilities adapter: reuse canonical Full Lease preparation, saver and isolated print adapter. */
import {fullLeaseWorkflow} from './lease_browser_assembly.js?v=a4-pagination-v4-20261226';
const root=document.querySelector('[data-browser-full-lease]');
if(root){
  const workflow=fullLeaseWorkflow(root),form=document.getElementById('output-filters'),source=document.getElementById('output-source');
  const lease=document.getElementById('output-lease'),status=document.getElementById('output-save-message'),area=document.getElementById('output-preview'),frame=document.getElementById('full-lease-preview');
  const print=document.getElementById('output-print'),email=document.getElementById('output-email'),save=document.getElementById('output-save'),download=document.getElementById('output-download');
  const scope=JSON.parse(document.getElementById('output-directory-context').textContent),catalog=JSON.parse(document.getElementById('output-catalog').textContent);
  const pdfConfig={runtime:root.dataset.pdfRuntime,worker:root.dataset.pdfWorker,assets:root.dataset.pdfAssets};
  let ready=false,busy=false,permissionBusy=false;
  const message=text=>{status.textContent=text;};
  function buttons(){for(const button of [print,email,save])button.disabled=busy||permissionBusy||!ready;source.disabled=lease.disabled=busy||permissionBusy;form.querySelector('button[type="submit"]').disabled=busy||permissionBusy;}
  function dirty(){ready=false;area.hidden=true;frame.removeAttribute('src');download.hidden=true;download.removeAttribute('href');window.AITPMPdfPrint?.clear();buttons();}
  source.addEventListener('change',()=>{dirty();const url=new URL(location.href);url.search='';url.searchParams.set('source',source.value);url.searchParams.set('report',catalog[source.value][0][0]);const origin=new URL(location.href).searchParams.get('origin');if(origin)url.searchParams.set('origin',origin);location.assign(url);});
  lease.addEventListener('change',dirty);
  async function preview(artifact){
    await new Promise((resolve,reject)=>{
      const timer=setTimeout(()=>{frame.onload=frame.onerror=null;reject(new Error('The preview did not open. Retry Preview or use Download PDF.'));},15000);
      frame.onload=()=>{clearTimeout(timer);frame.onload=frame.onerror=null;resolve();};
      frame.onerror=()=>{clearTimeout(timer);reject(new Error('The PDF preview could not be opened.'));};
      area.hidden=false;frame.src=artifact.url;
    });
    download.href=artifact.fileUrl+'&download=1';download.removeAttribute('aria-disabled');download.removeAttribute('tabindex');download.hidden=false;
    document.getElementById('output-preview-help').hidden=true;ready=true;message('Full Lease preview opened from the verified stored PDF.');
  }
  async function run(action,callback){if(busy)return;busy=true;buttons();try{await workflow.run(action,callback);}catch(error){message(error.message||'The requested action was not confirmed. Retry Preview.');}finally{busy=false;buttons();}}
  print.addEventListener('click',()=>run('print',artifact=>window.AITPMPdfPrint.print(artifact.blob,'AIT-Full-Lease-Agreement.pdf',pdfConfig,message)));
  email.addEventListener('click',()=>run('email'));
  save.addEventListener('click',async()=>{
    if(busy||permissionBusy||!ready)return;
    permissionBusy=true;buttons();
    try{
      // Renew write access from the actual Save click, before asynchronous PDF revalidation.
      if(window.AITDirectories.supported()&&navigator.locks){const assigned=await window.AITDirectories.get(scope);if(!assigned)throw new Error('No authorised report folder. Use Folders or Download PDF.');if(!await window.AITDirectories.permission(assigned.handle))throw new Error('Write access was not granted. No report was saved.');}
      permissionBusy=false;
      await run('save',async artifact=>{
        if(!window.AITDirectories.supported()||!navigator.locks){const name=await window.AITDirectories.download(scope,'full_lease',artifact.fileUrl);message('Download requested: '+name+'. No registered-folder save was confirmed.');return;}
        const name=await window.AITDirectories.save(scope,'full_lease',artifact.fileUrl);message('Saved '+name+' to the registered report folder.');
      });
    }catch(error){message(error.message||'Saving was not confirmed. No earlier document was changed.');}finally{permissionBusy=false;buttons();}
  });
  buttons();if(root.dataset.previewRequested==='1'&&root.dataset.draft)run('preview',preview);
}
