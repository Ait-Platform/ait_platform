/* Shared BOQ foreground processing. Background calculation previews stay editable. */
(()=>{
 let active=null,dialog=null;
 function create(){if(dialog)return;dialog=document.createElement('dialog');dialog.setAttribute('aria-label','Please Wait');dialog.innerHTML='<style>#boq-processing{border:1px solid #cbd5e1;border-radius:12px;padding:2rem;color:#0f172a;text-align:center}#boq-processing::backdrop{background:rgba(15,23,42,.35)}.boq-spinner{display:block;width:2rem;height:2rem;margin:0 auto 1rem;border:4px solid #cbd5e1;border-top-color:#166534;border-radius:50%;animation:boq-spin .8s linear infinite}@keyframes boq-spin{to{transform:rotate(360deg)}}</style><span class="boq-spinner" aria-hidden="true"></span><strong>Please Wait</strong><p role="status" aria-live="polite"></p>';dialog.id='boq-processing';dialog.addEventListener('cancel',event=>event.preventDefault());document.body.append(dialog);}
 function begin(label){if(active)return null;create();active={};dialog.querySelector('[role=status]').textContent=label||'Processing';dialog.showModal();return active;}
 function end(token){if(!token||token!==active)return;active=null;dialog.close();}
 function notice(message,failed){let el=document.getElementById('boq-processing-result');if(!el){el=document.createElement('p');el.id='boq-processing-result';el.setAttribute('role','status');document.querySelector('main')?.prepend(el);}el.textContent=message;el.style.color=failed?'#991b1b':'#166534';el.style.fontWeight='600';}
 window.BOQProcessing={begin,end};
 const originalFetch=window.fetch.bind(window);
 window.fetch=async function(input,options){const url=new URL(typeof input==='string'||input instanceof URL?String(input):input.url,location.href),method=(options?.method||input.method||'GET').toUpperCase();let body=options?.body,preview=false;try{preview=typeof body==='string'&&JSON.parse(body).preview===true;}catch(_){}if(url.origin!==location.origin||!url.pathname.includes('/project-boq')||method!=='POST'||preview||active)return originalFetch(input,options);const token=begin('Saving\u2026 Please wait.');try{return await originalFetch(input,options);}finally{end(token);}};

 window.addEventListener('pageshow',()=>end(active));
 // Native submissions navigate to the server's success or actual validation response.
 document.addEventListener('submit',event=>{if(event.defaultPrevented)return;if(active){event.preventDefault();return;}begin(event.target.method.toLowerCase()==='post'?'Saving\u2026 Please wait.':'Retrieving report');});
 document.addEventListener('click',async event=>{
 const link=event.target.closest('a[href]');if(!link||event.defaultPrevented||event.button!==0||event.ctrlKey||event.metaKey||event.shiftKey||event.altKey)return;
 const url=new URL(link.href,location.href);if(url.origin!==location.origin||!url.pathname.includes('/project-boq'))return;
 const pdf=/\/output\/pdf\b/.test(url.pathname)||link.textContent.trim()==='Download PDF';
 const preview=/\/output\/preview\b/.test(url.pathname)||link.textContent.trim()==='Preview'&&url.pathname.includes('output');
 if(!pdf&&!preview)return;
 if(active){event.preventDefault();return;}
 if(!pdf){if(!link.target||link.target==='_self')begin('Generating report');return;}
 event.preventDefault();const token=begin('Generating report');
 try{const response=await fetch(url,{credentials:'same-origin'});if(!response.ok||!response.headers.get('content-type')?.includes('application/pdf')){const type=response.headers.get('content-type')||'';let message='Report generation failed (HTTP '+response.status+').';if(type.includes('application/json')){const result=await response.json();message=result.error||message;}else{const page=new DOMParser().parseFromString(await response.text(),'text/html');const error=page.querySelector('[role=alert],.alert-danger,.text-red-700,.text-rose-700');if(error?.textContent.trim())message=error.textContent.trim();}throw Error(message);}
 const blob=await response.blob(),objectURL=URL.createObjectURL(blob),download=document.createElement('a');download.href=objectURL;const disposition=response.headers.get('content-disposition')||'';download.download=disposition.match(/filename="([^"]+)"/)?.[1]||'BOQ.pdf';document.body.append(download);download.click();download.remove();setTimeout(()=>URL.revokeObjectURL(objectURL),60000);notice('Report ready. Download started.',false);
 }catch(error){notice(error.message,true);}finally{end(token);}
 });
})();
