/* Shared BOQ foreground processing. Background calculation previews stay editable. */
(()=>{
 let active=null;
 function begin(label){if(active)return null;const key=/saving/i.test(label)?'saving':/retrieving/i.test(label)?'retrieving':/calculating/i.test(label)?'calculating':label;active=window.AITProcessing.begin(key);return active;}
 function end(token){if(!token||token!==active)return;window.AITProcessing.end(token);active=null;}
 function notice(message,failed){let el=document.getElementById('boq-processing-result');if(!el){el=document.createElement('p');el.id='boq-processing-result';el.setAttribute('role','status');document.querySelector('main')?.prepend(el);}el.textContent=message;el.style.color=failed?'#991b1b':'#166534';el.style.fontWeight='600';}
 window.BOQProcessing={begin,end};
 // No fetch interception: read-only previews and input events never open a modal.
 window.addEventListener('pageshow',()=>end(active));
 // Enter in a capture input must not turn typing into a native Save.
 document.addEventListener('keydown',event=>{const form=event.target.form;if(event.key==='Enter'&&event.target.matches('input')&&form?.method.toLowerCase()==='post')event.preventDefault();});
 // Native submissions navigate to the server's success or actual validation response.
 document.addEventListener('submit',event=>{if(event.defaultPrevented)return;if(active){event.preventDefault();return;}begin(event.target.method.toLowerCase()==='post'?'saving':'report');});
 document.addEventListener('click',async event=>{
 const link=event.target.closest('a[href]');if(!link||event.defaultPrevented||event.button!==0||event.ctrlKey||event.metaKey||event.shiftKey||event.altKey)return;
 const url=new URL(link.href,location.href);if(url.origin!==location.origin||!url.pathname.includes('/project-boq'))return;
 const pdf=/\/output\/pdf\b/.test(url.pathname)||link.textContent.trim()==='Download PDF';
 const preview=/\/output\/preview\b/.test(url.pathname)||link.textContent.trim()==='Preview'&&url.pathname.includes('output');
 if(!pdf&&!preview)return;
 if(active){event.preventDefault();return;}
 if(!pdf){if(!link.target||link.target==='_self')begin('report');return;}
 event.preventDefault();const token=begin('pdf');
 try{const response=await fetch(url,{credentials:'same-origin'});if(!response.ok||!response.headers.get('content-type')?.includes('application/pdf')){const type=response.headers.get('content-type')||'';let message='Report generation failed (HTTP '+response.status+').';if(type.includes('application/json')){const result=await response.json();message=result.error||message;}else{const page=new DOMParser().parseFromString(await response.text(),'text/html');const error=page.querySelector('[role=alert],.alert-danger,.text-red-700,.text-rose-700');if(error?.textContent.trim())message=error.textContent.trim();}throw Error(message);}
 const blob=await response.blob(),objectURL=URL.createObjectURL(blob),download=document.createElement('a');download.href=objectURL;const disposition=response.headers.get('content-disposition')||'';download.download=disposition.match(/filename="([^"]+)"/)?.[1]||'BOQ.pdf';document.body.append(download);download.click();download.remove();setTimeout(()=>URL.revokeObjectURL(objectURL),60000);notice('Report ready. Download started.',false);
 }catch(error){notice(error.message,true);}finally{end(token);}
 });
})();
