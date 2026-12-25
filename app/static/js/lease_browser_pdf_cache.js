/* Same scoped, bounded Blob store used by verified Stage 1. No document uploads. */
export const checksum=async bytes=>[...new Uint8Array(await crypto.subtle.digest('SHA-256',bytes))].map(value=>value.toString(16).padStart(2,'0')).join('');
export const cacheKey=(scope,component,fingerprint)=>JSON.stringify([scope.user,scope.property,scope.draft,component,fingerprint]);
function database(){return new Promise((resolve,reject)=>{
  const request=indexedDB.open('ait-lease-component-pdfs',1);let expired=false;
  const timer=setTimeout(()=>{expired=true;reject(new Error('Browser cache unavailable'));},2500);
  request.onupgradeneeded=()=>request.result.createObjectStore('pdfs',{keyPath:'key'});
  request.onsuccess=()=>{clearTimeout(timer);const db=request.result;if(expired){db.close();return;}db.onversionchange=()=>db.close();resolve(db);};
  request.onerror=()=>{clearTimeout(timer);reject(request.error);};request.onblocked=()=>{expired=true;clearTimeout(timer);reject(new Error('Browser cache unavailable'));};
});}
export async function cached(key){
  try{const db=await database();return await new Promise((resolve,reject)=>{
    const transaction=db.transaction('pdfs','readonly'),request=transaction.objectStore('pdfs').get(key);let result;
    request.onsuccess=()=>{result=request.result;};transaction.oncomplete=()=>{db.close();resolve(result);};transaction.onerror=()=>{db.close();reject(transaction.error);};
  });}catch(_){return null;}
}
export async function retain(entry){
  try{const db=await database();await new Promise((resolve,reject)=>{
    const transaction=db.transaction('pdfs','readwrite'),store=transaction.objectStore('pdfs'),all=store.getAll();
    all.onsuccess=()=>{
      const rows=all.result.filter(row=>row.key!==entry.key).sort((a,b)=>a.created-b.created);
      let size=rows.reduce((sum,row)=>sum+(row.blob?.size||0),0)+entry.blob.size;
      while(rows.length&&(size>64*1024*1024||rows.length>=40)){const oldest=rows.shift();size-=oldest.blob?.size||0;store.delete(oldest.key);}
      store.put(entry);
    };
    transaction.oncomplete=()=>{db.close();resolve();};transaction.onerror=transaction.onabort=()=>{db.close();reject(transaction.error);};
  });return true;}catch(_){return false;}
}
export async function verifiedCache(key,sourceHash=null){
  const entry=await cached(key);if(!entry?.blob)return null;
  const bytes=await entry.blob.arrayBuffer();if(bytes.byteLength<5||bytes.byteLength>64*1024*1024)return null;
  const digest=await checksum(bytes);
  if(digest!==entry.sha256||(sourceHash&&digest!==sourceHash)||new TextDecoder().decode(new Uint8Array(bytes,0,5))!=='%PDF-')return null;
  return {...entry,bytes};
}
