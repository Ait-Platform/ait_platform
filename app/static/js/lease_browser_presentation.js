/* Browser-only presentation analysis. Output remains vector PDF; source bytes never change. */
const A4=[595.28,841.89], BASELINES=[24,30,36,18], SCALE=2;
const overlap=(a,b)=>a.x<b.x+b.width&&a.x+a.width>b.x&&a.y<b.y+b.height&&a.y+a.height>b.y;
const inside=(x,y,box)=>x>=box.x&&x<=box.x+box.width&&y>=box.y&&y<=box.y+box.height;
function textBox(item,styles,viewport,library){
  const t=library.Util.transform(viewport.transform,item.transform),height=Math.hypot(t[2],t[3]);
  const originalScale=Math.hypot(item.transform[0],item.transform[1]);
  if(!height||!originalScale)return null;
  const angle=Math.atan2(t[1],t[0]);
  const width=item.width*Math.hypot(t[0],t[1])/originalScale,style=styles[item.fontName]||{};
  const ascent=typeof style.ascent==='number'?style.ascent:0.9,descent=typeof style.descent==='number'?style.descent:-0.25;
  const direction=[Math.cos(angle),Math.sin(angle)],up=[t[2]/height,t[3]/height],points=[];
  for(const along of [0,width])for(const vertical of [descent*height,ascent*height])points.push([t[4]+direction[0]*along+up[0]*vertical,t[5]+direction[1]*along+up[1]*vertical]);
  const x=Math.min(...points.map(point=>point[0])),y=Math.min(...points.map(point=>point[1]));
  return {x,y,width:Math.max(...points.map(point=>point[0]))-x,height:Math.max(...points.map(point=>point[1]))-y,baseline:t[5],str:item.str,horizontal:Math.abs(angle)<0.02};
}
async function corePagination(page,viewport,library,index,count){
  const text=await page.getTextContent(),items=text.items.filter(item=>typeof item.str==='string'&&item.str.trim()).map(item=>textBox(item,text.styles,viewport,library)).filter(Boolean);
  const footer=items.filter(item=>item.horizontal&&item.y>viewport.height-60&&item.y+item.height<viewport.height-2).sort((a,b)=>a.baseline-b.baseline||a.x-b.x),lines=[];
  for(const item of footer){
    let line=lines.find(line=>Math.abs(line.baseline-item.baseline)<1.5&&item.x-(line.x+line.width)<18&&item.x>=line.x-1);
    if(!line){line={...item,items:[]};lines.push(line);}else{const right=Math.max(line.x+line.width,item.x+item.width),bottom=Math.max(line.y+line.height,item.y+item.height);line.y=Math.min(line.y,item.y);line.width=right-line.x;line.height=bottom-line.y;}
    line.items.push(item);
  }
  const masks=[];
  for(const line of lines){
    const value=line.items.map(item=>item.str).join(' ').replace(/\s+/g,' ').trim();
    const match=/^(?:Final\s+review\s*\|\s*)?Page\s+(\d+)(?:\s*(?:of|\/)\s*(\d+))?$/i.exec(value);
    if(!match||Number(match[1])!==index||(match[2]&&Number(match[2])!==count))continue;
    const box={x:line.x-1.25,y:line.y-1.25,width:line.width+2.5,height:line.height+2.5};
    if(box.x<0||box.y<0||box.x+box.width>viewport.width||box.y+box.height>viewport.height)throw new Error('A Core footer cannot be safely isolated.');
    if(items.some(item=>!line.items.includes(item)&&overlap(box,item)))throw new Error('Core pagination overlaps other wording. No legal content was covered.');
    masks.push(box);
  }
  if(masks.length>1)throw new Error('Core footer pagination is ambiguous. The original PDF is unchanged.');
  return masks;
}
async function pixels(page,region,signal){
  if(signal.aborted)throw new Error('PDF preparation cancelled.');
  const canvas=document.createElement('canvas');canvas.width=Math.ceil(region.width*SCALE);canvas.height=Math.ceil(region.height*SCALE);
  const context=canvas.getContext('2d',{willReadFrequently:true});
  const render=page.render({canvasContext:context,viewport:page.getViewport({scale:SCALE}),transform:[1,0,0,1,-region.x*SCALE,-region.y*SCALE],background:'rgb(255,255,255)'});
  const cancel=()=>render.cancel();signal.addEventListener('abort',cancel,{once:true});
  try{await render.promise;return {image:context.getImageData(0,0,canvas.width,canvas.height),region};}
  finally{signal.removeEventListener('abort',cancel);canvas.width=canvas.height=0;}
}
function clear(probe,allowed=[],borderOnly=false){
  const {image,region}=probe;
  for(let y=0;y<image.height;y++)for(let x=0;x<image.width;x++){
    const px=region.x+(x+0.5)/SCALE,py=region.y+(y+0.5)/SCALE;
    if(allowed.some(box=>inside(px,py,box)))continue;
    if(borderOnly&&x>1&&y>1&&x<image.width-2&&y<image.height-2)continue;
    const offset=(y*image.width+x)*4;
    if(Math.min(image.data[offset],image.data[offset+1],image.data[offset+2])<245)return false;
  }
  return true;
}
export async function analyzePresentation(parts,config,{signal,progress}){
  const library=await import(config.runtime);library.GlobalWorkerOptions.workerSrc=config.worker;
  const all=[];let visited=0;
  for(const part of parts){
    const task=library.getDocument({data:new Uint8Array(part.bytes.slice(0)),isEvalSupported:false,cMapUrl:config.assets+'cmaps/',cMapPacked:true,standardFontDataUrl:config.assets+'standard_fonts/',wasmUrl:config.assets+'wasm/'});
    const cancel=()=>task.destroy().catch(()=>{});signal.addEventListener('abort',cancel,{once:true});
    try{
      const pdf=await task.promise;part.presentation=[];
      for(let number=1;number<=pdf.numPages;number++){
        if(signal.aborted)throw new Error('PDF preparation cancelled.');
        progress('Checking existing page margins…',45+Math.min(24,visited*0.7));
        const page=await pdf.getPage(number),viewport=page.getViewport({scale:1});
        const sorted=[viewport.width,viewport.height].sort((a,b)=>a-b);
        if(Math.abs(sorted[0]-A4[0])>1||Math.abs(sorted[1]-A4[1])>1)throw new Error(part.label+' contains a non-A4 page. No content was resized or cropped.');
        const masks=part.component==='core'?await corePagination(page,viewport,library,number,pdf.numPages):[];
        if(part.component==='core'&&masks.length!==1)throw new Error('The original Core counter on page '+number+' could not be isolated safely. Its source and legal content are unchanged.');
        for(const box of masks)if(!clear(await pixels(page,box,signal),[],true))throw new Error('A Core footer contains intersecting graphics. Its content was preserved for review.');
        const available=[];
        for(const baseline of BASELINES){
          const region={x:viewport.width/2-50,y:viewport.height-baseline-10,width:100,height:14};
          if(clear(await pixels(page,region,signal),masks))available.push(baseline);
        }
        const entry={width:viewport.width,height:viewport.height,transform:Array.from(viewport.transform),masks,available};
        part.presentation.push(entry);all.push(entry);visited++;page.cleanup();
      }
    }finally{signal.removeEventListener('abort',cancel);await task.destroy();}
  }
  const baseline=BASELINES.find(value=>all.every(page=>page.available.includes(value)));
  if(baseline===undefined)throw new Error('No common clear A4 bottom margin is available for page numbering. No content was obscured.');
  return {baseline};
}
