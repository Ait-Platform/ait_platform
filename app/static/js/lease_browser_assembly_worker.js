/* A4 pagination v3: preserve existing pages; use verified clear original margins. */
'use strict';
const ORDER=['cover','certificate','core','special_conditions','signature'];
function visibleBox(page){
  const media=page.getMediaBox(),crop=page.getCropBox();
  const x=Math.max(media.x,crop.x),y=Math.max(media.y,crop.y);
  const right=Math.min(media.x+media.width,crop.x+crop.width),top=Math.min(media.y+media.height,crop.y+crop.height);
  if(![x,y,right,top].every(Number.isFinite)||right<=x||top<=y)throw new Error('A source PDF has unsupported page bounds. No content was cropped.');
  return {x,y,width:right-x,height:top-y,media};
}
function inversePoint(transform,x,y){
  const [a,b,c,d,e,f]=transform,det=a*d-b*c;
  if(!Number.isFinite(det)||Math.abs(det)<1e-12)throw new Error('Unsupported source page transform.');
  return {x:(d*(x-e)-c*(y-f))/det,y:(-b*(x-e)+a*(y-f))/det};
}
function rawRectangle(transform,box){
  const points=[[box.x,box.y],[box.x+box.width,box.y],[box.x,box.y+box.height],[box.x+box.width,box.y+box.height]].map(([x,y])=>inversePoint(transform,x,y));
  const x=Math.min(...points.map(point=>point.x)),y=Math.min(...points.map(point=>point.y));
  return {x,y,width:Math.max(...points.map(point=>point.x))-x,height:Math.max(...points.map(point=>point.y))-y};
}
function numberPage(page,font,index,total,presentation,baseline,component){
  const {PDFName,PDFNumber,degrees,rgb}=PDFLib;
  const original=visibleBox(page),rotation=((page.getRotation().angle%360)+360)%360;
  if(![0,90,180,270].includes(rotation))throw new Error('A source page has an unsupported rotation.');
  const unit=page.node.lookupMaybe(PDFName.of('UserUnit'),PDFNumber)?.asNumber()??1;
  if(!Number.isFinite(unit)||unit<=0||!presentation||!Array.isArray(presentation.transform)||presentation.transform.length!==6||!presentation.transform.every(Number.isFinite)||!presentation.available.includes(baseline))throw new Error('The safe A4 footer position could not be verified.');
  const dimensions=[original.width*unit,original.height*unit].sort((a,b)=>a-b),media=[original.media.width*unit,original.media.height*unit].sort((a,b)=>a-b);
  if([dimensions,media].some(size=>Math.abs(size[0]-595.28)>1||Math.abs(size[1]-841.89)>1))throw new Error('Source pages must be standard A4. No content was resized.');
  const width=(rotation===90||rotation===270?original.height:original.width)*unit,height=(rotation===90||rotation===270?original.width:original.height)*unit;
  if(Math.abs(width-presentation.width)>0.1||Math.abs(height-presentation.height)>0.1)throw new Error('The source page geometry changed during preparation.');
  if(component==='core'&&presentation.masks.length!==1)throw new Error('The original Core footer counter has not been verified.');
  if(component!=='core'&&presentation.masks.length)throw new Error('Only original Core pagination can be suppressed.');
  for(const box of presentation.masks){
    if(![box.x,box.y,box.width,box.height].every(Number.isFinite)||box.y<height-62||box.width<=0||box.height<=0||box.x<0||box.x+box.width>width||box.y+box.height>height)throw new Error('The Core footer region is invalid.');
    // Presentation-only suppression of the isolated administrative counter, never legal wording.
    page.drawRectangle({...rawRectangle(presentation.transform,box),color:rgb(1,1,1),borderWidth:0});
  }
  const label='Page '+index+' of '+total,size=8/unit,textWidth=font.widthOfTextAtSize(label,size)*unit;
  if(textWidth>96)throw new Error('The global page counter exceeds its verified clear region.');
  const position=inversePoint(presentation.transform,(width-textWidth)/2,height-baseline);
  page.drawText(label,{...position,size,font,rotate:degrees(rotation),color:rgb(0.2,0.2,0.2)});
  // No MediaBox/CropBox changes, source-content translation, scaling or added footer band.
}
self.onunhandledrejection=event=>{event.preventDefault();self.postMessage({error:'Browser assembly could not be completed. Existing PDFs are unchanged.'});};
self.onmessage=async event=>{
  try{
    const {parts,libraryUrl,presentation,policy}=event.data,library=new URL(libraryUrl,self.location.origin);
    if(library.origin!==self.location.origin)throw new Error('Invalid PDF library origin.');
    if(policy!=='pdf-lib-1.17.1-a4-pagination-v3'||![24,30,36,18].includes(presentation?.baseline))throw new Error('The pagination policy changed. Reopen Output.');
    importScripts(library.href);
    if(!Array.isArray(parts)||JSON.stringify(parts.map(part=>part.component))!==JSON.stringify(ORDER))throw new Error('The full lease requires all five components in the approved order.');
    const {PDFDocument,StandardFonts,PDFName,PDFDict}=PDFLib;
    const output=await PDFDocument.create({updateMetadata:false}),sections=[],pagePresentations=[];let expected=0;
    for(const part of parts){
      self.postMessage({progress:'Adding '+part.label+'…',percent:70+sections.length*3});
      let source=await PDFDocument.load(part.bytes,{updateMetadata:false});
      const count=source.getPageCount();if(!count||expected+count>1000)throw new Error('The source PDF page count is unsupported. No partial lease was produced.');
      const form=source.catalog.lookupMaybe(PDFName.of('AcroForm'),PDFDict);
      if(form&&source.getForm().getFields().length)throw new Error(part.label+' contains interactive or signed PDF fields. Its original remains unchanged; review is required before assembly.');
      if(source.catalog.has(PDFName.of('Perms')))throw new Error(part.label+' has protected signing metadata. Its original remains unchanged.');
      const template=part.footerMode==='template'&&part.component!=='core'&&part.footerProof?.kind==='stage1-template'&&part.footerProof.policy===policy;
      if(!template&&(!Array.isArray(part.presentation)||part.presentation.length!==count))throw new Error('Verified source footer positions are incomplete.');
      const start=output.getPageCount()+1,pages=await output.copyPages(source,source.getPageIndices());
      for(const [index,page] of pages.entries()){
        let proof=part.presentation?.[index];
        if(template){
          const box=visibleBox(page),unit=page.node.lookupMaybe(PDFName.of('UserUnit'),PDFLib.PDFNumber)?.asNumber()??1;
          if(page.getRotation().angle!==0||unit!==1||Math.abs(box.x)>0.01||Math.abs(box.y)>0.01)throw new Error('The generated component differs from the verified Stage 1 template geometry.');
          proof={width:box.width,height:box.height,transform:[1,0,0,-1,-box.x,box.y+box.height],masks:[],available:[24,30,36,18]};
        }
        output.addPage(page);pagePresentations.push({component:part.component,page:proof});
      }
      expected+=count;sections.push({component:part.component,start,end:output.getPageCount(),sha256:part.sha256});
      source=null;part.bytes=null;await new Promise(resolve=>setTimeout(resolve,0));
    }
    if(output.getPageCount()!==expected)throw new Error('The complete page sequence could not be verified.');
    self.postMessage({progress:'Applying continuous page numbering…',percent:87});
    const font=await output.embedFont(StandardFonts.Helvetica);
    output.getPages().forEach((page,index)=>numberPage(page,font,index+1,expected,pagePresentations[index].page,presentation.baseline,pagePresentations[index].component));
    output.setTitle('Full Lease Agreement');output.setCreator('AIT browser lease assembly');
    output.setCreationDate(new Date(0));output.setModificationDate(new Date(0));
    self.postMessage({progress:'Finishing the Full Lease Agreement…',percent:92});
    const bytes=await output.save({useObjectStreams:true,addDefaultPage:false});
    const checked=await PDFDocument.load(bytes,{updateMetadata:false});
    if(checked.getPageCount()!==expected)throw new Error('The saved lease page count could not be verified.');
    self.postMessage({bytes:bytes.buffer,pages:expected,sections},[bytes.buffer]);
  }catch(error){self.postMessage({error:error.message||'The Full Lease could not be assembled.'});}
};
