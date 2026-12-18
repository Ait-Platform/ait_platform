/* Immediate presentation of the existing structural formulas. Save is authoritative. */
(()=>{
 const metrics=['concrete','steel','formwork','mesh','excavation','demolition','removal'];
 const n=v=>{if(v==null||String(v).trim()==='')return null;const x=Number(String(v).replace(',','.'));if(!Number.isFinite(x)||x<0)throw Error('Use finite non-negative measurements.');return x;};
 const mul=(...v)=>v.some(x=>x==null)?null:v.reduce((a,b)=>a*b,1),add=(a,b)=>a==null||b==null?null:a+b;
 function element(e,k){let q=Object.fromEntries(metrics.map(m=>[m,0]));const status=({retained:'existing',altered:'alteration'})[e.work_status]||e.work_status||'new';
 if(['existing','removed'].includes(status))return q;
 if(['alteration','demolition'].includes(status)){const fields=status==='alteration'?{concrete:'alteration_concrete_m3',steel:'alteration_steel_kg',formwork:'alteration_formwork_m2',mesh:'alteration_mesh_m2',excavation:'alteration_excavation_m3'}:{demolition:'demolition_quantity_m3',removal:'removal_quantity_m3'};const supplied=Object.values(fields).some(f=>n(e[f])!=null);for(const [m,f]of Object.entries(fields))q[m]=n(e[f])??(supplied?0:null);return q;}
 if(k==='stairs'&&e.staircase)return stairs(e);
 let l=n(e.length_mm),w=n(e.width_mm),h=n(e.height_mm),t=n(e.thickness_mm),area=n(e.area_m2),depth=n(e.depth_mm);const shape=e.shape||'rectangle';
 const plan=()=>shape==='circle'?mul(Math.PI/4,l,l,1e-6):mul(l,w,shape==='triangle'?0.5:1,1e-6),perimeter=()=>shape==='circle'?mul(Math.PI,l):l==null||w==null?null:shape==='triangle'?l+w+Math.hypot(l,w):2*(l+w);
 if(['piles','auger_piles'].includes(k))q.concrete=mul(Math.PI/4,n(e.diameter_mm),n(e.diameter_mm),n(e.depth_mm),1e-9);
 else if(k==='beams'){h=['net','overall_no_slab'].includes(e.beam_depth_basis)?depth:e.beam_depth_basis==='overall_with_slab'&&depth!=null&&n(e.slab_thickness_mm)!=null?Math.max(0,depth-n(e.slab_thickness_mm)):null;q.concrete=mul(l,w,h,1e-9);}
 else if(['ground_slab','suspended_slab'].includes(k)){const opening=n(e.linked_opening_area_m2)||0;if(area!=null){if(opening>area)throw Error('Stairwell openings exceed the selected slab area.');area-=opening;}q.concrete=mul(area,t,.001);}
 else if(['columns','foundation_columns','retaining_walls'].includes(k))q.concrete=mul(plan(),h,.001);
 else if(k==='stairs'){const steps=n(e.steps);q.concrete=add(mul(l,w,t,1e-9),steps===0?0:mul(n(e.step_going_mm),n(e.step_rise_mm),w,steps,.5e-9));}
 else q.concrete=mul(plan(),t,.001);
 if(k==='strip'&&e.legacy_transition){const a=n(e.depth_start_mm),b=n(e.depth_end_mm);q.concrete=add(q.concrete,a==null||b==null||t==null?null:a===b?0:mul(Math.abs(a-b)+2*t,w,t,1e-9));}
 let form=e.formwork_mode||({columns:'column',foundation_columns:'column',beams:'beam',suspended_slab:'soffit_edges',footings:'edges',strip:'strip',cantilevers:'cantilever_beam',ground_slab:'none',piles:'none',auger_piles:'none',retaining_walls:'wall',stairs:'stairs'})[k]||'';
 if(form==='auto')form=({columns:'column',foundation_columns:'column',beams:'beam',suspended_slab:'soffit_edges',footings:'edges',strip:'strip',cantilevers:'cantilever_beam'})[k]||form;
 if(form==='none')q.formwork=0;
 else if(form==='column')q.formwork=mul(perimeter(),h,1e-6);
 else if(form==='beam')q.formwork=l==null||w==null||h==null?null:l*(w+2*h)/1e6;
 else if(form==='cantilever_beam'){const d=k==='beams'?h:depth??t,ends=n(e.exposed_ends)??1;if(!Number.isInteger(ends)||ends>2)throw Error('Use zero, one or two exposed ends.');q.formwork=l==null||w==null||d==null?null:(l*(2*d+w)+ends*w*d)/1e6;}
 else if(form==='strip'){const sides=n(e.shuttered_sides)??n(e.formed_faces)??2;if(!Number.isInteger(sides)||sides>2)throw Error('Use zero, one or two shuttered sides.');q.formwork=sides===0?0:mul(l,t,sides,1e-6);}
 else if(form==='soffit_edges'){const soffit=area??plan(),edge=n(e.exposed_edge_length_mm)??(n(e.source_perimeter_mm)==null?perimeter():n(e.source_perimeter_mm)+(n(e.linked_opening_edge_mm)||0));q.formwork=soffit==null?null:soffit+(edge!=null&&t!=null?edge*t/1e6:0);}
 else if(form==='soffit')q.formwork=area??plan();
 else if(form==='edges')q.formwork=mul(perimeter(),t,1e-6);
 else if(form==='wall')q.formwork=mul(l,h,n(e.formed_faces),1e-6);
 else if(form==='stairs')q.formwork=l==null||w==null||n(e.steps)==null?null:l*w/1e6+(n(e.steps)?mul(n(e.steps),n(e.step_rise_mm),w,1e-6):0);
 else q.formwork=null;
 if(n(e.formwork_m2)!=null&&form!=='none')q.formwork=n(e.formwork_m2);
 q.mesh=e.mesh_enabled?mul(n(e.mesh_area_m2)??area??plan(),1+(n(e.mesh_overlap_percent)||0)/100):0;
 q.excavation=e.excavation_enabled?['piles','auger_piles'].includes(k)?q.concrete:mul(n(e.excavation_length_mm)??(k==='strip'?l:null),n(e.excavation_width_mm),n(e.excavation_depth_mm),1e-9):0;
 for(const [m,f]of [['concrete','concrete_deduction_m3'],['formwork','formwork_deduction_m2'],['mesh','mesh_deduction_m2'],['excavation','excavation_deduction_m3']]){const d=m==='formwork'&&form==='none'?0:n(e[f])||0;if(q[m]!=null){if(d>q[m])throw Error(m+' deduction exceeds its gross quantity.');q[m]-=d;}}
 q.steel=n(e.specified_steel_kg)??mul(q.concrete,n(e.reinforcement_kg_m3));return q;
 }
 function stairs(e){const d=e.staircase,H=n(d.height_override_mm)||n(d.floor_height_mm),count=n(d.intermediate_landings),tread=n(d.tread_depth_mm),preferred=n(d.preferred_riser_mm),width=n(d.width_mm),waist=n(d.waist_thickness_mm);let q=Object.fromEntries(metrics.map(m=>[m,0]));if([H,count,tread,preferred,width,waist].some(v=>v==null))return {...q,concrete:null,steel:null,formwork:null};if(!Number.isInteger(count)||count>20||Math.min(H,tread,preferred,width,waist)<=0)throw Error('Enter valid staircase dimensions and a whole landing count.');const flights=count+1,risers=Math.max(2,Math.ceil(H/flights/preferred)),levels=[0],arrangement={flights:[],landings:[]};
 function sum(v){for(const m of metrics)q[m]=add(q[m],v[m]);}
 for(let i=0;i<count;i++){const x=d.landings?.[i]||{},height=n(x.height_mm)??H*(i+1)/flights;if(height<=levels[i]||height>=H)throw Error('Landing heights must increase between slab levels.');levels.push(height);sum(element({...x,steps:0,reinforcement_kg_m3:d.reinforcement_kg_m3,formwork_mode:'soffit_edges'},'stairs'));arrangement.landings.push({reference:'L'+String(i+1).padStart(2,'0'),height_mm:String(height),...x});}levels.push(H);
 for(let i=0;i<flights;i++){const x=d.flights?.[i]||{},rise=levels[i+1]-levels[i],r=n(x.risers)??risers;if(!Number.isInteger(r)||r<2||r>10000)throw Error('Each flight needs 2 to 10000 risers.');const rh=rise/r,steps=r-1,fw=n(x.width_mm)??width,ft=n(x.waist_thickness_mm)??waist,run=n(x.run_mm)??steps*(n(x.tread_depth_mm)??tread),going=run/steps,slope=n(x.sloping_length_mm)??Math.hypot(rise,run);if(slope<rise)throw Error('Sloping length cannot be less than flight height.');sum(element({length_mm:slope,width_mm:fw,thickness_mm:ft,steps,step_rise_mm:rh,step_going_mm:going,reinforcement_kg_m3:d.reinforcement_kg_m3,formwork_mode:'manual',formwork_m2:(slope*fw+r*rh*fw)/1e6,formwork_deduction_m2:x.formwork_deduction_m2},'stairs'));arrangement.flights.push({reference:'F'+String(i+1).padStart(2,'0'),risers:String(r),riser_mm:String(rh),treads:String(steps),run_mm:String(run),sloping_length_mm:String(slope),width_mm:String(fw),waist_thickness_mm:String(ft)});}
 if(n(d.formwork_m2)!=null)q.formwork=n(d.formwork_m2);for(const m of ['concrete','formwork'])if(q[m]!=null){q[m]-=n(d[m+'_deduction_'+(m==='concrete'?'m3':'m2')])||0;if(q[m]<0)throw Error('Staircase deduction exceeds its quantity.');}q.steel=n(d.specified_steel_kg)??mul(q.concrete,n(d.reinforcement_kg_m3));arrangement.flight_count=flights;arrangement.riser_count=arrangement.flights.reduce((s,f)=>s+Number(f.risers),0);arrangement.tread_count=arrangement.riser_count-flights;arrangement.floor_height_mm=String(H);arrangement.uniform_riser_mm=String(H/arrangement.riser_count);window.BOQStaircaseRows?.update(e.key,arrangement);return q;
 }
 function calculate(model,capture){const total=Object.fromEntries(metrics.map(m=>[m,0])),known=new Map(model.rows.map(e=>[e.key,e])),complete=Object.fromEntries(metrics.map(m=>[m,0])),missing=new Set();for(const [key,patch]of Object.entries(capture.rows)){const e={...model.defaults,...known.get(key),...patch,key},count=n(e.schedule_quantity)??1;if(!Number.isInteger(count)||count<1||count>1000)throw Error('Quantity must be a whole number from 1 to 1000.');const q=element(e,model.kind),sign=['deduct','overlap'].includes(e.operation)?-1:1;for(const m of metrics){if(q[m]==null)missing.add(m);else{total[m]+=q[m]*count*sign;complete[m]++;}}}
 if(model.specified_steel?.length&&!Object.values(capture.rows).some(e=>!['new',undefined].includes(e.work_status))){const entries=Object.entries(capture.rows).map(([key,e])=>({...known.get(key),...e}));const active=entries.filter(e=>!['existing','retained','removed'].includes(e.work_status));total.steel=!active.length?0:active.length!==entries.length||active.some(e=>e.source!=='foundation')?null:model.specified_steel.every(v=>n(v)!=null)?model.specified_steel.reduce((s,v)=>s+n(v),0):null;}
 for(const m of missing)if(!complete[m])total[m]=null;Object.defineProperty(total,'partial',{value:missing.size>0});for(const [m,v]of Object.entries(total))if(v!=null&&v<0)throw Error(m+' deductions exceed the schedule quantity.');return total;}
 window.BOQLocalQuantities={calculate};
})();
