"""Scoped approved-certificate preview integration. Imported by lease_preview routes."""
from copy import deepcopy
from io import BytesIO
from flask import abort,request,url_for,current_app,send_file,redirect,flash,jsonify,session
from datetime import datetime,timezone
import uuid,re
from flask_login import current_user
from . import lease_certificate_form as form
from . import lease_supplementary_conditions as supplementary
from app.extensions import db
from sqlalchemy.exc import IntegrityError
from app.program_billing import lease_snapshot as snapshot,lease_certificate as certificate


COMPONENT_LIMITATION=('Separate approved Core Terms and Signing components are not available. '
    'The complete R01 reference has not been substituted for them. Special Conditions and Signing remain separate; '
    'complete assembly is pending those approved components.')


def context(property_id,allow_blank=True,pdf=False):
    prop=snapshot.authorised_property(property_id,request.method=='POST')
    draft=None
    if request.values.get('draft_id'):
        snapshot.require_particulars_schema()
        draft=snapshot.draft_row(property_id,request.values['draft_id'],request.method=='POST',pdf=pdf)
    elif request.method=='GET' and request.args.get('blank')!='1' and str(property_id)=='26':
        from .almond_context import preferred_draft_id
        preferred=preferred_draft_id(db.session,property_id,current_user.id)
        if preferred:
            snapshot.require_particulars_schema();draft=snapshot.draft_row(property_id,preferred,pdf=pdf)
    blank=(allow_blank and request.method=='GET' and request.args.get('blank')=='1') or draft is None
    items={} if blank else deepcopy(draft['items'])
    owners=[];tenants=[]
    from .lease_kit import is_lease_finalised_or_signed
    frozen=is_lease_finalised_or_signed(items)
    if not frozen:
        from app.program_billing import lease_workflow as workflow,tenant_register
        owners=workflow.owners_for(property_id)
        selected={p.get('tenant_id') for p in certificate.selected_tenants(items)}
        # Read selected register identities without revalidating an already-saved snapshot.
        tenants=[dict(r) for r in tenant_register.rows() if r['id'] in selected]
    return prop,draft,items,owners,tenants


def payload(property_id):
    from .lease_kit import developing_items,is_lease_finalised_or_signed
    prop,draft,items,owners,tenants=context(property_id)
    effective=items if is_lease_finalised_or_signed(items) else developing_items(items,owners)
    output,unresolved=certificate.document(effective,dict(prop) if effective else None,owners,tenants)
    return prop,draft,output,unresolved


def pdf(property_id):
    # Keep legacy Certificate PDF links on the same protected renderer as View Lease.
    return redirect(url_for('billing_bp.lease_kit_pdf',property_id=property_id,
        draft_id=request.args.get('draft_id'),component='certificate'))


def word(property_id):
    _,_,output,_=payload(property_id)
    return send_file(BytesIO(output),mimetype='application/vnd.openxmlformats-officedocument.wordprocessingml.document',
        as_attachment=True,download_name='AIT-Lease-Certificate-DRAFT.docx',conditional=False,etag=False,max_age=0)


def selector(property_id):
    return edit(property_id,'parties')


def edit(property_id,section_key):
    from app.program_billing.lease_management import render_pm_template
    from app.program_billing import lease_workflow as workflow,lease_property_payments as payments,tenant_register
    from .lease_kit import developing_items,is_lease_finalised_or_signed
    definition=form.capture_section(section_key)
    if definition is None:abort(404)
    prop,draft,saved,owners,tenants=context(property_id,allow_blank=False)
    frozen=(payments.signed(draft) if draft else False) or is_lease_finalised_or_signed(saved)
    items=deepcopy(saved) if frozen else developing_items(saved,owners)
    bank_reason=payments.readiness() if section_key=='banking' else None
    linked=payments.existing_property_accounts(property_id) if section_key=='banking' and not bank_reason else []
    values=certificate.values(items,None if frozen else dict(prop),owners,tenants)
    if section_key=='parties':
        for index,party in enumerate(certificate.selected_tenants(items),1):
            registered=next((row for row in tenants if str(row['id'])==str(party.get('tenant_id'))),{})
            for key in ('address','email','phone'):
                values['[LESSEE_'+str(index)+'_'+key.upper()+']']=party.get(key,registered.get(key)) or ''
    lessor_count,lessee_count=form.counts(items)
    errors=[];date_differences=[];calculated_dates={};signing_conflict=False;response_status=200
    from . import lease_signing
    class SigningConflict(ValueError):pass
    if request.method=='POST' and request.form.get('action')=='save_tenant_selection':
        if section_key!='parties':abort(400)
        snapshot.require_particulars_schema()
        if frozen:abort(409,description='Issued or signed lease particulars are preserved.')
        if draft and str(draft['version'])!=request.form.get('version'):abort(409,description='Reload the changed lease before selecting a tenant.')
        registered=tenant_register.selected(request.form.get('selected_tenant_id'),assign_reference=True)
        pending=deepcopy(saved)
        original=next((row for row in certificate.selected_tenants(saved) if str(row.get('tenant_id'))==str(registered['id'])),{})
        party=deepcopy(original)
        for key in ('party_type','legal_name','identity_number','address','email','phone','signatory_name','signatory_identity_number','signatory_capacity','representative_id','representative_phone','representative_email','tenant_reference','debtor_code'):
            party[key]=registered.get(key) or ''
        party.update(tenant_id=registered['id'],identity_source='bil_tenant')
        pending.setdefault('_parties',{}).update(lessees=[party],lessee=deepcopy(party))
        if draft:
            workflow.save_items(draft,pending)
            version=int(draft['version'])+1
        else:
            draft=workflow.create_parties_draft(property_id,pending,automatic_reference=True)
            version=draft['version']
        arguments={'property_id':property_id,'draft_id':draft['id']}
        return jsonify(saved=True,tenant=party,version=version,draft_id=str(draft['id']),
            capture_url=url_for('billing_bp.lease_capture_section',section_key='parties',**arguments))
    if request.method=='POST' and request.form.get('action')=='save_lessor_representative':
        if section_key!='parties':abort(400)
        snapshot.require_particulars_schema()
        if frozen:abort(409,description='Issued or signed lease particulars are preserved.')
        if draft and str(draft['version'])!=request.form.get('version'):abort(409,description='Reload the changed lease before editing the representative.')
        wants_json=(request.headers.get('X-Requested-With')=='fetch' or request.accept_mimetypes.best=='application/json')
        raw_owner_id=(request.form.get('lessor_owner_id') or '').strip()
        raw_name=(request.form.get('lessor_signatory_name') or '').strip()
        raw_id=(request.form.get('lessor_signatory_identity_number') or '').strip()
        raw_cap=(request.form.get('lessor_signatory_capacity') or '').strip()
        try:
            owner_id=None
            if raw_owner_id:
                matched_owner=next((row for row in owners if str(row.get('owner_id'))==raw_owner_id),None)
                if matched_owner is None:
                    raise ValueError('Choose an active registered owner for this property or enter representative details manually.')
                owner_id=matched_owner['owner_id']
                if not raw_name:raw_name=(matched_owner.get('name') or '').strip()
                if not raw_id:raw_id=(matched_owner.get('identity_number') or '').strip()
                if property_id==26:
                    from sqlalchemy import text
                    fresh=db.session.execute(text('''SELECT o.identity_type AS type,o.display_name AS name,o.identity_number
                        FROM bil_owner_identity o JOIN bil_property_ownership a ON a.owner_id=o.id
                        JOIN bil_property p ON p.id=a.property_id WHERE o.id=:o AND p.id=:p AND p.manager_id=:u
                        AND (a.effective_from IS NULL OR a.effective_from<=CURRENT_DATE) AND (a.effective_to IS NULL OR a.effective_to>CURRENT_DATE)
                        AND NOT EXISTS(SELECT 1 FROM bil_property_ownership newer WHERE newer.supersedes_id=a.id) FOR SHARE OF o'''),dict(o=owner_id,p=property_id,u=current_user.id)).mappings().one_or_none()
                    if fresh is None or fresh['type']!='individual':raise ValueError('Select an individual registered owner as the personal representative, or enter representative details manually.')
                    raw_name=(fresh['name'] or '').strip();raw_id=(fresh['identity_number'] or '').strip()
                    owners=[dict(owner,name=fresh['name'],identity_number=fresh['identity_number'],type=fresh['type']) if owner['owner_id']==owner_id else owner for owner in owners]
                    if not raw_name or not raw_id:raise ValueError("Save this registered owner's full name and personal ID in Property & Owner first.")
                    if re.fullmatch(r'\d{4}/\d{6}/\d{2}',raw_id):raise ValueError('Correct the saved personal ID in Property & Owner before appointing this individual; a company registration number was found.')

            for label,val,limit in (('Representative name',raw_name,200),('Representative ID number',raw_id,80),('Representative capacity',raw_cap,200)):
                if len(val)>limit or '\x00' in val or certificate.TOKEN.search(val):
                    raise ValueError(f'{label} is invalid or too long.')
            if any((raw_name,raw_id,raw_cap)) and (not raw_name or not raw_id):
                raise ValueError('Enter both the representative full name and ID number, or leave all fields empty to clear.')
            from .lease_text import human
            pending=developing_items(saved,owners)
            # Update ONLY _parties.lessor; registered owners (_contracting_lessors) and lessees remain untouched.
            lessor_entry=deepcopy(pending.get('_parties',{}).get('lessor',{}))
            lessor_entry.pop('representative_confirmation_required',None)
            if raw_name or raw_id:
                lessor_entry.update(
                    signatory_name=raw_name if property_id==26 and owner_id is not None else human(raw_name),
                    signatory_identity_number=raw_id,
                    signatory_capacity=raw_cap,
                    identity_source='bil_owner' if owner_id is not None else 'lease_particulars',
                    capacity_confirmed=False,
                )
                if owner_id is not None:
                    lessor_entry['owner_id']=owner_id
                else:
                    lessor_entry.pop('owner_id',None)
                pending.setdefault('_parties',{})['lessor']=lessor_entry
            else:
                for k in ('owner_id','signatory_name','signatory_identity_number','signatory_capacity','identity_source','capacity_confirmed','representative_confirmation_required'):
                    lessor_entry.pop(k,None)
                if lessor_entry:pending.setdefault('_parties',{})['lessor']=lessor_entry
                elif '_parties' in pending:pending['_parties'].pop('lessor',None)
            if draft:
                if not saved.get('s1-01',{}).get('value'):
                    pending['s1-01']={'value':'LEASE-'+str(draft['id'])}
                workflow.save_items(draft,pending)
                version=int(draft['version'])+1
            else:
                draft=workflow.create_parties_draft(property_id,pending,automatic_reference=True)
                version=draft['version']
            arguments={'property_id':property_id,'draft_id':draft['id']}
            rep_payload={
                'owner_id':lessor_entry.get('owner_id'),
                'signatory_name':lessor_entry.get('signatory_name',''),
                'signatory_identity_number':lessor_entry.get('signatory_identity_number',''),
                'signatory_capacity':lessor_entry.get('signatory_capacity',''),
            }
            if wants_json:
                return jsonify(saved=True,representative=rep_payload,version=version,draft_id=str(draft['id']),
                    capture_url=url_for('billing_bp.lease_capture_section',section_key='parties',**arguments))
            flash('Owner representative saved.','success')
            return redirect(url_for('billing_bp.lease_capture_section',section_key='parties',**arguments))
        except ValueError as err:
            db.session.rollback()
            if wants_json:
                return jsonify(saved=False,error=str(err)),400
            errors.append(str(err))
    if section_key=='period' and not frozen:
        start=request.values.get('COMMENCEMENT_DATE',values.get('[COMMENCEMENT_DATE]',''))
        duration=request.values.get('DURATION_MONTHS',values.get('[DURATION_MONTHS]',''))
        if start and duration:
            calculated_dates,period_errors=workflow.calculated_period({'s1-18':start,'s1-17':duration},saved)
            if request.method=='POST':errors.extend(period_errors)
            for key,label in (('expiry_date','Expiry Date'),('renewal_notice_date','Renewal Notice Date')):
                old=values.get('['+key.upper()+']','');new=calculated_dates.get(key)
                if old and new and old!=new:date_differences.append({'label':label,'saved':old,'calculated':new})
                legacy=saved.get('s1-20',{}).get('value') if key=='expiry_date' else None
                if legacy and new and legacy!=new and legacy!=old:
                    date_differences.append({'label':'Legacy Expiry Date','saved':legacy,'calculated':new})
    if section_key=='period' and request.method=='GET' and request.args.get('calculate')=='1':
        return jsonify(dates=calculated_dates,differences=date_differences)
    if request.method=='POST':
        snapshot.require_particulars_schema()
        if frozen:abort(409,description='Issued or signed lease particulars are preserved. Use Addendum for changes.')
        try:
            if draft and section_key=='signing':
                stale=str(draft['version'])!=request.form.get('version')
                token=request.form.get('signing_baseline','')
                if (stale or token) and not lease_signing.check_baseline(token,items,property_id,draft['id'],owners,tenants,request.form.get('confirm_signing_overwrite')=='1'):
                    raise SigningConflict('Signing or contracting parties changed elsewhere. Your entries are preserved. Review the latest saved information before confirming a replacement.')
            elif draft and str(draft['version'])!=request.form.get('version'):
                abort(409,description='The draft changed. Reload before saving.')
            if request.form.get('action','save')!='save':abort(400)
            if section_key=='parties':
                _,lessee_count=form.form_counts(request.form)
            sections=[] if section_key in ('additional','signing') else form.capture_layout(section_key,lessor_count,lessee_count)
            submitted_form=request.form.copy()
            for key in ('EXPIRY_DATE','RENEWAL_NOTICE_DATE'):
                if section_key=='period':submitted_form.pop(key,None)
            edits=form.submitted(submitted_form,sections)
            if section_key=='period':
                if errors:raise ValueError('Review the lease period inputs.')
                if date_differences and request.form.get('confirm_period_dates')!='1':
                    raise ValueError('Saved dates differ from the calculated dates. Confirm the replacements before saving.')
                for key in ('expiry_date','renewal_notice_date'):
                    if key in calculated_dates:edits['['+key.upper()+']']=calculated_dates[key]
            edits={token:value for token,value in edits.items() if token!='[LEASE_REFERENCE]' and not token.endswith('_AUTHORITY_EVIDENCE]') and not re.fullmatch(r'\[LESSOR_\d+_(?:NAME|IDENTITY_NUMBER)\]',token)}
            selected_register={}
            if section_key=='parties':
                if request.form.get('lease_selection_version'):
                    raise ValueError('Reload Parties to use Select Existing Tenant before saving.')
                original_tenants=certificate.selected_tenants(items)
                replacement=request.form.get('tenant_selection_changed')=='1'
                if replacement:
                    registered=tenant_register.selected(request.form.get('selected_tenant_id'))
                    selected_register[1]=registered;lessee_count=1
                    edits={key:value for key,value in edits.items() if not key.startswith('[LESSEE_')}
                    for key in ('legal_name','identity_number','address','email','phone','signatory_name','signatory_identity_number'):
                        edits['[LESSEE_1_'+key.upper()+']']=registered.get(key) or ''
                else:
                    for index in range(1,lessee_count+1):
                        identifier=request.form.get('tenant_register_id_'+str(index),'')
                        if not identifier:continue
                        registered=tenant_register.selected(identifier)
                        selected_register[index]=registered
                        old=original_tenants[index-1] if index<=len(original_tenants) else {}
                        if str(old.get('tenant_id',''))!=str(registered['id']):
                            for key in ('legal_name','identity_number','signatory_name','signatory_identity_number'):
                                edits['[LESSEE_'+str(index)+'_'+key.upper()+']']=registered.get(key) or ''
            if section_key=='signing':
                from .lease_signing import update
                pending=update(items,request.form,owners,tenants)
            elif section_key=='additional':
                pending=deepcopy(saved)
                sc_data=supplementary.submitted(request.form,saved)
                if sc_data is not None:pending[supplementary.KEY]=sc_data
            else:
                displayed=items
                if section_key=='parties':
                    # Carry private metadata with the selected identity, never with its old slot.
                    displayed=deepcopy(items);aligned=[]
                    for index in range(1,lessee_count+1):
                        registered=selected_register.get(index)
                        if registered:
                            original=next((row for row in original_tenants if str(row.get('tenant_id'))==str(registered['id'])),{})
                        else:
                            identity=request.form.get('LESSEE_'+str(index)+'_IDENTITY_NUMBER','')
                            original=next((row for row in original_tenants if identity and row.get('identity_number')==identity and not row.get('tenant_id')), {})
                        aligned.append(deepcopy(original))
                    displayed.setdefault('_parties',{})['lessees']=aligned
                pending=form.merge_section(saved,displayed,edits,lessor_count,lessee_count,section_key)
            if section_key=='parties':
                for index in range(1,lessee_count+1):
                    party_type=request.form.get('LESSEE_'+str(index)+'_PARTY_TYPE','')
                    if party_type:
                        if party_type not in ('natural_person','juristic_person'):raise ValueError('Choose a valid Lessee type.')
                        pending['_parties']['lessees'][index-1]['party_type']=party_type
                for index,registered in selected_register.items():
                    row=pending['_parties']['lessees'][index-1]
                    if all(str(row.get(key) or '')==str(registered.get(key) or '') for key in ('legal_name','identity_number')):
                        row['tenant_id']=registered['id']
                        row['party_type']=registered.get('party_type') or ''
                        if row['party_type']=='natural_person':
                            for key in ('signatory_name','signatory_identity_number','signatory_capacity','representative_phone','representative_email'):
                                row[key]=''
                        for key in ('address','email','phone'):
                            if '[LESSEE_'+str(index)+'_'+key.upper()+']' not in edits:row[key]=registered.get(key) or ''
                selected_rows=pending.get('_parties',{}).get('lessees',[])
                selected_rows=[row for index,row in enumerate(selected_rows,1) if row.get('tenant_id') is not None or any(certificate.present(row.get(key)) for key in ('legal_name','identity_number'))]
                from .lease_text import party as format_party
                formatted_rows=[format_party(row) for row in selected_rows]
                # Register or reuse bil_tenant for every complete saved lessee without requiring lease finalisation.
                for idx,row in enumerate(formatted_rows):
                    orig_tid=original_tenants[idx].get('tenant_id') if idx<len(original_tenants) else None
                    linked_tenant=tenant_register.register_or_reuse_from_lease(
                        property_id,row,original_tenant_id=orig_tid,draft_id=draft['id'] if draft else None)
                    if linked_tenant is not None:
                        row['tenant_id']=linked_tenant['tenant_id']
                        row['identity_source']='bil_tenant'
                        if linked_tenant.get('tenant_reference'):
                            row['tenant_reference']=linked_tenant['tenant_reference']
                        if linked_tenant.get('debtor_code'):
                            row['debtor_code']=linked_tenant['debtor_code']
                pending.setdefault('_parties',{})['lessees']=formatted_rows
                if formatted_rows:pending['_parties']['lessee']=deepcopy(formatted_rows[0])
                else:pending['_parties'].pop('lessee',None)
                original_rep=items.get('_parties',{}).get('lessor',{})
                proposed_rep=pending.get('_parties',{}).get('lessor',{})
                if any(original_rep.get(key,'')!=proposed_rep.get(key,'') for key in
                       ('signatory_name','signatory_identity_number','signatory_capacity')):
                    proposed_rep['capacity_confirmed']=False
                if original_rep.get('signatory_identity_number','')!=proposed_rep.get('signatory_identity_number',''):
                    proposed_rep.pop('owner_id',None)
                    if 'identity_source' in proposed_rep:proposed_rep['identity_source']='lease_particulars'
            if section_key=='premises' and (request.form.get('premises_unit_submitted')=='1' or 'registered_unit_id' in request.form):
                from . import property_units
                premises_block=pending.setdefault('_premises',{})
                raw_unit_id=(request.form.get('registered_unit_id') or '').strip()
                if raw_unit_id:
                    selected_unit=property_units.get_unit(property_id,raw_unit_id,db.session)
                    if selected_unit is None:
                        raise ValueError('Choose a registered unit belonging to this property.')
                    premises_block['unit_id']=selected_unit['unit_id']
                    premises_block['unit_identifier']=selected_unit['identifier']
                    premises_block['unit_description']=selected_unit['description']
                    premises_block['lease_scope']='unit'
                    if not (premises_block.get('leased_portion_description') or '').strip():
                        premises_block['leased_portion_description']=selected_unit['label']
                else:
                    premises_block.pop('unit_id',None)
                    premises_block.pop('unit_identifier',None)
                    premises_block.pop('unit_description',None)
                    if not (premises_block.get('leased_portion_description') or '').strip():
                        premises_block['lease_scope']='whole_property'
            if section_key=='banking':
                saved_id=str(certificate.bank_snapshot(saved).get('bank_detail_id') or '')
                bank_id=request.form.get('bank_detail_id',saved_id)
                old_bank=certificate.bank_snapshot(saved)
                id_only=bank_id and not any(certificate.present(old_bank.get(key)) for key in certificate.BANK_FIELDS)
                explicitly_selected=request.form.get('refresh_bank_snapshot')=='1'
                if bank_id!=saved_id or id_only or explicitly_selected:
                    if bank_reason:raise ValueError('Bank selection is unavailable. The saved snapshot has not changed.')
                    account=next((row for row in linked if str(row['bank_detail_id'])==bank_id),None)
                    if bank_id and account is None:raise ValueError('Choose an account already linked to this property.')
                    if account:
                        pending['_certificate_banking']={key:account[key] for key in certificate.BANK_FIELDS}
                        pending['_certificate_banking'].update(schema_version=1,bank_detail_id=account['bank_detail_id'],
                            property_id=property_id,selected_by=int(current_user.id),selected_at=datetime.now(timezone.utc).isoformat())
                    else:pending['_certificate_banking']={'schema_version':1,'property_id':property_id,'bank_detail_id':None}
            if draft:
                if section_key=='parties' and not saved.get('s1-01',{}).get('value'):
                    pending['s1-01']={'value':'LEASE-'+str(draft['id'])}
                elif section_key=='parties':pending['s1-01']=deepcopy(saved['s1-01'])
                if section_key=='signing':workflow.save_items(draft,pending,expected_version=draft['version'])
                else:workflow.save_items(draft,pending)
            else:draft=workflow.create_parties_draft(property_id,pending,automatic_reference=True)
            flash(definition[1]+' saved.','success')
            if request.form.get('capture_return')=='section' and form.capture_section(request.form.get('capture_return_section')):
                return redirect(url_for('billing_bp.lease_capture_section',property_id=property_id,section_key=request.form['capture_return_section'],draft_id=draft['id']))
            if request.form.get('capture_return')=='party' and request.form.get('capture_return_party') in ('lessors','lessees'):
                return redirect(url_for('billing_bp.lease_capture_section',property_id=property_id,section_key='parties',draft_id=draft['id'],party=request.form['capture_return_party']))
            if request.form.get('capture_return')=='close':
                return redirect(url_for('billing_bp.lease_capture_section',property_id=property_id,section_key=section_key,draft_id=draft['id'],closed='1'))
            if request.form.get('capture_return')=='view':
                return redirect(url_for('billing_bp.lease_live_view',property_id=property_id,draft_id=draft['id']))
            if request.form.get('capture_return')=='back':
                return redirect(url_for('billing_bp.pm_lease_management',property_id=property_id,draft_id=draft['id']))
            return redirect(url_for('billing_bp.lease_capture_section',property_id=property_id,section_key=section_key,draft_id=draft['id']))
        except IntegrityError as error:
            db.session.rollback();payments.log_banking_integrity(error,'apply' if section_key=='banking' else 'add_account')
            errors.append('Bank account could not be saved. Its details and existing lease selections were not changed.')
        except ValueError as error:
            if isinstance(error,SigningConflict):signing_conflict=True;response_status=409
            if section_key in ('banking','parties','premises'):
                db.session.rollback()
            errors.append(str(error))
            lessor_count=max(1,min(form.MAX_PARTIES,lessor_count))
            lessee_count=max(1,min(form.MAX_PARTIES,lessee_count))
            for token in form.tokens(form.capture_layout(section_key,lessor_count,lessee_count)):
                if not form.readonly(token) and not re.fullmatch(r'\[LESSOR_\d+_(?:NAME|IDENTITY_NUMBER)\]',token) and token[1:-1] in request.form:
                    values[token]=request.form[token[1:-1]]
    if section_key=='period' and not frozen:
        for key in ('expiry_date','renewal_notice_date'):
            if key in calculated_dates:values['['+key.upper()+']']=calculated_dates[key]
    section=form.render_rows(form.capture_layout(section_key,lessor_count,lessee_count),values)[0]
    for row in section['rows']:
        for part in row['parts']:
            if section_key=='period' and part.get('name') in ('EXPIRY_DATE','RENEWAL_NOTICE_DATE'):part['editable']=False
            if re.fullmatch(r'LESSOR_\d+_(?:NAME|IDENTITY_NUMBER)',part.get('name','')):part['editable']=False
    if section_key=='parties':
        section['rows']=[dict(row,parts=[part for part in row['parts'] if part.get('name')!='LEASE_REFERENCE'
            and not part.get('name','').endswith(('_AUTHORITY_CONFIRMED','_AUTHORITY_EVIDENCE'))])
            for row in section['rows']]
        section['rows']=[row for row in section['rows'] if any('token' in part for part in row['parts'])]
        for row in section['rows']:
            if row['label']=='Capacity / authority':row['label']='Representative capacity'
    if section_key=='banking':
        # Show each saved account field once; the document layout repeats some of them.
        seen=set();summary=[]
        for row in section['rows']:
            parts=[]
            for part in row['parts']:
                if 'name' in part and part['name'] not in seen:
                    seen.add(part['name']);parts.append(part)
            if parts:summary.append(dict(row,parts=parts))
        section['rows']=summary
    party_rows=[];lessee_groups=[];lessee_template=[]
    if section_key=='parties':
        for row in section['rows']:
            name=next((part['name'] for part in row['parts'] if 'name' in part),'')
            if name.startswith('LESSEE_'):
                index=int(name.split('_')[1])
                while len(lessee_groups)<index:lessee_groups.append([])
                lessee_groups[index-1].append(row)
            else:party_rows.append(row)
        prototype=form.render_rows(form.capture_layout('parties',lessor_count,1),{})[0]
        lessee_template=[dict(row,parts=[part for part in row['parts'] if not part.get('name','').endswith(('_AUTHORITY_CONFIRMED','_AUTHORITY_EVIDENCE'))])
            for row in prototype['rows'] if any(part.get('name','').startswith('LESSEE_1_') for part in row['parts'])]
        for row in lessee_template:
            if row['label']=='Capacity / authority':row['label']='Representative capacity'
    tenant_choices=[] if frozen or section_key!='parties' else [
        {key:row.get(key) for key in ('id','party_type','legal_name','identity_number','address','email','phone','signatory_name','signatory_identity_number','signatory_capacity','representative_phone','representative_email','tenant_reference','debtor_code')}
        for row in tenant_register.rows()]
    saved_bank=str(certificate.bank_snapshot(saved).get('bank_detail_id') or '')
    requested_bank=request.form.get('bank_detail_id',saved_bank)
    selectable={str(row['bank_detail_id']) for row in linked}
    selected_bank=requested_bank if not bank_reason and (requested_bank in selectable or requested_bank in ('',saved_bank)) else saved_bank
    historical_financial=[]
    if section_key=='financial':
        for row in form.render_rows([form.layout(lessor_count,lessee_count)[3]],values)[0]['rows']:
            parts=[part for part in row['parts'] if part.get('value') and part.get('name') not in ('MONTHLY_RENT','DEPOSIT_AMOUNT')]
            if parts:historical_financial.append(dict(row,parts=parts))
    lessee_details=[]
    for party in certificate.selected_tenants(saved):
        registered=next((row for row in tenants if str(row['id'])==str(party.get('tenant_id'))),{})
        detail={key:registered.get(key) for key in ('party_type','legal_name','identity_number','address','email','phone','signatory_name','signatory_identity_number','signatory_capacity','representative_phone','representative_email')}
        detail.update({key:value for key,value in party.items() if certificate.present(value)})
        if any(certificate.present(detail.get(key)) for key in ('legal_name','identity_number','signatory_name')):lessee_details.append(detail)
    legacy_additional=[];legacy_sc=''
    if section_key=='additional':
        from .lease_standard import special_conditions
        legacy_sc=special_conditions(saved)
        for row in section['rows']:
            parts=[part for part in row['parts'] if part.get('value')]
            if parts:legacy_additional.append(dict(row,parts=parts))
    representative=items.get('_parties',{}).get('lessor',{})
    matches=[row for row in owners if representative.get('owner_id') is not None and str(row.get('owner_id'))==str(representative['owner_id'])]
    if not matches and representative.get('signatory_identity_number'):
        matches=[row for row in owners if row.get('identity_number')==representative['signatory_identity_number']]
    representative_owner=matches[0] if len(matches)==1 else None
    saved_lessees=certificate.selected_tenants(items)
    lessee_types=[request.form.get('LESSEE_'+str(index+1)+'_PARTY_TYPE',saved_lessees[index].get('party_type','') if index<len(saved_lessees) else '') for index in range(lessee_count)]
    from .lease_signing import rows as signing_rows
    signing_entries=signing_rows(items,owners,tenants) if section_key=='signing' else []
    if errors and section_key=='signing':
        for row in signing_entries:
            for key in ('place','date'):
                row[key]=request.form.get('signing_'+key+'_'+str(row['key']),row[key])
    unmatched_signing=[]
    if errors and section_key=='signing':
        active={row['key'] for row in signing_entries}
        submitted_keys={name.split('_',2)[2] for name in request.form if name.startswith(('signing_place_','signing_date_'))}
        for key in submitted_keys-active:
            unmatched_signing.append({'place':request.form.get('signing_place_'+key,''),'date':request.form.get('signing_date_'+key,'')})
    premises_units=[]
    selected_unit_id=''
    premises_portion_value=''
    if section_key=='premises':
        from . import property_units
        premises_units=property_units.list_units(property_id,db.session)
        saved_premises=items.get('_premises',{})
        raw_saved_unit=saved_premises.get('unit_id')
        if request.method=='POST' and errors and 'registered_unit_id' in request.form:
            selected_unit_id=(request.form.get('registered_unit_id') or '').strip()
        elif raw_saved_unit is not None and any(str(u['unit_id'])==str(raw_saved_unit) for u in premises_units):
            selected_unit_id=str(raw_saved_unit)
        premises_portion_value=values.get('[LEASED_PORTION_DESCRIPTION]','')
    arguments={'property_id':property_id,'draft_id':draft['id'] if draft else None}
    lessor_rep_state={
        'owner_id':representative.get('owner_id') if representative.get('owner_id') is not None else (representative_owner.get('owner_id') if representative_owner else None),
        'signatory_name':representative.get('signatory_name') or (representative_owner.get('name','') if representative_owner else ''),
        'signatory_identity_number':representative.get('signatory_identity_number') or (representative_owner.get('identity_number','') if representative_owner else ''),
        'signatory_capacity':representative.get('signatory_capacity',''),
        'confirmation_required':bool(representative.get('representative_confirmation_required')) and not frozen,
    }
    saved_selected_lessees=certificate.selected_tenants(saved)
    debtor_codes=tenant_register.debtor_codes_for([row.get('tenant_id') for row in saved_selected_lessees])
    tenant_ref_entries=[]
    for row in saved_selected_lessees:
        tid=str(row.get('tenant_id') or '')
        d_code=(next((t.get('debtor_code','') for t in tenants if str(t['id'])==tid),'')
                or debtor_codes.get(tid,'') or row.get('debtor_code',''))
        t_ref=row.get('tenant_reference') or next((t.get('tenant_reference','') for t in tenants if str(t['id'])==tid),'')
        tenant_ref_entries.append({'name':row.get('legal_name',''),'debtor_code':d_code,'reference':t_ref})
    sc_import_success=False
    receipt=session.get('pm_sc_import_success')
    if section_key=='additional' and draft and receipt and receipt.get('property_id')==property_id and receipt.get('draft_id')==str(draft['id']):
        session.pop('pm_sc_import_success',None)
        sc_import_success=receipt.get('document_id')==saved.get('_sc_import_current',{}).get('document_id')
    sc_import_available=False
    if section_key=='additional' and property_id==26 and draft and not frozen:
        from .lease_sc_register_import import target
        sc_import_available=target(property_id,draft)
    return render_pm_template('program_billing/lease_capture_section.html',title=definition[1],property=prop,
        lease_draft=draft,section_key=section_key,section=section,errors=errors,frozen=frozen,
        property_units=premises_units,selected_unit_id=selected_unit_id,premises_portion_value=premises_portion_value,
        signing_rows=signing_entries,unmatched_signing_entries=unmatched_signing,signing_conflict=signing_conflict,latest_signing_rows=lease_signing.rows(items,owners,tenants) if signing_conflict else [],
        signing_baseline=lease_signing.baseline(items,property_id,draft['id'] if draft else None,owners,tenants,confirm=signing_conflict) if section_key=='signing' else '',
        party_rows=party_rows,lessee_groups=lessee_groups,lessee_template=lessee_template,
        lessee_types=lessee_types,
        lessee_details=lessee_details,sc_headings=supplementary.HEADINGS,legacy_additional=legacy_additional,
        sc_import_success=sc_import_success,sc_import_available=sc_import_available,sc_editor=supplementary.editor(saved,request.form if errors and section_key=='additional' else None),legacy_sc=legacy_sc,
        lessor_count=lessor_count,lessee_count=lessee_count,tenant_choices=tenant_choices,
        bank_reason=bank_reason,linked_accounts=linked,
        selected_bank=selected_bank,historical_financial=historical_financial,
        saved_bank_snapshot=certificate.bank_snapshot(saved),
        date_differences=date_differences,calculated_dates=calculated_dates,
        owner_information=owners,owner_representative=representative_owner,lessor_representative=lessor_rep_state,
        missing_bank_fields=[part['name'].replace('_',' ').title() for row in section['rows'] for part in row['parts']
            if section_key=='banking' and part.get('name') and not part.get('value')],
        selected_tenant_ids=[str(row.get('tenant_id') or '') for row in certificate.selected_tenants(items)],
        bank_choices=[{key:account.get(key) for key in ('bank_detail_id',*certificate.BANK_FIELDS)} for account in linked],
        registration_token=request.form.get('registration_token') or str(uuid.uuid4()),
        capture_sections=[{'key':key,'label':label.split('. ',1)[-1],
            'url':url_for('billing_bp.lease_capture_section',section_key=key,**arguments)} for key,label,_,_ in form.CAPTURE_SECTIONS],
        tenant_references=tenant_ref_entries,
        initial_party_section=(request.args.get('party') if section_key=='parties' and request.args.get('party') in ('lessors','lessees') else ''),
        workspace_closed=(request.args.get('closed')=='1' and not errors),
        capture_close_url=url_for('billing_bp.lease_capture_section',section_key=section_key,closed='1',**arguments),
        capture_view=url_for('billing_bp.lease_live_view',**arguments),
        capture_back=url_for('billing_bp.pm_lease_management',**arguments)),response_status if response_status!=200 else 400 if errors else 200
