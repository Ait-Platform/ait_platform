"""Read-only DIY Lease Kit selections over existing particulars and approved layouts."""
from collections.abc import Mapping
from copy import deepcopy
import re
from flask import abort,request,url_for
from flask_login import current_user
from . import lease_certificate as certificate,lease_certificate_form as form

COMPONENTS=(('cover','Cover'),('certificate','Certificate'),('core','Core Lease'),
            ('special_conditions','Special Conditions'),('signature','Signatures'),('lease','Full Lease'))
ORDER=('cover','certificate','core','special_conditions','signature')


def _core_cache_params(master):
    if not isinstance(master, Mapping):
        return {}
    params = {}
    if master.get('version') is not None:
        params['core_v'] = str(master['version'])
    if master.get('sha256'):
        params['core_h'] = str(master['sha256'])[:12]
    return params


def action_documents(property_id, draft_id, *, draft=None):
    """Fixed row order; each action addresses its own protected PDF, never viewer state."""
    core_params = {}
    try:
        from .lease_core_master import working_core as pinned_core
        core_params = _core_cache_params(pinned_core(draft))
    except Exception:
        core_params = {}
    result = []
    for key, label in COMPONENTS:
        pdf_args = dict(property_id=property_id, draft_id=draft_id, component=key)
        if key in ('core', 'lease') and core_params:
            pdf_args.update(core_params)
        result.append({
            'key': key,
            'label': 'Full Lease Agreement' if key == 'lease' else label,
            'pdf_url': url_for('billing_bp.lease_kit_pdf', **pdf_args),
            'email_url': url_for('billing_bp.lease_kit_email', property_id=property_id, draft_id=draft_id, component=key),
        })
    return result


def is_lease_finalised_or_signed(items):
    """Return True if a lease is finalised, signed (available), or approved for issuance."""
    if not isinstance(items, Mapping):
        return False
    fin = items.get('_lease_finalisation')
    if isinstance(fin, Mapping) and fin.get('finalised_at'):
        return True
    history = items.get('_lease_history', {}).get('documents', [])
    if any(
        e.get('kind') == 'signed_original' and e.get('state', 'available') == 'available'
        for e in history
    ):
        return True
    generations = items.get('_generations', []) + items.get('_ait_standard', {}).get('generations', [])
    if any(g.get('signature_or_issuance_approved') is True for g in generations):
        return True
    return False


def _owner_identities(owners):
    """Canonical full registered owner records from Property & Owner (never Collective Owner Name)."""
    return [
        {
            'owner_id': row.get('owner_id'),
            'type': (row.get('type') or '').strip(),
            'name': (row.get('name') or '').strip(),
            'identity_number': (row.get('identity_number') or '').strip(),
        }
        for row in owners
    ]


def _ownership_signature(identities):
    sig = []
    for entry in identities or []:
        if not isinstance(entry, dict):
            continue
        oid = str(entry.get('owner_id')) if entry.get('owner_id') is not None else ''
        otype = (entry.get('type') or '').strip().casefold()
        name = ' '.join((entry.get('name') or '').split()).casefold()
        ident = re.sub(r'[^a-z0-9]', '', str(entry.get('identity_number') or '').casefold())
        if oid or name or ident:
            sig.append((oid, otype, name, ident))
    return sorted(sig)


def _has_recorded_representative(lessor):
    if not isinstance(lessor, dict):
        return False
    return bool(
        lessor.get('owner_id') is not None
        or certificate.present(lessor.get('signatory_name'))
        or certificate.present(lessor.get('signatory_identity_number'))
    )


def developing_items(items, owners, *, sync_empty=False):
    """Synchronise full registered Property & Owner records into unfinalised leases.

    Finalised or signed leases are returned completely untouched. Where ownership
    changes while a representative is appointed, require explicit confirmation
    rather than silently retaining or replacing the representative.
    """
    result = deepcopy(items) if isinstance(items, dict) else {}
    if is_lease_finalised_or_signed(result):
        return result
    if not owners and not sync_empty:
        return result
    saved = result.get('_contracting_lessors', {}).get('identities', [])
    synced = _owner_identities(owners)
    ownership_changed = bool(saved) and _ownership_signature(saved) != _ownership_signature(synced)
    result.setdefault('_contracting_lessors', {})['identities'] = synced
    if ownership_changed:
        lessor = result.get('_parties', {}).get('lessor')
        if _has_recorded_representative(lessor):
            lessor['representative_confirmation_required'] = True
            lessor['capacity_confirmed'] = False
    return result


def sync_unfinalised_leases_for_property(property_id, owners, *, session=None, manager_id=None):
    """Push Property & Owner changes into all unfinalised, unsigned drafts for a property."""
    import json
    from flask_login import current_user
    from sqlalchemy import inspect, text
    if session is None:
        from app.extensions import db
        session = db.session
    uid = current_user.id if manager_id is None else manager_id
    catalog = inspect(session.connection())
    if not catalog.has_table('bil_lease_draft'):
        return 0
    cols = {c['name'] for c in catalog.get_columns('bil_lease_draft')}
    if not {'id', 'property_id', 'manager_id', 'items', 'status', 'version'} <= cols:
        return 0
    drafts = session.execute(text('''SELECT id, items, version FROM bil_lease_draft
        WHERE property_id=:p AND manager_id=:u
          AND COALESCE(status,'draft') NOT IN ('archived','cancelled','deleted')
        FOR UPDATE'''), dict(p=int(property_id), u=int(uid))).mappings().all()
    signed_doc_ids = set()
    if catalog.has_table('bil_lease_document'):
        signed_doc_ids = {
            row[0] for row in session.execute(text('''SELECT DISTINCT draft_id FROM bil_lease_document
                WHERE property_id=:p AND item_key='history-signed_original' AND COALESCE(state,'available')='available' '''), dict(p=int(property_id)))
        }
    updated_count = 0
    for draft in drafts:
        current_items = draft['items'] if isinstance(draft['items'], dict) else {}
        if draft['id'] in signed_doc_ids or is_lease_finalised_or_signed(current_items):
            continue
        synced_items = developing_items(current_items, owners, sync_empty=True)
        if synced_items != current_items:
            session.execute(text('''UPDATE bil_lease_draft
                SET items=CAST(:items AS jsonb), version=version+1, updated_at=now()
                WHERE id=:id AND property_id=:p AND manager_id=:u'''),
                dict(items=json.dumps(synced_items), id=draft['id'], p=int(property_id), u=int(uid)))
            updated_count += 1
    return updated_count


def cover_blocks(items):
    """Cover presentation only; saved parties and internal version records are untouched."""
    from .lease_standard import cover_names
    # Snapshots may differ in metadata/contact fields while identifying the same Lessee.
    def identity(party,key):
        value=party.get(key)
        if not certificate.present(value):return ''
        return re.sub(r'[^a-z0-9]','',str(value).casefold())
    def same_lessee(left,right):
        left_id=identity(left,'identity_number');right_id=identity(right,'identity_number')
        register_id=identity(left,'tenant_id')
        same_register=bool(register_id and register_id==identity(right,'tenant_id'))
        if left_id and right_id:
            if left_id!=right_id:return False
            if same_register:return True
            left_type=left.get('party_type');right_type=right.get('party_type')
            return not (left_type and right_type and left_type!=right_type)
        return same_register
    groups=[]
    for party in certificate.selected_tenants(items):
        group=next((entry for entry in groups if same_lessee(entry['party'],party)),None)
        if group is None:
            group={'party':deepcopy(party),'representatives':[]};groups.append(group)
        for key,value in party.items():
            if not certificate.present(group['party'].get(key)) and certificate.present(value):group['party'][key]=value
        representative={key:party.get(key) for key in ('signatory_name','signatory_identity_number')}
        if any(certificate.present(value) for value in representative.values()):
            fingerprint=tuple(' '.join(str(representative[key] or '').split()).casefold() for key in representative)
            if not any(saved[0]==fingerprint for saved in group['representatives']):
                group['representatives'].append((fingerprint,representative))
    distinct=[group['party'] for group in groups]
    cover_items=deepcopy(items)
    cover_items.setdefault('_parties',{})['lessees']=distinct
    names=cover_names(cover_items)
    def representative_lines(party,label):
        lines=[]
        for key,title in (('signatory_name',label+' Representative'),
                          ('signatory_identity_number','Representative ID Number')):
            value=party.get(key)
            if certificate.present(value):lines.append(title+': '+str(value).strip())
        return lines
    raw_lessor=items.get('_parties',{}).get('lessor',{})
    active_lessor={} if raw_lessor.get('representative_confirmation_required') else raw_lessor
    landlords=[names['landlords']]+representative_lines(active_lessor,'Lessor')
    tenants=['Lessee: '+names['tenants']]
    for group in groups:
        for _,representative in group['representatives']:
            tenants.extend(representative_lines(representative,'Lessee'))
    return [{'kind':'paragraph','text':text} for text in ('\n'.join(landlords),'&','\n'.join(tenants))]


def _selected_debtor_codes(items, tenants=()):
    """Resolve user-facing Debtor Codes (e.g. MAR014) without altering saved snapshots."""
    selected=certificate.selected_tenants(items)
    by_id={str(row['id']):row.get('debtor_code','') for row in tenants if row.get('id') is not None}
    missing=[row.get('tenant_id') for row in selected if row.get('tenant_id') is not None and not by_id.get(str(row.get('tenant_id')))]
    if missing:
        try:
            from .tenant_register import debtor_codes_for
            by_id.update(debtor_codes_for(missing))
        except Exception:
            pass
    codes=[]
    for party in selected:
        tid=str(party.get('tenant_id') or '')
        code=by_id.get(tid) or party.get('debtor_code') or ''
        if code and code not in codes:
            codes.append(code)
    return codes


def certificate_display_rows(sections, values, items, owners=(), tenants=()):
    """Share the same read-only party blocks between Certificate and assembled PDFs."""
    from .lease_certificate_parties import blocks
    rows=form.render_rows(sections,values)
    codes=_selected_debtor_codes(items,tenants)
    rows[0]['rows']=[{'label':'Debtor Code','parts':[{'token':'[DEBTOR_CODE]','value':' | '.join(codes)}]}]
    rows[0]['party_blocks']=blocks(items,owners,tenants)
    # Read-only Certificate rows contain values separated by pipes, never empty tokens.
    for section in rows:
        for row in section['rows']:
            populated=[part for part in row['parts'] if part.get('token') and certificate.present(part.get('value'))]
            row['parts']=[]
            for part in populated:
                if row['parts']:row['parts'].append({'text':' | '})
                row['parts'].append(part)
    return rows


def component_states(items):
    from .lease_supplementary_conditions import legacy_entries
    legacy=legacy_entries(items)
    conditions='\n'.join(entry['text'] for entry in legacy)
    states={
        'cover':{'available':True,'printable':True,'state':'draft'},
        'certificate':{'available':True,'printable':True,'state':'draft'},
        'core':{'available':False,'printable':False,'state':'unavailable',
                'reason':'An independently approved Core Terms document is not yet available. The full R01 reference has not been substituted.'},
        'special_conditions':{'available':False,'printable':bool(conditions),'state':'draft' if conditions else 'unavailable',
                'text':conditions,'reason':'An independently approved Special Conditions document is not yet available. Any saved particulars below are draft text only.'},
        'signature':{'available':False,'printable':False,'state':'unavailable',
                'reason':'An independently approved Signature page is not yet available. No signing wording or authority has been invented.'},
    }
    from .lease_supplementary_conditions import preview as supplementary_preview
    supplementary=supplementary_preview(items)
    if supplementary is not None:states['special_conditions']=supplementary
    states['core']={'available':True,'printable':True,'state':'controlled'}
    states['signature']={'available':True,'printable':True,'state':'review'}
    if supplementary is None and not conditions:
        states['special_conditions']={'available':True,'printable':True,'state':'none','omitted':True,
            'clauses':[],'reason':'Supplementary Conditions: None'}
    elif states['special_conditions'].get('omitted'):
        states['special_conditions'].update(available=True,printable=True,reason='Supplementary Conditions: None')
    if legacy:
        states['special_conditions'].update(available=False,printable=False,omitted=False,
            state='legacy_review_required',legacy_conditions=legacy,
            reason='Saved legacy Supplementary Conditions require review before PDF assembly. No conditions have been discarded or rewritten. Affected sources: '+', '.join(entry['source'] for entry in legacy))
    if items.get('_sc_pdf_current') and not items.get('_sc_import_current'):states['special_conditions']={'available':True,'printable':True,'state':'filed_pdf','reason':'Current confirmed SC PDF'}
    complete=all(states[key]['available'] for key in ORDER)
    states['lease']={'available':complete,'printable':complete,'state':'draft' if complete else 'unavailable',
                     'reason':'The complete lease is unavailable until Cover, Certificate, Core, Special Conditions and Signature are all independently available.'}
    if legacy and not items.get('_sc_pdf_current'):states['lease']['reason']=states['special_conditions']['reason']
    return states


def preview_context(property_id,pdf=False):
    from .lease_certificate_view import context
    prop,draft,items,owners,tenants=context(property_id,allow_blank=False,pdf=pdf)
    from .lease_document_format import legal_text,legal_heading,display_name,internal_reference
    from .lease_sc_blocks import legal_blocks,clause_title
    prop=dict(prop);prop['name']=display_name(prop)
    selected=request.args.get('component','cover')
    if selected not in dict(COMPONENTS):abort(404)
    frozen=is_lease_finalised_or_signed(items)
    if not frozen and draft is not None:
        try:
            from . import lease_property_payments as payments
            frozen=payments.signed(draft)
        except Exception:
            pass
    effective_items=deepcopy(items) if frozen else developing_items(items,owners)
    states=component_states(effective_items)
    values=certificate.document_values(effective_items,None if frozen else dict(prop),owners,tenants)
    if values.get('[PROPERTY_NAME]','').casefold()=='almond house' and property_id==26:values['[PROPERTY_NAME]']='Almond'
    for token,value in list(values.items()):
        if 'REFERENCE' in token and internal_reference(value):values[token]=''
    sections=form.certificate_layout(*form.counts(effective_items))
    unresolved=[token for token in form.tokens(sections) if not certificate.present(values.get(token))]
    arguments={'property_id':property_id,'draft_id':draft['id'] if draft else None}
    from .lease_certificate_parties import blocks
    from .lease_signing import rows as signing_particulars,signature_sections
    party_blocks=blocks(effective_items,owners,tenants)
    signing_rows=signing_particulars(effective_items,owners,tenants)
    lessors=[party for group in party_blocks if group['label']=='Lessor' for party in group['parties']]
    lessees=[party for group in party_blocks if group['label']=='Lessee' for party in group['parties']]
    raw_lessor=effective_items.get('_parties',{}).get('lessor',{})
    rep_confirm_required=bool(raw_lessor.get('representative_confirmation_required')) and not frozen
    active_lessor={} if rep_confirm_required else raw_lessor
    from .lease_core_master import working_core as pinned_core, working_core_is_historical as core_is_historical
    resolved_core=pinned_core(draft)
    core_historical=core_is_historical(draft)
    core_cache=_core_cache_params(resolved_core)
    pdf_args=dict(arguments,component=selected)
    if selected in ('core','lease'):pdf_args.update(core_cache)
    core_pdf_args=dict(arguments,component='core',**core_cache)
    context=dict(title='View Lease',property=prop,legal_blocks=legal_blocks,sc_title=clause_title,legal_text=legal_text,legal_heading=legal_heading,signature_lessors=lessors,signature_lessees=lessees,party_blocks=party_blocks,signing_rows=signing_rows,signature_rows=signature_sections(signing_rows,active_lessor),
        lessor_representative=active_lessor,
        representative_confirmation_required=rep_confirm_required,
        lease_finalised=is_lease_finalised_or_signed(draft['items']) or core_historical,
        core_master=resolved_core,
        core_master_version=resolved_core.get('version'),
        core_master_sha256=resolved_core.get('sha256',''),
        core_master_is_historical=core_historical,
        lease_reference=values.get('[LEASE_REFERENCE]',''),
        debtor_code=' | '.join(_selected_debtor_codes(effective_items,tenants)),
        tenant_reference=' | '.join(row.get('tenant_reference') or next((t.get('tenant_reference','') for t in tenants if str(t['id'])==str(row.get('tenant_id'))),'') for row in certificate.selected_tenants(effective_items)),
        premises_name=values.get('[PROPERTY_NAME]',''),premises_address=values.get('[PROPERTY_ADDRESS]',''),
        pdf_url=url_for('billing_bp.lease_kit_pdf',**pdf_args),
        pdf_email_url=url_for('billing_bp.lease_kit_email',component=selected,**arguments),
        filed_sc_pdf_url=url_for('billing_bp.lease_kit_pdf',component='special_conditions',**arguments),
        core_pdf_url=url_for('billing_bp.lease_kit_pdf',**core_pdf_args),
        pdf_view=selected in ('core','lease'),
        lease_draft=draft,viewer_only=True,kit_view=True,document_token='',selected_component=selected,
        components=[{'key':key,'label':label,'url':url_for('billing_bp.lease_live_view',component=key,**arguments)} for key,label in COMPONENTS],
        selected_label=dict(COMPONENTS)[selected],component_labels=dict(COMPONENTS),states=states,print_available=states[selected]['printable'],
        sections=certificate_display_rows(sections,values,effective_items,owners,tenants),unresolved=unresolved,preview=True,
        assembly_order=ORDER,selected_documents=list(ORDER) if selected=='lease' else [selected],
        capture_url=url_for('billing_bp.lease_certificate_edit',**arguments),
        back_url=url_for('billing_bp.pm_lease_management',**arguments),unavailable=None)
    if not pdf and selected in ('special_conditions','lease'):
        from . import lease_browser_pdf as browser
        source,record,reason=browser.sc_source(context)
        if source and source['kind']=='imported_sc':
            scope=dict(user=str(current_user.id),property=property_id,draft=str(draft['id']),component='special_conditions')
            fingerprint=browser.digest(dict(scope,data={},source=source,renderer=browser.revision()))
            states['special_conditions']=dict(states['special_conditions'],state='filed_pdf')
            context['filed_sc_pdf_url']=url_for('billing_bp.lease_browser_source',property_id=property_id,
                draft_id=draft['id'],component='special_conditions',fingerprint=fingerprint)
        elif reason=='unchanged_word_source':
            data=browser.conditions_data(context,source,record,reason)
            states['special_conditions']=dict(states['special_conditions'],clauses=data['clauses'])
    return context



def view(property_id):
    from .lease_management import render_pm_template
    return render_pm_template('program_billing/lease_kit_view.html', **preview_context(property_id))
