"""Supplementary conditions in draft JSON; legacy particulars are never rewritten."""
from copy import deepcopy

KEY = '_supplementary_conditions'
HEADINGS = ('Deposit Refund \u2014 Lessee Banking Details', 'Rental Adjustments', 'Parking / Other Charges', 'Utilities / Allocation', 'Custom')


def editor(items, posted=None):
    saved = items.get(KEY, {})
    result = deepcopy(saved) if isinstance(saved, dict) else {}
    result.setdefault('mode', '')
    if not isinstance(result.get('clauses'),list):result['clauses']=[]
    if posted is not None:
        result['mode'] = posted.get('sc_mode', '')
        try: count = int(posted.get('sc_count', '0'))
        except ValueError: count = 0
        originals=deepcopy(result['clauses']);result['clauses']=[]
        for index in range(1,min(len(posted)//3,max(0,count))+1):
            clause=deepcopy(originals[index-1]) if index<=len(originals) else {}
            kind=posted.get('sc_heading_type_'+str(index),'')
            clause.update(heading_type=kind,heading=posted.get('sc_custom_heading_'+str(index),'') if kind=='Custom' else kind,text=posted.get('sc_text_'+str(index),''))
            if clause.get('blocks'):
                try:
                    import json
                    from .lease_sc_blocks import edit_blocks
                    raw=posted.get('sc_block_edits_'+str(index),'[]')
                    clause['blocks']=edit_blocks(clause['blocks'],raw);clause['block_edits']=json.loads(raw)
                except ValueError:pass  # Preserve the authoritative structure on malformed edits.
            result['clauses'].append(clause)
    return result


def submitted(posted, items):
    if posted.get('sc_editor_version') != '1':
        raise ValueError('Reload the Supplementary Conditions editor before saving.')
    mode = posted.get('sc_mode', '')
    if mode not in ('', 'none', 'add'):
        raise ValueError('Choose None or Add SC.')
    if not mode:
        return deepcopy(items.get(KEY))
    try: count = int(posted.get('sc_count', '0'))
    except ValueError: raise ValueError('Reload the Supplementary Conditions editor.') from None
    # Bound iteration by supplied fields, not an arbitrary clause limit.
    if count < 0 or count > len(posted) // 3 or (mode == 'add' and count == 0):
        raise ValueError('Supply complete supplementary clauses, or choose None.')
    clauses = []
    for index in range(1, count + 1):
        kind = posted.get('sc_heading_type_' + str(index), '').strip()
        raw_custom = posted.get('sc_custom_heading_' + str(index), '')
        raw_body = posted.get('sc_text_' + str(index), '')
        body = raw_body.strip()
        originals=items.get(KEY,{}).get('clauses',[])
        original=originals[index-1] if index<=len(originals) else {}
        imported=bool(original.get('imported'))
        custom=raw_custom if imported else raw_custom.strip()
        if kind not in HEADINGS or len(custom) > (200000 if imported else 200) or '\x00' in custom + body:
            raise ValueError('SC-%02d: enter a valid heading and clause text.' % index)
        heading = custom if kind == 'Custom' else kind
        clause=deepcopy(original)
        clause.update(heading_type=kind,heading=heading,text=raw_body if imported else body)
        if original.get('blocks'):
            from .lease_sc_blocks import edit_blocks,plain_text
            raw=posted.get('sc_block_edits_'+str(index),'[]')
            blocks=edit_blocks(original['blocks'],raw)
            if plain_text(blocks)!=raw_body:
                raise ValueError('Reopen SC-%02d and edit its text within the saved clause structure.' % index)
            clause=deepcopy(original)
            clause.update(heading_type=kind,heading=heading,text=raw_body,blocks=blocks)
        if mode=='add' and ((not imported and (not heading or not (body or clause.get('blocks')))) or (imported and not (heading or body or clause.get('blocks')))):
            raise ValueError('SC-%02d: supply a clause heading and content.' % index)
        if items.get('_sc_import_current') and not imported and not clause.get('number'):
            import re
            used={str(row.get('number','')) for row in originals+clauses}
            n=max([int(value) for value in (re.sub(r'[^0-9]','',number) for number in used) if value] or [0])+1
            clause['number']='SC-%02d'%n
        clauses.append(clause)
    # None omits output while retaining clauses so toggling does not discard saved work.
    result=deepcopy(items.get(KEY,{}));result.update(schema_version=1,mode=mode,clauses=clauses)
    return result


def preview(items):
    saved = items.get(KEY)
    if not isinstance(saved, dict) or saved.get('mode') not in ('none', 'add'):
        return None
    if saved['mode'] == 'none':
        return {'available': True, 'printable': False, 'state': 'none', 'omitted': True,
                'clauses': [], 'reason': 'No supplementary conditions are required.'}
    clauses = deepcopy(saved.get('clauses', []))
    complete = bool(clauses) and all(isinstance(row,dict) and ((row.get('imported') and (row.get('heading') or row.get('text') or row.get('blocks'))) or (row.get('heading') and (row.get('text') or row.get('blocks')))) for row in clauses)
    return {'available': complete, 'printable': complete, 'state': 'draft', 'clauses': clauses,'title':('' if clauses[0].get('source_layout') else clauses[0].get('document_title','SUPPLEMENTARY CONDITIONS')) if clauses else 'SUPPLEMENTARY CONDITIONS',
            'reason': 'Complete the supplementary clause headings and text before previewing.'}


def legacy_entries(items):
    """Read-only inventory; never guess whether old terms were superseded by the editor."""
    import json,re
    if items.get('_sc_import_current') and items.get(KEY,{}).get('mode') in ('add','none'):return []
    entries=[]
    def add(key,value):
        if value is None or value == '' or value == [] or value == {}:return
        text=value if isinstance(value,str) else json.dumps(value,ensure_ascii=False,sort_keys=True,default=str)
        if text.strip():entries.append({'source':key,'text':text})
    for key in sorted(items):
        if re.fullmatch(r'sc-\d+',key):
            saved=items[key]
            add(key,saved.get('value') if isinstance(saved,dict) and set(saved)<= {'value'} else saved)
    add('_additional_clauses',items.get('_additional_clauses'))
    for key in ('rental_adjustments_text','parking_other_charges_text','utilities_allocation_text'):
        add('_amounts.'+key,items.get('_amounts',{}).get(key))
    return entries
