"""Focused explicit foundation take-off and contextual costing workflow checks."""
from copy import deepcopy
from decimal import Decimal
from decimal import ROUND_HALF_UP, InvalidOperation
import ast
import json
from pathlib import Path
import runpy
import unittest
from tests.test_protrade_boq_direct_hub import DirectShopBoqTests

ROOT=Path(__file__).resolve().parents[1]
ENGINE=runpy.run_path(str(ROOT/'app/program_mechanic/boq_measurement_engine.py'))


def foundation_record():
    return dict(id=1,node_id=41,structural_id='hidden-permanent-identity',inherits_id=None,label='Footings',revision=1,
        data=dict(measurement_type='foundations',overlap_reviewed=True,sections=[
            dict(id='stable-ab',reference='AB',purpose='trench',count='1',length_mm='10000',width_mm='600',height_mm='1000',
                 concrete_follows_segment=True,concrete_width_mm='400',concrete_depth_mm='200',
                 bars=[dict(bar_count='4',bar_length_mm='10000',bar_mass_kg_m='0.888')],
                 formed_length_mm='10000',formed_height_mm='200',formed_faces='2',other_displacement_m3='0.2'),
            dict(id='stable-base',reference='B1',purpose='base',count='2',length_mm='2000',width_mm='2000',height_mm='1500',
                 concrete_length_mm='1500',concrete_width_mm='1500',concrete_depth_mm='500',
                 bars=[dict(bar_count='10',bar_length_mm='1500',bar_mass_kg_m='1.58')],
                 formed_length_mm='1500',formed_height_mm='500',formed_faces='4',other_displacement_m3='0')]))


class FoundationTakeoffTests(unittest.TestCase):
    def test_existing_cost_engine_applies_precise_live_quantity_and_rejects_incomplete(self):
        ns=dict(Decimal=Decimal,ROUND_HALF_UP=ROUND_HALF_UP,InvalidOperation=InvalidOperation,
                TWO_DP=Decimal('.01'),ZERO=Decimal(0),ONE=Decimal(1),QUANTITY_MODE_LABELS={})
        tree=ast.parse((ROOT/'app/program_mechanic/project_boq.py').read_text(encoding='utf-8'))
        for name in ('parse_decimal','round_2dp','fmt_money','fmt_qty','fmt_dim','evaluate_measurement_row','_measurement_quantity_contribution','evaluate_cost_item'):
            fn=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name==name)
            fn.returns=None
            for arg in fn.args.args:arg.annotation=None
            exec(compile(ast.Module(body=[fn],type_ignores=[]),'actual_cost_engine','exec'),ns)
        q=ENGINE['evaluate_geometry']([foundation_record()])[1]['foundation']['quantities']['concrete']
        item=dict(id=1,geometry_id=1,geometry_label='Footings / Concrete',geometry_basis='gross',geometry_quantity=q['gross'],
                  geometry_overlap=q['overlap'],geometry_warnings=q['warnings'],quantity_mode='manual',manual_quantity=999,
                  unit='m³',rate_mode='combined',combined_rate=Decimal('12.34567'))
        activity=dict(activity_name='Concrete',activity_code='FOUND-001',category='foundation')
        result=ns['evaluate_cost_item'](item,[],{},activity)
        self.assertEqual(result['computed_qty'],Decimal('3.05'));self.assertEqual(result['amount_exact'],Decimal('37.6542935'))
        self.assertEqual(result['amount_display'],'37.65')
        item['geometry_quantity']=None
        incomplete=ns['evaluate_cost_item'](item,[],{},activity)
        self.assertTrue(incomplete['is_incomplete']);self.assertIsNone(incomplete['amount_exact'])

    def test_explicit_trench_and_multiple_column_bases(self):
        q=ENGINE['evaluate_geometry']([foundation_record()])[1]['foundation']['quantities']
        expected={'excavation':'18','concrete':'3.05','reinforcement':'82.92','formwork':'10','backfill':'14.75','bases':'2'}
        for key,value in expected.items():
            with self.subTest(key=key):
                self.assertEqual(q[key]['gross'],Decimal(value));self.assertEqual(q[key]['net'],Decimal(value));self.assertEqual(q[key]['overlap'],0)
        self.assertEqual(q['trench_concrete']['gross'],Decimal('.8'))
        self.assertEqual(q['base_concrete']['gross'],Decimal('2.25'))
        self.assertEqual(q['base_reinforcement']['gross'],Decimal('47.4'))

    def test_declared_overlap_separate_from_gross_and_review_required_for_net(self):
        record=foundation_record();overlap=deepcopy(record['data']['sections'][0])
        overlap.update(id='overlap',reference='BC',operation='overlap',length_mm='1000',other_displacement_m3='0')
        record['data']['sections'].append(overlap)
        q=ENGINE['evaluate_geometry']([record])[1]['foundation']['quantities']
        self.assertEqual(q['excavation']['gross'],18);self.assertEqual(q['excavation']['overlap'],Decimal('.6'));self.assertEqual(q['excavation']['net'],Decimal('17.4'))
        self.assertEqual(q['concrete']['gross'],Decimal('3.05'));self.assertEqual(q['concrete']['overlap'],Decimal('.08'));self.assertEqual(q['concrete']['net'],Decimal('2.97'))
        record['data']['overlap_reviewed']=False
        self.assertIsNone(ENGINE['evaluate_geometry']([record])[1]['foundation']['quantities']['excavation']['net'])

    def test_missing_specs_do_not_infer_steel_form_faces_or_displacement(self):
        record=foundation_record();section=record['data']['sections'][0]
        section['bars'][0].pop('bar_mass_kg_m');section.pop('formed_faces');section.pop('other_displacement_m3')
        q=ENGINE['evaluate_geometry']([record])[1]['foundation']['quantities']
        self.assertEqual(q['concrete']['gross'],Decimal('3.05'))
        for key in ('reinforcement','formwork','backfill'):
            self.assertIsNone(q[key]['gross']);self.assertTrue(q[key]['warnings'])
        self.assertIn('AB',q['reinforcement']['warnings'][0])
        self.assertNotIn('stable-ab',' '.join(q['reinforcement']['warnings']))

    def test_live_inheritance_modification_preserves_parent_and_far(self):
        parent=foundation_record();parent['data']['far_exclusions']=['garage'];parent['data']['sections'][0]['classification']='garage'
        child=dict(id=2,node_id=42,structural_id=parent['structural_id'],inherits_id=1,data=dict(sections=[],overlap_reviewed=True))
        result=ENGINE['evaluate_geometry']([parent,child]);self.assertEqual(result[2]['foundation']['quantities']['concrete']['gross'],Decimal('3.05'))
        modified=deepcopy(parent['data']['sections'][0]);modified.update(id='patch',target=modified['id'],operation='modify',length_mm='20000')
        child['data']['sections']=[modified]
        result=ENGINE['evaluate_geometry']([parent,child]);self.assertEqual(result[1]['foundation']['quantities']['excavation']['gross'],18)
        self.assertEqual(result[2]['foundation']['quantities']['excavation']['gross'],24)
        self.assertEqual(result[2]['foundation']['quantities']['concrete']['gross'],Decimal('3.85'))
        self.assertEqual(result[1]['far_area'],result[2]['far_area']);self.assertEqual(result[2]['sections'][0]['id'],'stable-ab')

    def test_multiple_bar_groups_and_invalid_or_inconsistent_inputs(self):
        record=foundation_record();record['data']['sections'][0]['bars'].append(dict(bar_count='2',bar_length_mm='1000',bar_mass_kg_m='1.58'))
        self.assertEqual(ENGINE['evaluate_geometry']([record])[1]['foundation']['quantities']['reinforcement']['gross'],Decimal('86.08'))
        record['data']['sections'][0]['other_displacement_m3']='10'
        q=ENGINE['evaluate_geometry']([record])[1]['foundation']['quantities'];self.assertIsNone(q['backfill']['gross'])
        for invalid in ('-1','NaN','Infinity'):
            record['data']['sections'][0]['bars'][0]['bar_mass_kg_m']=invalid
            with self.subTest(invalid=invalid),self.assertRaises(ValueError):ENGINE['evaluate_geometry']([record])


class FoundationWorkflowTests(DirectShopBoqTests):
    def configure_foundations(self, multiple=False, activity='Foundation concrete'):
        self.inline_edit_fixture()
        state=self.compute.side_effect()
        state['activities_by_component'][41][0]['activity_name']=activity
        record=json.loads(json.dumps(ENGINE['evaluate_geometry']([foundation_record()])[1],default=str))
        records=[record]
        if multiple:records.append(dict(record,id=2,label='Other footings'))
        self.ns['geometry_context']=lambda *a,**k:dict(geometry_ready=True,geometry_records=records,geometry_options=records,
            geometry_inheritance_options=[],geometry_node=dict(id=41,name='Foundation / Footings',node_type='component'),geometry_nodes=[],geometry_component_scope={})
        return self.client.get('/mechanic/project-boq?shop_id=11&tab=activity_cost&component_id=41&activity_id=61')

    def test_foundation_cost_auto_quantity_manual_hire_and_ambiguous_layout_browser(self):
        from playwright.sync_api import sync_playwright
        response=self.configure_foundations()
        with sync_playwright() as pw:
            browser=pw.chromium.launch()
            try:
                page=browser.new_page(viewport=dict(width=375,height=850));page.set_default_timeout(5000)
                errors=[];page.on('pageerror',lambda e:errors.append(str(e)))
                def load(response):
                    page.set_content(response.get_data(as_text=True));page.add_style_tag(path=str(ROOT/'app/static/css/boq_unit_costing.css'));page.add_script_tag(path=str(ROOT/'app/static/js/boq_unit_costing.js'))
                load(response);form=page.locator('#boq-add-item-form')
                self.assertFalse(form.locator('#boq-capture-measurements').is_visible())
                form.locator('[name=unit]').select_option('m³');form.locator('[name=rate]').fill('100')
                self.assertEqual(form.locator('[name=geometry_id]').input_value(),'1');self.assertEqual(form.locator('[name=geometry_quantity]').input_value(),'concrete')
                self.assertEqual(form.locator('[name=quantity]').input_value(),'3.05');self.assertEqual(form.locator('output').inner_text(),'305.00')
                self.assertTrue(form.locator('[name=quantity]').evaluate('(e)=>e.readOnly'))
                form.locator('[name=geometry_id]').select_option('');form.locator('[name=quantity]').fill('4')
                self.assertEqual(form.locator('[name=geometry_id]').input_value(),'');self.assertEqual(form.locator('output').inner_text(),'400.00')
                form.locator('[name=description]').fill('TLB hire');form.locator('[name=unit]').select_option('Hours');form.locator('[name=quantity]').fill('8');form.locator('[name=rate]').fill('100')
                self.assertFalse(form.locator('#boq-capture-measurements').is_visible());self.assertFalse(form.locator('#boq-edit-calculations').is_visible());self.assertFalse(form.locator('#boq-add-dimensions').is_visible())
                self.assertEqual(form.locator('output').inner_text(),'800.00')
                load(self.configure_foundations(multiple=True));form=page.locator('#boq-add-item-form');form.locator('[name=unit]').select_option('m³')
                self.assertEqual(form.locator('[name=geometry_id]').input_value(),'')
                form.locator('#boq-capture-measurements summary').click();form.locator('[name=geometry_id]').select_option('2')
                self.assertEqual(form.locator('[name=geometry_quantity]').input_value(),'concrete');self.assertEqual(form.locator('[name=quantity]').input_value(),'3.05')
                load(self.configure_foundations(activity='Foundation backfilling'));form=page.locator('#boq-add-item-form')
                form.locator('[name=description]').fill('Concrete');form.locator('[name=unit]').select_option('m³')
                self.assertEqual(form.locator('[name=geometry_quantity]').input_value(),'concrete');self.assertEqual(form.locator('[name=quantity]').input_value(),'3.05')
                form.locator('[name=description]').fill('Concrete and backfilling')
                self.assertEqual(form.locator('[name=geometry_id]').input_value(),'')  # Ambiguous descriptions are not guessed.
                form.locator('[name=description]').fill('Column base concrete')
                self.assertEqual(form.locator('[name=geometry_quantity]').input_value(),'base_concrete');self.assertEqual(form.locator('[name=quantity]').input_value(),'2.25')
                form.locator('[name=description]').fill('Trench concrete')
                self.assertEqual(form.locator('[name=geometry_quantity]').input_value(),'trench_concrete');self.assertEqual(form.locator('[name=quantity]').input_value(),'0.80')
                form.locator('[name=description]').fill('Blinding concrete')
                self.assertEqual(form.locator('[name=geometry_id]').input_value(),'')
                self.assertEqual(errors,[])
            finally:browser.close()

    def test_contextual_measurement_navigation_reference_capture_and_register_restoration(self):
        from playwright.sync_api import sync_playwright
        self.configure_foundations();hub=self.client.get('/mechanic/project-boq?shop_id=11')
        with sync_playwright() as pw:
            browser=pw.chromium.launch()
            try:
                page=browser.new_page(viewport=dict(width=375,height=850));page.set_default_timeout(5000)
                # A stable origin allows sessionStorage to retain filter context across workspaces.
                page.route('http://boq.test/**',lambda route:route.fulfill(body=hub.get_data(as_text=True),content_type='text/html'))
                from urllib.parse import urlsplit
                def asset(route):
                    path=urlsplit(route.request.url).path.removeprefix('/static/')
                    route.fulfill(path=str(ROOT/'app/static'/path))
                page.route('http://boq.test/static/**',asset)
                page.goto('http://boq.test/register');self.assertEqual(page.locator('#project-boq-nav a').all_text_contents()[0].strip(),'Project Setup')
                self.assertNotIn('Geometry',page.locator('#project-boq-nav').inner_text())
                page.locator('#boq-show-block').select_option('31')
                link=page.locator('tr[data-component-id="41"] td:nth-child(3) a',has_text='Measurements')
                url=link.get_attribute('href');self.assertIn('measurement_node_id=41',url)
                page.route('**/mechanic/project-boq?*',lambda route:route.fulfill(body=self.client.get(route.request.url.replace('http://boq.test','')).get_data(as_text=True),content_type='text/html'))
                link.click();self.assertEqual(page.locator('#boq-register-table').count(),0)
                page.locator('#boq-geometry-select').select_option('1')
                self.assertNotIn('hidden-permanent-identity',page.locator('#workspace-geometry').inner_text())
                self.assertEqual(page.locator('[data-key=reference]').evaluate_all('(els)=>els.map(e=>e.value)'),['AB','B1'])
                self.assertIn('3.05',page.locator('#boq-geometry-results').inner_text())
                page.locator('#boq-geometry-select').select_option('');page.locator('[name=label]').fill('New foundation')
                self.assertEqual(page.locator('[data-key=reference]').input_value(),'AB')
                page.locator('[data-key=length_mm]').fill('1234.56789');page.locator('[data-key=length_mm]').blur()
                payload=page.evaluate("""()=>{const f=document.getElementById('boq-geometry-form');f.addEventListener('submit',e=>e.preventDefault());f.dispatchEvent(new Event('submit',{cancelable:true}));return JSON.parse(f.elements.geometry_data.value)}""")
                self.assertEqual(payload['measurement_type'],'foundations');self.assertEqual(payload['sections'][0]['length_mm'],'1234.56789')
                self.assertTrue(page.locator('#workspace-geometry').evaluate('(e)=>e.scrollWidth<=e.clientWidth'))
                page.locator('#workspace-geometry').get_by_role('link',name='Close',exact=True).click()
                self.assertEqual(page.locator('#boq-show-block').input_value(),'31');self.assertEqual(page.locator('#boq-register-table th:visible').count(),6)
            finally:browser.close()


if __name__=='__main__':unittest.main()
