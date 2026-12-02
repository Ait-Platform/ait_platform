"""Focused tests for PM Meter Readings comparison row (previous, current, consumption, warning)."""
import json, unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread
from lxml import html
from sqlalchemy import text
from test_pm_utilities_capture import UtilitiesCaptureTests


class ReadingComparisonRowTests(UtilitiesCaptureTests):
    def setUp(self):
        super().setUp()
        self.session.execute(text(
            "INSERT INTO bil_meter(id,property_id,meter_number,utility_type) VALUES"
            "(98,26,'COMP-E','Electricity'),"
            "(99,26,'COMP-W','Water'),"
            "(96,26,'COMP-NEW','Water'),"
            "(97,28,'FOREIGN-E','Electricity')"
        ))
        self.session.execute(text(
            "INSERT INTO bil_meter_reading(meter_id,reading_date,reading_value) VALUES"
            "(98,'2025-08-31',1000),"
            "(98,'2025-09-30',1250),"
            "(99,'2025-09-30',100.1),"
            "(97,'2025-09-30',9999)"
        ))
        self.session.commit(); self.conn.commit()

    def test_server_render_capture_edit_isolation_and_mar_unchanged(self):
        # Capture view starts clean and exposes only property-scoped history
        resp = self.client.get(self.readings_url + '?workspace=capture', headers=self.headers)
        self.assertEqual(resp.status_code, 200, resp.text)
        tree = html.fromstring(resp.data)
        self.assertEqual(tree.xpath('//*[@id="reading-prev-date"]/text()'), ['\u2014'])
        self.assertEqual(tree.xpath('//*[@id="reading-prev-value"]/text()'), ['\u2014'])
        self.assertEqual(tree.xpath('//*[@id="reading-curr-value"]/text()'), ['\u2014'])
        self.assertEqual(tree.xpath('//*[@id="reading-consumption-value"]/text()'), ['\u2014'])
        self.assertTrue(tree.xpath('//*[@id="reading-comparison-warning"][@hidden]'))
        history = json.loads(tree.xpath('//*[@id="reading-history-data"]/text()')[0])
        self.assertIn('98', history)
        self.assertIn('99', history)
        self.assertNotIn('97', history)

        # Edit view excludes the edited reading and precomputes previous/current/consumption
        rec_id = self.session.execute(text(
            "SELECT id FROM bil_meter_reading WHERE meter_id=98 AND reading_date='2025-09-30'"
        )).scalar()
        edit_resp = self.client.get(f'{self.readings_url}?edit={rec_id}', headers=self.headers)
        self.assertEqual(edit_resp.status_code, 200, edit_resp.text)
        edit_tree = html.fromstring(edit_resp.data)
        self.assertEqual(edit_tree.xpath('//*[@id="reading-prev-date"]/text()'), ['2025-08-31'])
        self.assertEqual(edit_tree.xpath('//*[@id="reading-prev-value"]/text()'), ['1000 kWh'])
        self.assertEqual(edit_tree.xpath('//*[@id="reading-curr-value"]/text()'), ['1250 kWh'])
        self.assertEqual(edit_tree.xpath('//*[@id="reading-consumption-value"]/text()'), ['250 kWh'])
        self.assertTrue(edit_tree.xpath('//*[@id="reading-comparison-warning"][@hidden]'))

        # MAR page must not render the reading comparison row
        mar_resp = self.client.get(self.statements_url, headers=self.headers)
        self.assertEqual(mar_resp.status_code, 200)
        self.assertFalse(html.fromstring(mar_resp.data).xpath('//*[@id="reading-comparison-row"]'))

    def test_equal_reading_warns_without_blocking_and_preserves_history(self):
        before = self.snapshot()
        resp = self.capture_post(self.readings_url, meter_id='98', reading_date='2025-10-31', reading_value='1250')
        self.assertEqual(resp.status_code, 302, resp.text)
        follow = self.client.get(resp.location, headers=self.headers)
        tree = html.fromstring(follow.data)
        capture_text = tree.xpath('//*[@id="reading-capture"]')[0].text_content()
        self.assertIn('equal to the preceding', capture_text)
        self.assertTrue(tree.xpath('//*[@id="reading-save-success"]'))
        saved = self.session.execute(text(
            "SELECT reading_value FROM bil_meter_reading WHERE meter_id=98 AND reading_date='2025-10-31'"
        )).scalar()
        self.assertEqual(saved, 1250)
        cons = self.session.execute(text(
            "SELECT consumption FROM bil_consumption WHERE meter_id=98 AND month='2025-10'"
        )).scalar()
        self.assertEqual(cons, 0)
        for row in before['bil_meter_reading']:
            self.assertIn(row, self.snapshot()['bil_meter_reading'])

    def test_browser_live_comparison_row_and_warnings(self):
        from playwright.sync_api import sync_playwright
        case = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                self.respond(case.client.get(self.path, headers=case.headers))

            def do_POST(self):
                length = int(self.headers['Content-Length'])
                self.respond(case.client.post(
                    self.path,
                    data=self.rfile.read(length),
                    content_type=self.headers.get('Content-Type'),
                    headers=case.headers,
                ))

            def respond(self, response):
                self.send_response(response.status_code)
                self.send_header('Content-Type', response.content_type)
                if response.location:
                    self.send_header('Location', response.location)
                self.end_headers()
                self.wfile.write(response.data)
                response.close()

        server = HTTPServer(('127.0.0.1', 0), Handler)
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(lambda: (server.shutdown(), server.server_close(), thread.join(timeout=2)))

        with sync_playwright() as runtime:
            browser = runtime.chromium.launch(headless=True)
            try:
                page = browser.new_page(viewport={'width': 1280, 'height': 900})
                page.goto(f'http://127.0.0.1:{server.server_port}{self.readings_url}?workspace=capture')

                # Select water meter (previous: 2025-09-30 -> 100.1 kL)
                page.locator('#reading_date').fill('2025-10-31')
                page.select_option('#meter_id', '99')
                self.assertEqual(page.locator('#reading-prev-date').inner_text(), '2025-09-30')
                self.assertEqual(page.locator('#reading-prev-value').inner_text(), '100.1 kL')
                self.assertEqual(page.locator('#reading-curr-value').inner_text(), '\u2014')
                self.assertEqual(page.locator('#reading-consumption-value').inner_text(), '\u2014')
                self.assertFalse(page.locator('#reading-comparison-warning').is_visible())

                # Exact decimal subtraction (123.75 - 100.1 = 23.65 kL), no warning
                page.locator('#reading_value').fill('123.75')
                self.assertEqual(page.locator('#reading-curr-value').inner_text(), '123.75 kL')
                self.assertEqual(page.locator('#reading-consumption-value').inner_text(), '23.65 kL')
                self.assertFalse(page.locator('#reading-comparison-warning').is_visible())

                # Equal reading -> 0 kL + warning visible
                page.locator('#reading_value').fill('100.1')
                self.assertEqual(page.locator('#reading-consumption-value').inner_text(), '0 kL')
                self.assertTrue(page.locator('#reading-comparison-warning').is_visible())
                self.assertIn('equal to the previous reading', page.locator('#reading-comparison-warning').inner_text())

                # Lower reading -> negative consumption + warning visible
                page.locator('#reading_value').fill('95')
                self.assertEqual(page.locator('#reading-consumption-value').inner_text(), '-5.1 kL')
                self.assertTrue(page.locator('#reading-comparison-warning').is_visible())
                self.assertIn('lower than the previous reading', page.locator('#reading-comparison-warning').inner_text())

                # Electricity meter with date switching to historical interval
                page.select_option('#meter_id', '98')
                page.locator('#reading_value').fill('1100')
                self.assertEqual(page.locator('#reading-prev-date').inner_text(), '2025-09-30')
                self.assertEqual(page.locator('#reading-prev-value').inner_text(), '1250 kWh')
                self.assertEqual(page.locator('#reading-consumption-value').inner_text(), '-150 kWh')
                self.assertTrue(page.locator('#reading-comparison-warning').is_visible())

                # Change date to 2025-09-15 -> preceding becomes 2025-08-31 (1000 kWh), consumption 100 kWh, warning clears
                page.locator('#reading_date').fill('2025-09-15')
                self.assertEqual(page.locator('#reading-prev-date').inner_text(), '2025-08-31')
                self.assertEqual(page.locator('#reading-prev-value').inner_text(), '1000 kWh')
                self.assertEqual(page.locator('#reading-consumption-value').inner_text(), '100 kWh')
                self.assertFalse(page.locator('#reading-comparison-warning').is_visible())

                # Meter with no previous reading -> dashes and no warning
                page.select_option('#meter_id', '96')
                self.assertEqual(page.locator('#reading-prev-date').inner_text(), '\u2014')
                self.assertEqual(page.locator('#reading-prev-value').inner_text(), '\u2014')
                self.assertEqual(page.locator('#reading-curr-value').inner_text(), '1100 kL')
                self.assertEqual(page.locator('#reading-consumption-value').inner_text(), '\u2014')
                self.assertFalse(page.locator('#reading-comparison-warning').is_visible())

                # Saving still succeeds and updates history
                page.select_option('#meter_id', '99')
                page.locator('#reading_date').fill('2025-10-31')
                page.locator('#reading_value').fill('123.75')
                page.get_by_role('button', name='Save', exact=True).click()
                page.locator('#reading-save-success').wait_for(state='visible')
                page.select_option('#meter_id', '99')
                self.assertEqual(page.locator('#reading-prev-date').inner_text(), '2025-10-31')
                self.assertEqual(page.locator('#reading-prev-value').inner_text(), '123.75 kL')
            finally:
                browser.close()


def load_tests(loader, tests, pattern):
    return unittest.TestSuite(
        ReadingComparisonRowTests(name)
        for name in ReadingComparisonRowTests.__dict__
        if name.startswith('test_')
    )


if __name__ == '__main__':
    unittest.main()
