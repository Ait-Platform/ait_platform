"""Focused database-free Stage 1 request/security regression."""
import unittest
from unittest.mock import patch
from flask_login import AnonymousUserMixin
from check_stage2 import Stage2Tests, Organisation, Membership, Query, routes


class Stage1Tests(unittest.TestCase):
    setUp = Stage2Tests.setUp
    tearDown = Stage2Tests.tearDown

    def test_about_leads_to_fork(self):
        self.assertIn(b'/retire/pricing', self.client.get('/retire/about').data)
        page = self.client.get('/retire/onboarding')
        self.assertEqual(page.status_code, 200)
        self.assertIn(b'Register a Retirement Home', page.data)
        self.assertIn(b'Join a Registered Home', page.data)
        self.assertIn(b'/retire/other', page.data)

    def test_other_redirects_to_waiting_without_creating_home(self):
        response = self.client.get('/retire/other')
        self.assertEqual(response.status_code, 302)
        self.assertTrue(response.location.endswith('/retire/waiting-room'))
        self.assertEqual(self.client.post('/retire/other').status_code, 405)
        self.session.add.assert_not_called()
        self.session.commit.assert_not_called()

    def test_no_authority_checkbox_and_registration_labels(self):
        body=self.client.get('/retire/register').get_data(as_text=True)
        self.assertNotIn('name="authority"',body)
        self.assertIn('Retirement Home Name',body)
        self.assertIn('Register Home',body)

    def test_unpaid_registration_is_blocked_without_writes(self):
        response=self.client.post('/retire/register',data={'name':'New home'})
        self.assertEqual(response.status_code,503)
        self.assertIn(b'No home, payment obligation or token credit',response.data)
        self.session.add.assert_not_called();self.session.commit.assert_not_called()

    def test_forged_payment_and_owner_fields_cannot_create_or_claim_home(self):
        response=self.client.post('/retire/register',data={'name':self.org.name,'owner_user_id':999,'user_id':999,'approved_role_id':5,'organisation_id':1,'payment_verified':'yes','tokens':'100','reference':'forged'})
        self.assertEqual(response.status_code,503)
        self.session.add.assert_not_called();self.session.commit.assert_not_called()
        self.assertEqual(self.org.owner_user_id,10)

    def test_anonymous_cannot_create(self):
        with patch.object(routes, 'current_user', AnonymousUserMixin()):
            # login_required resolves Flask-Login's user separately.
            self.app.login_manager._request_callback = lambda request: None
            response = self.client.post('/retire/register', data={'name':'New','authority':'y'})
        self.assertEqual(response.status_code, 401)
        self.session.add.assert_not_called()

    def test_setup_is_owner_only_and_has_no_operational_links(self):
        response = self.client.get('/retire/organisations/1/setup')
        self.assertEqual(response.status_code, 200)
        self.assertIn(b'activation will be completed in the next setup stage', response.data)
        self.assertNotIn(b'/members/pending', response.data)
        self.org.owner_user_id = 99
        denied = self.client.get('/retire/organisations/1/setup')
        self.assertEqual(denied.status_code, 302)
        self.assertTrue(denied.location.endswith('/organisations/1/status'))
        self.assertEqual(self.client.get('/retire/organisations/2/setup').status_code, 403)

    def test_existing_operations_not_globally_blocked(self):
        self.assertEqual(self.client.get('/retire/organisations/1/dashboard').status_code, 200)
        self.assertEqual(self.client.get('/retire/organisations/1/members/pending').status_code, 200)


def load_tests(loader, tests, pattern):
    return loader.loadTestsFromTestCase(Stage1Tests)


if __name__ == '__main__':
    unittest.main()
