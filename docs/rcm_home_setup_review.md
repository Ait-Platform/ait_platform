# RCM Home Setup, Joining and Navigation — 29 December 2026

## Source findings

`routes._create_home_for_founder` and `payments.fulfill_home_payment` were separate
organisation writers. Fulfilment unconditionally inserted a home; the registration
order uniqueness constraint was `(owner_user_id, name_key)`, not global. Legacy
home names had no normalised unique constraint. These paths permitted same-name
identities, but they do not prove which exact operations created the two WBH NPC
records. No production records were accessed in this task.

New Setup Home saves the normalised name, founder membership and existing draft
commercial order/country in one transaction. No paid status or token grant occurs.
Country lives in the existing registration order. A server-written `_setup_home_id`
metadata key in its existing `pricing_values` JSON explicitly links only the new
setup home, preserving every policy value. Its organisation FK remains null
until verified payment, as required by the existing database constraints. Payment
validates that explicit setup ID plus the unique name/owner under the same global
name lock, then binds
the order FK and activates that home's wallet. Multiple matches, a different owner
or an existing wallet stop fulfilment for manual review; no merge or transfer occurs.
Legacy matching homes without that explicit setup marker are never automatically
associated or merged; they require review. Old paid callbacks retain their original
idempotent credit checks. Legacy orders
with no matching home retain their original create-after-verification path.
Application writers now serialise normalised name checks globally; direct SQL
writers are outside that guarantee. No database constraint/migration was added.

## Token-policy alignment — findings only

RCM shared authentication already uses the universal AIT identity/Bridge and creates
accounts with `award_signup_tokens=False` (`app/auth/routes.py`). The RCM payment
adapter buys tokens from the configured country local amount and credits them in
full to `retirement_home_wallet`, supported by the immutable payment reference and
home credit. It does not credit the personal AIT wallet. RCM consumption parameters
use `system_settings.rcm_token_pricing_v1`. The universal complimentary mechanism
uses `universal_signup_bonus` and once-only personal-wallet grant logic in
`app/program_pricing.py`. It is a different entitlement destination. Live configured
bonus values were not queried. No complimentary grant, token quantity, billing rate,
subscription, payment-verification signature or existing balance was changed.
Deciding whether complimentary tokens should fund a home instead of an individual
requires explicit token-policy approval; no such policy change is implemented.
The previously confirmed WBH NPC purchase of 100 tokens remains preserved.

## Read-only production diagnosis (not executed)

Follow AGENT.md's Verified Identity and Migration Protocol. Use Render's assigned
DATABASE_URL, never scratch-script credentials. Check the identity results against
the approved production identity before executing the second query. These queries
must run read-only. Do not delete, merge, recredit or repair any records.

```sql
BEGIN READ ONLY;
SELECT current_database(), current_user, inet_server_addr(), inet_server_port();
ROLLBACK;
```

After identity verification:

```sql
BEGIN READ ONLY;
SELECT h.id AS home_id, h.name, h.owner_user_id,
       m.id AS membership_id, m.status AS membership_status,
       o.id AS order_id, o.status AS order_status, o.country_code,
       o.reference, o.organisation_id AS order_home_id, o.pricing_values->>'_setup_home_id' AS setup_home_id, o.tokens,
       w.balance, w.activation_reference,
       c.reference AS credit_reference, c.tokens AS credited_tokens,
       c.amount_cents, c.currency
FROM public.retirement_organisation h
LEFT JOIN public.retirement_membership m
  ON m.organisation_id=h.id AND m.user_id=h.owner_user_id
LEFT JOIN public.retirement_registration_order o
  ON o.organisation_id=h.id
  OR (o.organisation_id IS NULL AND o.owner_user_id=h.owner_user_id
      AND lower(regexp_replace(trim(o.home_name), '\s+', ' ', 'g'))
          =lower(regexp_replace(trim(h.name), '\s+', ' ', 'g')))
LEFT JOIN public.retirement_home_wallet w ON w.organisation_id=h.id
LEFT JOIN public.retirement_home_credit c ON c.organisation_id=h.id
WHERE lower(regexp_replace(trim(h.name), '\s+', ' ', 'g'))='wbh npc'
ORDER BY h.id, m.id, o.id, c.reference;
SELECT reference,owner_user_id,status,organisation_id,tokens,country_code,paid_at
FROM public.retirement_registration_order
WHERE lower(regexp_replace(trim(home_name), '\s+', ' ', 'g'))='wbh npc'
ORDER BY created_at,id;
ROLLBACK;
```

Approved associations can view the dashboard shell without gaining Staff or
administrative capabilities. Operational endpoints retain their existing gates.

Live setup, paid callback, role-specific dashboard, joining and WBH NPC row-level
verification remain outstanding. Syntax checks are not live verification. No
migrations, automated tests, production queries or financial repairs were run.
