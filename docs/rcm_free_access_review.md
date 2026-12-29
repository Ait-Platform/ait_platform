# RCM free access and 503 correction — prepared, not production-verified

## Source diagnosis

Setup Home in 27b66d85 called `payments.require_ready`, then the broad
`require_member_schema(association_writes=False)`, then priced/created a purchase
order even for a user only establishing a home. It depended on provisioned token
policy and active country purchase prices and could fail with 503 without needing
any commercial operation. This coupling is removed. Free Setup uses existing AIT
country reference data and creates only the named home, explicit founder/Admin
membership and an unfunded zero-balance home wallet. It allocates no tokens.

Waiting Room called `require_member_schema()` before rendering. That check includes
membership status nullability, roles, association review and Waiting Room columns.
Waiting/request capture itself does not write a membership or assign roles; the
new readiness check requires its own actual Waiting/request tables. Approval still
uses the canonical membership/review schema and separate authorisation gates.
Missing tables cannot safely be worked around. The published commercial003
migration deliberately provisioned none of the role/membership/Waiting Room schema.

The exact production failing branch has NOT been verified: the current 503 body or
Render diagnostics were requested. New per-operation catalog diagnostics name
missing columns/nullability and flush logs. They make no schema changes and never
redirect schema errors into payment. RC entry/menu and My Retirement Homes stay
available. Missing schema produces an explicit pending-approval tile; that is a
remaining blocker, not a claim that live setup or joining has been restored.

## Necessary migration — awaiting approval

Existing wallet DDL requires non-null paid activation time/reference and cannot
represent free, unfunded setup. Existing organisations have no country field;
previous code put identity country into a commercial order. A schema change is
therefore necessary to separate the two without another record store.

Prepared target: `rcm_free_access_006`, parent `rcm_commercial_payment_003`.
This is a guarded sibling of `rcm_join_requests_005`. Do NOT apply both through
`upgrade heads`, rerun003, stamp, or merge unrelated heads. Existing005 (if applied)
is preserved;006 validates and reuses the physical tables rather than replaying005.
Owner-cardinality004 and all other recorded heads remain untouched.

Review [exact schema SQL](rcm_free_access_006.sql) and
[the guarded revision](../migrations/versions/rcm_free_access_006.py).
The revision refuses execution unless `rcm_free_access_approved` is explicitly set
in Alembic configuration attributes. It requires existing user/home/wallet core.
It adds nullable country to homes, supports zero-balance unactivated wallets while
retaining all paid reference/FK/credit constraints, provisions missing canonical
role/membership/Waiting/review/request tables, adds association approval fields and
permits association-only membership status. Only the canonical Home Admin role
catalogue entry may be inserted if absent; no existing user gains authority.
No existing home, membership, request, payment, balance, reference or policy row is
updated, merged or deleted. No historical country or approval facts are inferred.
Existing partial shapes, incompatible uniqueness or invalid historical constraints
must fail and be reviewed; do not repair automatically. No Stage3 operational
relationship/Staff authority tables or modules are introduced.

Execution remains on HOLD. First verify production identity under AGENT.md, obtain
all catalog/revision results, review constraints, take a recoverable backup and
preservation snapshots, then request explicit target006 approval. Apply in one
transaction only. Revert application code if required; do not delete captured data.

## Registration and tokens — findings, no policy change

Bridge now offers RC entry to every authenticated AIT identity for the active,
visible programme, without personal enrolment or prior home/payment context.
Shared RCM registration already uses `award_signup_tokens=False`.
Home/individual joining never calls Paystack or a token grant. Approval still
controls membership and home-specific authority. Listings deduplicate actual IDs;
existing same-name WBH NPC identities remain distinct and are not repaired.

The apparent 100/110 conflict spans different settings:

- `token_pricing.DEFAULTS.initial_tokens=100` is a legacy code default, not a
  universal bonus and not the current purchased entitlement calculation.
- Repository production-review notes from November describe legacy RCM policy
  v4 with `initial_tokens=110`, monthly minimum20. These are historical evidence,
  not a current production configuration read.
- Current purchase adapter derives tokens from the selected country's saved
  `subject_country_price.local_amount_cents / 100`; it snapshots and verifies
  those terms. The user-confirmed WBH NPC R100/100-token purchase remains valid.
- Current consumption administration exposes resident-monthly/minimum-monthly
  parameters. This task neither changes them nor enables deductions.
- Universal complimentary configuration is `universal_signup_bonus.bonus_tokens`
  per programme; its ORM default100 is not evidence of a saved row. The shared
  once-only grant path funds a personal wallet, while RCM purchases fund a home
  wallet. Current live retire bonus values remain unqueried. No bonus grants or
  wallet transfers are enabled by this task.

Token purchasing remains an explicit optional action from the selected owned
home. It reviews existing country prices and reuses verified Paystack orders;
only an unfunded setup wallet can be initially activated. Existing funded wallets
and original paid callbacks retain duplicate-credit protection. In-flight purchase
name reservations also block a conflicting free setup; they are never silently
reassociated with a new home. No general top-up
engine, token allocation or monthly deduction rule is added.

## Read-only preflight / preservation review — not executed

Check identity FIRST and compare with AGENT.md before the remaining queries:

```sql
BEGIN READ ONLY;
SELECT current_database(), current_user, inet_server_addr(), inet_server_port();
ROLLBACK;
```

After identity verification, capture these results before and after the approved
migration. Do not run mutation, migration or tracking commands now.

```sql
BEGIN READ ONLY;
SELECT version_num FROM public.alembic_version ORDER BY version_num;
SELECT table_name,column_name,data_type,is_nullable
FROM information_schema.columns WHERE table_schema='public'
AND table_name IN ('retirement_organisation','retirement_role',
'retirement_membership','retirement_waiting_user','retirement_association_review',
'retirement_join_request','retirement_home_wallet') ORDER BY table_name,ordinal_position;
SELECT conrelid::regclass,conname,pg_get_constraintdef(oid),convalidated
FROM pg_constraint WHERE connamespace='public'::regnamespace
AND conrelid::regclass::text LIKE '%retirement%' ORDER BY conrelid,conname;
SELECT organisation_id,balance,activated_at,activation_reference,accepts_members
FROM public.retirement_home_wallet ORDER BY organisation_id;
SELECT reference,organisation_id,tokens,amount_cents,currency,created_at
FROM public.retirement_home_credit ORDER BY reference;
SELECT id,owner_user_id,home_name,reference,status,organisation_id,tokens,paid_at,
md5(pricing_values::text) AS policy_snapshot_fingerprint
FROM public.retirement_registration_order ORDER BY id;
SELECT program_slug,bonus_tokens FROM public.universal_signup_bonus
WHERE lower(program_slug)='retire';
SELECT key,value FROM public.system_settings WHERE key='rcm_token_pricing_v1';
SELECT id,country_code,local_currency,local_amount_cents,zar_amount_cents,price_version,is_active
FROM public.subject_country_price WHERE subject_id=46 ORDER BY country_code,id;
ROLLBACK;
```

The same original wallet/order/credit values, references and policy fingerprints
must match after migration. New nullable country fields remain null on historical
homes. Existing association rows/history must be backed up and count/fingerprint
compared where those tables already exist. WBH NPC's100 tokens and all associated
records must remain unchanged. Schema approval does not approve duplicate cleanup.
Syntax checks only; no migrations, automated tests or live verification performed.
