# RCM dashboard, home details and directed joining

## Scope and records

Home Setup and Wallet & Tokens are separated from the ten management module
names. Only Staff Management, Resident Management and Family / Representative
Access expose existing relationship/permission administration. No operational
module was developed. Templates extend layout.html through an RCM tile wrapper
using existing AIT colours, typography, borders and button conventions.

Bridge's existing RCM entry now opens My Retirement Homes. Dashboard Back
returns to Bridge; selected-home workspaces Back/Close return to the dashboard.
Applicants without approved home access return to the home register rather than
enter a protected dashboard. Existing new-home setup remains separate from edit.

Home Setup updates only the selected home with owner revalidation, row locking,
optimistic version checking, existing normalized-name locks/008 constraints and
CSRF. No new home, wallet, enrolment or token grant occurs. Country is retrieved
from the home with the existing saved-order fallback. Deliberate country changes
do not rewrite historical orders, prices, receipts or payment references.

Wallet & Tokens reads existing balance, subscription, next due date, purchase
credits and immutable plan events. A purchase's order/Paystack receipt is not
counted again as a token transaction. Start Home Plan and Buy Tokens retain their
existing financial implementations and idempotency. GET never grants or bills.

## Directed joining and permissions

The first validated join submission saves the authenticated AIT user via the
existing unique waiting row, selected home and relationship in the existing
retirement_join_request table. Registered names are retrieved from public.user;
no name recapture or duplicate user identity is created. New directed waiting
rows have global discovery consent false; prior preferences remain untouched.
Directed requests are visible only to the selected home's administrator without
requiring global discovery. The existing request primary key makes repeats of
the same kind idempotent while allowing other legitimate relationships per home.

The three focused access workspaces filter by home and relationship kind.
Association approval reuses the existing locked/versioned review and audit, then
opens the existing explicit relationship grant form. Staff permissions remain a
separate explicit grant. Family/representative status alone grants no resident
information access. Current relationships and roles are retrieved on return;
pending/denied/disabled membership does not gain Staff access. Existing legacy
discovery/history remains; directed applicants see saved status without another
capture form. No submission or GET allocates tokens or grants membership access.

## Prepared migration 009 - separate approval required

Source inspection found name/owner and the 006 home-country column on the
home table. No authoritative home contact storage exists. Prepared revision
rcm_home_profile_009 depends only on rcm_home_name_unique_008 and contains:

```sql
ALTER TABLE public.retirement_organisation
 ADD COLUMN address text,
 ADD COLUMN contact_person varchar(200),
 ADD COLUMN telephone varchar(50),
 ADD COLUMN email varchar(254);
```

All new fields are nullable, with no defaults, backfill, financial writes,
identity reassociation or historical changes. Existing/partial fields stop
review. The revision requires an explicit rcm_home_profile_approved config
attribute and has a forward-only preservation guard. Do not execute it until
AGENT.md's production identity/backup/ancestry/review protocol and separate
approval are satisfied. Do not upgrade heads or stamp revisions.

The existing guarded 006/007/008 activation command is unchanged and does NOT
execute 009. Until 009 is separately approved/applied, Home Setup retrieves
existing fields but disables Save with a clear approval-pending notice; contact
inputs cannot be silently discarded. Dashboard, wallet and joining do not require
009, but retain their existing prerequisite schema gates for 006/007/008.

## Validation and live review

Only Python AST/Jinja syntax, source ancestry and diff review were performed.
No automated tests, application startup, production query, migration or database
write was executed. Live review remains outstanding for home edit after 009,
directed joining/approval, navigation, wallet history and Paystack return.
PM, ProTrade, Folder Management and unrelated HOLDs remain unchanged.
