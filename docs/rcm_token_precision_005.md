# RCM token precision005 - prepared, not executed

The definitive local-base monetary standard makes purchased tokens equal the
final local major-unit amount. R20 reverse conversion can produce fractions;
published003 stores order/credit tokens as integers. Wallet balances are already
numeric. Truncating fractions would violate the purchased entitlement.

`rcm_token_precision_005` is a focused forward migration with parents003 and004,
both confirmed applied. It merges those two RCM heads; unrelated heads remain.
From those heads the exact plan contains005 only. Do not target `heads`, include
002/global migrations, edit published sources or replay completed migrations.

The migration requires `rcm_token_precision_approved=True`, online PostgreSQL,
5-second lock timeout and30-second statement timeout. It verifies both token
columns are still integer, finds the exact validated composite credit-terms FK
and refuses unexpected token FK dependencies. Within the caller's single guarded
transaction it drops that FK, changes only the two token types to numeric(20,2),
and restores the same FK name/definition with immediate validation. Existing
integer values are exactly representable; positive checks, unique keys, ownership
FKs, receipts, balances and policy/price snapshots remain intact. Forward-only.

Before separate approval, prepare a current identity/commit/permission/ancestry
preflight using AGENT.md's production protocol; confirm recoverable backup/PITR,
record existing rows/constraints/receipts/prices/policy/unrelated heads and compare
after migration before COMMIT. Roll back on any failed check. No execution block
or production approval is supplied by this document.

Application behaviour remains compatible with integer historical orders. New
fractional quotes verify BOTH ledger columns support at least two decimals before
checkout. Their signed metadata uses a canonical decimal string; historical whole
token signatures remain integers. Verified payments credit the original durable
order, never recalculate paid entitlements from later country prices.

Local temporary-PostgreSQL verification exercises approval denial, original credit
preservation, transaction rollback, fractional pre-schema rejection, exact185.19
credit after migration, validated FK restoration and duplicate callback protection.
Live Windows/Admin and real Paystack verification remain outstanding; no production
migration, price publication or payment was performed.
