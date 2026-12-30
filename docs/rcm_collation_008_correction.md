# RCM008 collation compatibility correction

## Identified cause

The prepared guard confused PostgreSQL's built-in locale label with its SQL
collation object name. PostgreSQL18 defines:

| Field | Exact value |
|---|---|
| Schema | pg_catalog |
| collname / SQL object | pg_unicode_fast |
| colllocale / built-in locale label | PG_UNICODE_FAST |
| collprovider | b (built-in) |
| collencoding | UTF8 (resolved by pg_char_to_encoding) |
| collisdeterministic | true |

The old predicate `collname='PG_UNICODE_FAST'` compared a case-sensitive catalogue
name to the uppercase locale label. The DDL also used quoted uppercase
`COLLATE pg_catalog."PG_UNICODE_FAST"`, which explicitly preserves the wrong
identifier case. Unquoted SQL identifiers fold to lower case; quoted ones do not.
Correct DDL uses `COLLATE pg_catalog."pg_unicode_fast"`. The locale comparison
must remain `colllocale='PG_UNICODE_FAST'`, not be lowercased.

Authoritative references:
[PostgreSQL18 predefined collations](https://www.postgresql.org/docs/18/collation.html)
and [PostgreSQL18 catalogue entries](https://raw.githubusercontent.com/postgres/postgres/REL_18_STABLE/src/include/catalog/pg_collation.dat).

This establishes the erroneous source requirement. No production catalogue query
was executed by the agent. The supplied stop occurred in read-only preflight,
before the prepared runner can rename homes or apply migrations. It does not
prove that the correctly named catalogue row is present: the fresh preflight must
still verify it.

## Safeguard retained and made precise

Both migration008 and the activation preflight now require the exact lower-case
object in pg_catalog, built-in provider, deterministic comparison, UTF8 encoding
and the uppercase built-in locale label, in addition to PostgreSQL18+/UTF8 checks.
No LIKE/case-insensitive name match is used to pass compatibility. Candidate
catalogue rows are printed only as safe diagnostics when the strict check fails.
No fallback to C/libc/default/ICU, alias creation, new collation, SET ROLE or
configuration change is included. A genuinely missing/incompatible collation
still stops. Unicode case folding, whitespace collapse, index-backed claims and
legacy-home conflict handling remain unchanged.

The reviewed source hashes and all embedded helper copies are regenerated.
006 and007 remain unchanged.008 is corrected in place because the reported run
stopped before its execution; no applied migration is assumed/replayed/stamped.
The rename guard remains only Home3/owner659/WBH NPC→RCM Test Home; Home2/owner634
and both100-token wallets/history are protected by the same fingerprints/guards.

## Delivery / fresh preflight

Deploy the corrected source commit before using the corrected activation command.
Retain old helper/manifest/output files as evidence, but do not reuse an old
manifest hash or an old embedded helper. Use the refreshed self-contained command
in [rcm_activation_render_command.sh](rcm_activation_render_command.sh); it creates
a fresh private temporary directory and read-only manifest. The old helper's hash
mismatch after deployment is intentional, not a reason to remove the source guard.

Current instruction permits preparation, commit and push only. Do not execute
migrations or rename production records during this correction. After later
review/authorisation, re-run read-only preflight using the completed backup evidence,
review the exact006→007→008 plan and100-token facts, then use the existing guarded
transaction and separate read-only verification. No upgrade-heads or unrelated
branches. No application startup, automated tests, database queries, rename or
migration was executed by the agent. Validation is Python/embedded-Python syntax,
source/hash integrity inspection and git diff checks only.

For catalogue review only, the relevant SELECT is:

```sql
SELECT n.nspname,c.collname,c.colllocale,c.collprovider,
       pg_catalog.pg_encoding_to_char(c.collencoding) AS encoding,
       c.collisdeterministic
FROM pg_catalog.pg_collation c
JOIN pg_catalog.pg_namespace n ON n.oid=c.collnamespace
WHERE n.nspname='pg_catalog'
  AND (c.collname='pg_unicode_fast' OR c.colllocale='PG_UNICODE_FAST');
```

This query is not an approval predicate or execution command; the runner's strict
predicate must still pass. No current catalogue facts have been invented.
