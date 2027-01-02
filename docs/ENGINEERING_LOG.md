# GT-ADX engineering log

## 2027-01-02 | M8.1 closure | Single-operator data safety

Independent architectural review accepted the Slice 6 qualification at `0d6659ffd5d217bedf9520c11860a3dcf0fa2277`. M8.1 is formally closed for one operator and one backend worker. Slice 6 recorded 1,731 backend tests and 71 Studio tests passing. These counts cover the automated suites only.

* Fresh keyless local startup keeps credentials in memory. Startup preserves existing encrypted credentials, and writers protect and sync the replacement before publishing it.
* The ledger records write intent before dispatch and distinguishes proven creations, updates and uncertain effects. Source-scoped relationships retain their identity across shared destinations, cycles and approved repairs. Uncertain outcomes block unsafe replay.
* Completed execution can coexist with failed or unavailable verification. Independent destination checks compare exact amounts by declared scale and currency and retain unresolved discrepancies across partial reads. Studio shows Undo eligibility separately. Verified compensation checkpoints survive interruptions.

This documentation-only closure advances [the FRD](FRD.md) to v3.47 under the existing requirements and preserves [v3.46](frd_history/FRD_v3.46.md) at Git blob `3d46ea8a9493b127c0b67d747df6ddfcccd3adb3`. The [architecture guide](ARCHITECTURE.md#single-operator-qualification) records the operating limits. Separate reads may observe different snapshots, and recovery still depends on retained evidence and connector capabilities.

## 2027-01-01 | M8.1 Slice 6 | Integrated single-operator safety qualification

Local main, origin/main and live main started at `dfa9694f730285383c9af798d5420d4d3b24412d`. The unmodified checkout collected 1,724 backend cases. All 576 selected cases passed in 236.79 seconds and all 68 Studio cases passed in 9.27 seconds. FRD v3.46 records the qualification under the existing requirements. The v3.45 archive matches Git blob `3d9e87566c985f7aa28e31358713d93bdf0a930e`. M8.1 remains open for independent sign-off.

### Studio correction

An update can pass verification even though automatic Undo would be unsafe. In `frontend/src/__tests__/studio.test.tsx`, two of eight focused cases failed before the correction. Loading the read-only preflight changed both a verified match and an unavailable observation to Review Required. The API and sealed reports retained their original verdicts. `frontend/src/components/studio/Step4TransferReport.tsx` now uses the recorded or attempted Undo failure for the accuracy label. The preflight warning still disables deletion. All eight cases passed after the change. A blocked attempt still retires the transfer verdict.

### Physical and recorded outcomes

`tests/unit/test_operator_recovery.py::test_approved_transfer_recheck_and_undo` uses separate SQLite endpoints, a file-backed ledger and three explicit API approvals. East and West both supplied source ID 1. Two upserts and one child batch delivered four records. Direct queries checked the child against both intended parent keys, the exact amounts and the unrelated JPY row. Foreign-key enforcement was enabled during transfer and Undo.

| Destination evidence | Execution | Verification | Terminal event |
| --- | --- | --- | --- |
| Original rows | COMPLETE | VERIFIED | RUN_COMPLETED |
| USD 10.00 and 20.00 changed to 10.01 and 19.99 | COMPLETE | FAILED, two mismatches at the same total | RUN_FAILED |
| Parent table hidden | COMPLETE | FAILED, prior revision retained | RUN_FAILED |
| Original amounts restored and observed | COMPLETE | VERIFIED | RUN_COMPLETED |
| Parent table hidden again | COMPLETE | UNAVAILABLE | RUN_COMPLETED |
| Full access restored | COMPLETE | VERIFIED | RUN_COMPLETED |

* Each run reopened five times with no source connection. Together the rechecks made ten destination discoveries, ten child key probes and sixteen field scans. There were zero source calls, staging replays or attempted endpoint mutations. Query-only connections and SQLite authorizers guarded the destination. Endpoint bytes, approval artifacts and timestamps, decisions, intents, outcomes, mappings, compensation entries, execution scopes and destination identities stayed unchanged during rechecks.
* The mixed run updated one existing row and inserted three. Preflight blocked the whole Undo and an explicit request issued zero deletes. The separate all-created run used two SQL deletes, child first, for four verified compensations. Both pre-existing rows survived. Another session saw no runs and could neither inspect nor operate on the original run.
* All six report bodies per run, snapshot timestamps, archived digests and raw event prefixes survived. The ledger, run summaries, HTTP and WebSocket replay from zero and prior parity cursors, sealed JSON, HTML and decoded PDF agreed. Viewing and exporting used zero connectors.
* An offline replay sent fourteen captured API views through `liveClient.ts` and Step 4. The original component mislabeled three matches and one unavailable observation. The corrected component passed all fourteen views and both sequences of live updates and reconnects. Each preview and JSON download used the loaded report. Each PDF download made one read from the report API and preserved the supplied PDF bytes.

### Interruption, identity and independent observations

* `test_vault_startup.py` and `test_vault_mutations.py` cover failed starts and updates, keyless isolation and writer interruption. A separate process exited during local settlement after two batches committed three parent rows. Only the first two had published mappings. Missing, blank and wrong keys, a truncated copy and a failed encrypted replacement preserved the tested bytes and redacted diagnostics. Two fresh readers with the original key recovered the profile. Both refused replay and Undo. No child or compensation request reached the destination.
* `test_operator_recovery.py::test_shared_parent_dispatch_recovery` loses the second parent response after commit. Two reopens kept the child held and made no additional submission. With a confirmed refusal, exactly one retry reused the original operation key, then one child insert succeeded. `test_write_intent.py`, `test_write_replay.py`, `test_shared_execution.py` and `test_standard_relationships.py` also cover interrupted settlement, changed execution risks, ambiguous relationships, cycles and approved repairs.
* `test_undo_evidence.py` blocks unknown effects and legacy inserts. In `test_undo_receipts.py`, a missing MCP operation made zero tool calls. An explicit tool error, a GraphQL application error or an incomplete HTTP 200 update each made one failed call and no dependent delete. Verified clear and delete controls completed in three calls. A confirmed refusal retried only the outstanding selector. A disputed acknowledgement stayed blocked.
* `test_financial.py` and `test_numeric_history.py` cover invalid cells, mixed currencies, count-only access and historical one-cent and eighth-decimal drift. All 18 probe and 32 page-scope cases remain. The two new `test_financial_probe_boundaries.py` cases repeat A only in the key probe and B only in the field scan. Two pages per read left both apparent errors unproven. Changing C to 10.02 independently failed the amount check. Both read gaps retained the confirming revision with no observed totals or mismatch count. Correcting the amount while changing the unit verified fixed USD and failed mapped currency. Restoring the unit verified both.
* Four additional in-process OData and OpenAPI runs used case-distinct keys in both row orders. A mapped currency change and a fixed USD fee discrepancy of 0.001 on the third key survived two incomplete reads. Correcting the currency verified the amount. A later read gap made that check unavailable while the fee remained failed until corrected. The 28 rechecks made 28 metadata reads and 84 collection reads, with zero source calls or destination writes.

### Verification and limits

Forcing deterministic mode for the entire suite bypassed four existing mock transports. Removing that override exposed one implicit configuration dependency in `tests/unit/test_m7_7_non_empty_reconcile_and_audit.py`. Its repair proposal received HTTP 503 without a configured provider. Selecting the existing offline mode in that test alone restored the successful repair. All 14 tests across the four affected modules passed together, including the unconfigured server refusal. No approval, assertion or runtime default changed.

The twenty-module focused run passed 672 tests in 298.39 seconds. The final `uv run pytest` passed all 1,731 cases in 855.86 seconds with zero skips. The collection retained all 1,724 original test IDs and added four recovery, two paginated financial and one GraphQL case. `uv run ruff check src tests` and `git diff --check` passed.

Studio typecheck passed. Vitest passed 71 tests across two files in 9.63 seconds with zero skips, an increase of three. The baseline and final runs each emitted 40 React `act` diagnostics and four jsdom navigation diagnostics. The three new cases ran cleanly in isolation. The production build passed lint and type validation and generated four static pages.

`docs/ARCHITECTURE.md` records the eligibility and observation boundaries. No backend runtime, deployment setting, dependency or ledger format changed. These tests used synthetic storage and isolated transports. Independent reads can span different snapshots. Recovery still requires retained evidence, a stable destination identity and truthful connector receipts. Manual restoration of prior values requires destination history or backups. Live integration and release readiness remain outside this qualification.

## 2027-01-01 | M8.1 Slice 5A | Financial evidence across key probes

Local and remote main started at `e7341eda9d53c509446edb562857b0f84809ad04` with 1,696 backend and 68 Studio tests. The exact v3.44 archive matches Git blob `4083ad4b50d451691f02a72bde40f2f0b9bd3007`. FRD v3.45 adds FR-08.2m. M8.1 remains open.

### Reproduction and correction

On the reference, `tests/unit/test_financial_probe_evidence.py` had six failures and twelve passes in 18.05 seconds. YAML, OpenAPI and OData each stopped after one collection read when the key probe repeated an approved identity. This happened both when the field scan would repeat that key and when it would return unique rows. Another key had a two-cent discrepancy in independent SQLite storage. The six visits failed coverage but missed that discrepancy. All twelve later visits with restored keys and hidden amounts emitted `RUN_COMPLETED`.

`connectors/identity.py` collects only repeated approved keys during a probe. `engine/reconcile.py` freezes that membership per target and continues the permitted financial read. A duplicate without attribution still blocks comparisons. `engine/financial.py` masks the settlement join key if either read disputes the identity. Expected totals remain intact. Disputed observed sums, mismatch counts, unitless totals and relationship credit stay withheld. The count contract, exception text and persisted report structure are unchanged. `docs/ARCHITECTURE.md` describes the read boundaries.

All 18 cases passed in 16.97 seconds after correction, including the controls with only a disputed key appearing wrong. The twelve gaps now preserve the original confirming revision, complete execution, failed verification and `RUN_FAILED`. A full read confirms the discrepancy again. A genuine correction restores verification. The earlier 32 field-scan cases also passed.

### Independent checks

* `tests/unit/test_financial_probe_boundaries.py` exercises concurrent probes, private diagnostics, paginated YAML reads on initial transfer, different repeats in the two reads, an independent third discrepancy and unattributed count errors. Two challenges exposed gaps in the first implementation. A timeout after a repeat could prevent the final count from reporting it. Collecting repeats as they arrive preserves the exclusion. An HTTP 403 on the newly reached field read could abort publication. That denial now leaves coverage failed and the financial observation unavailable.
* Across six paginated OData scenarios, each recheck made one metadata request, two key pages with an initial key-only selection and two field pages. Only the initial transfer wrote records. Two YAML probes each requested 401 keys in groups of 200, 200 and one. A late repeat across groups preserved the distinct count and disputed only the repeated key.
* Six fixed and mapped currency transfers preserved a discrepancy on a case-distinct key through a read gap. Undo retired current verification and left the unrelated destination row intact. Mixed controls distinguished case and leading zeros, a currency change at equal amount and offsetting changes of one thousandth. Correction, later loss of access and new drift produced distinct revisions. Four shared-target checks in both mapping orders excluded a disputed key after an interrupted scan while preserving independent currency evidence.
* Six managed visits with an expired source used six destination discoveries, probes and scans. Source calls, staging replay and attempted endpoint mutations were zero. SQLite query-only mode and an authorizer guarded the destination. Endpoint files, staging files, approval artifacts and timestamps, decisions, scopes, records, intents, receipts, key maps and destination bindings stayed unchanged across each visit. Report archives, snapshot prefixes and raw event prefixes retained their original bytes. Reopened ledger, API, full and cursor replay, sealed JSON, HTML and extracted PDF agreed. Earlier exports kept their own revisions. Cancellation, competing publication, changed approvals or settlements, ambiguous ownership and changed resource or selector prevented stale replacement.
* The independent three-key model varied zero, one or two probe observations per key independently of five field patterns, two orders and normal or interrupted delivery. All 13,500 cases agreed in 945.02 seconds. There were 4,712 fresh financial discrepancies, 8,786 unavailable financial observations and two verified matches. The model used one discovery, 13,500 probes, 13,500 scans and zero mutations.
* With 10,007 approved keys and one unrelated row, the SQLite probe read five groups of 2,000 and one of eight. The field scan read 10,000 and eight. A late probe repeat on one changed key preserved the other discrepancy. Repeating the other key in the scan retained the original failure revision. Full access measured two mismatches despite equal totals. Correction verified all pairs. Four rechecks took 1.204, 1.078, 1.203 and 1.000 seconds locally, with four discoveries, four probes, four scans, zero source calls and zero mutations.

### Verification and limits

The nine-module focused suite passed 319 tests in 220.63 seconds. The full `uv run pytest` collected and passed 1,724 tests in 924.00 seconds with zero skips, an increase of 28. `uv run ruff check src tests` passed. Studio typecheck passed and Vitest passed all 68 tests across two files in 9.39 seconds with zero skips. The existing React `act` and jsdom navigation diagnostics remained in the full run. The three financial report tests ran cleanly in isolation. The production build passed lint and type validation and generated four static pages.

All endpoint data was synthetic. The two reads can observe different snapshots. Unseen pages cannot supply evidence. A count alone cannot identify disputed pairs, and an earlier discrepancy that was never recorded cannot be reconstructed from a later gap. Temporary membership scales with approved keys. No deployment setting, dependency, ledger migration or protocol-specific branch was added.

## 2027-01-01 | M8.1 Slice 5A | Financial evidence by destination key

Local and remote main started at `8e2489fbfd29b1de3a9daba737d105b5cbb65e5d` with a recorded baseline of 1,649 backend and 67 Studio tests. FRD v3.44 adds FR-08.2l. The exact v3.43 archive matches Git blob `eb0d9139a64bf1c4999056815de1baa2214d7593`. M8.1 remains open.

### Reproduction and correction

`tests/unit/test_financial_page_scope.py` initially had 12 failures and 20 passes in 28.50 seconds. One East mapping settled A and B at USD 10.00 each. B then changed to 10.02. The separate key probe found both approved rows. The table below shows the synthetic field pages in A-first order. The other order delivered B first. The matrix crossed both orders with mapped currency and fixed USD.

| Scan | One row per page | Result after correction |
| --- | --- | --- |
| Identical repeat | A 10.00, A 10.00, B 10.02 | Coverage and amount failed |
| Conflicting copies | A 9.99, A 10.00, B 10.02 | Coverage and amount failed |
| Short scan | B 10.02 | Coverage and amount failed |

The reference recorded only a coverage failure and marked the financial observation unavailable. With both keys visible and amounts hidden, all 24 subsequent reopens emitted `RUN_COMPLETED` while B still held 10.02. All 32 cases passed after the change in 29.70 seconds. Those 24 visits now retain the confirming revision, with complete execution, failed verification and `RUN_FAILED`. Full access confirms the discrepancy again. Correcting B verifies both pairs. The unrelated Z row at 9.99 XYZ remains excluded. Controls covered a complete scan, a physical deletion with probe count one, an unkeyed page, a timeout and conflicting A copies with B correct.

`connectors/identity.py` exposes final single observations from the existing coverage index. `engine/reconcile.py` distinguishes an empty scan from a usable table. `engine/financial.py` masks ineligible join keys in bounded Arrow batches after all available pages. The original expected totals survive, including amounts for keys that cannot be compared. A dispute blocks aggregate credit. Independent contradictions can still fail individual controls. Conflicting ownership blocks the join. `docs/ARCHITECTURE.md` describes these boundaries.

### Independent checks

* `tests/unit/test_financial_key_evidence.py` covers both orders of conflicting copies, one-, two- and four-row pages, reversed key roles, two repeated keys on a shared target, interrupted reads, empty scans and probe disagreement. A negative mapped amount with changed currency failed independently of a fixed control. Offsetting changes of one thousandth failed on both pairs despite equal totals. Incomplete unitless sums stayed hidden.
* Four history cases exposed a second error. An older coverage failure without per-check issues could create a financial origin or displace a trusted one. `engine/verification.py` now treats a recorded repetition or count shortfall without a measured mismatch as a financial gap in those reports. The four cases exercise both current and archived gaps. All 15 new challenges and 38 existing financial recheck cases passed together in 34.51 seconds.
* An independent three-key model varied five observation patterns per key, two orders and normal or interrupted delivery. All 500 comparisons agreed on 244 fresh discrepancies, 254 unavailable financial observations and two matches. The local harness used one discovery, 500 probes, 500 scans and zero mutations.
* Six transfers used distinct keys A and a. A SQLite trigger changed the lowercase key during insertion. The initial readback repeated or omitted the uppercase key, or timed out after repeating it. Both fixed and mapped controls identified the contradiction and retained it on recheck. Introducing conflicting canonical ownership prevented the direct comparison from attributing either amount.
* With 10,007 approved keys and one unrelated row, SQLite supplied pages of 10,000 and eight. Repeating the first changed key after the final page left a fresh discrepancy on the other. Repeating both retained the first revision. An undisputed read found two mismatches at equal USD totals of 100070.00. Correction verified all pairs. Four rechecks took 1.063, 0.922, 0.968 and 0.906 seconds locally with four discoveries, four probes, four scans, zero source calls and zero mutations.
* Six managed HTTP visits with an expired source covered the disputed read, two gaps, renewed access, correction and a later gap. They used six destination constructions, discoveries, probes and scans, zero source connections and zero attempted writes. SQLite query-only mode and an authorizer guarded the destination. A guard prevented staging replay. Endpoint bytes, retained stage files, gate artifacts and timestamps, decisions, intents, records, key maps, receipts, scopes and destination bindings stayed unchanged across each visit. Archived report bytes, timestamps, outcomes, digests, snapshot prefixes and raw event prefixes matched. Full replay and replay from the previous parity cursor agreed with the ledger, API, sealed JSON, HTML and extracted PDF. Reports withheld individual keys and amounts. `frontend/src/__tests__/studio.test.tsx` checks the combined coverage and amount messages with unknown measurements.
* Cancellation, a competing successful revision, changed approval or settlement evidence and ambiguous ownership all prevented a stale discrepancy from being published. The competing report remained current.

### Verification and limits

The seven-module focused suite passed 286 tests in 140.86 seconds. The full `uv run pytest` collected and passed 1,696 tests in 782.15 seconds with zero skips, an increase of 47. `uv run ruff check src tests` passed. Studio typecheck passed, and Vitest passed 68 tests across two files in 8.94 seconds with zero skips, an increase of one. The existing React `act` and jsdom navigation diagnostics remained in the full suite. The new report test ran cleanly in isolation. The production build passed lint and type validation and generated four static pages.

All observations used synthetic local data. Separate reads can span different destination snapshots. Unseen pages cannot supply evidence, and ambiguous history cannot reconstruct an unrecorded discrepancy. The coverage index scales with approved identities. No new endpoint pass, runtime setting, service, package or ledger migration is required.

## 2027-01-01 | M8.1 Slice 5A Closure | Read-only currency rechecks

The local and remote main branches started at `bbfff82c93693ea6f663091e5b033be3dbff3ba7`. The prior baseline had 1,599 backend and 66 Studio tests. FRD v3.43 adds FR-08.2k. The v3.42 archive matches Git blob `500335182c7432e41365355259f4f835b9333a6b`. M8.1 remains open.

### Reproduction and correction

In `tests/unit/test_currency_only_recheck.py`, changing the stored amount from 10.00 to 10.02 established a discrepancy. Losing access then passed all six mixed-control tests and failed all six financial-only tests. Table denial and omitted amount fields produced four completed runs with unavailable verification. Two unreadable catalog fields led to quarantine without a replacement report. Both mapped currency and fixed USD were affected. All twelve cases now pass, including a second reopen, correction and later loss of access. The unrelated JPY row remained intact.

Two independent sources each supplied ID 1 and key A to different targets. On the reference build both mapping orders lost the Invoice failure while detecting Payment drift. After correcting Invoice and hiding Payment, both subsequent visits in each order showed completed runs with unavailable verification in the runner, reopened summary and certificate. Each of the eight reference rechecks rediscovered the source and changed the timestamps on all three gate artifacts. Their content and hashes stayed the same.

| Destination observation | Invoice | Payment | Run |
| --- | --- | --- | --- |
| Both readable, Invoice changed to 10.01 | Failed | Verified | Failed |
| Invoice hidden, Payment changed to 10.02 | Retained | Failed | Failed |
| Invoice corrected, Payment hidden twice | Verified | Retained from the same revision | Failed |
| Payment readable at 10.02 | Verified | Fresh failure | Failed |
| Payment corrected to 10.00 | Verified | Verified | Completed |
| Payment hidden again | Verified | Unavailable | Completed |
| Payment readable at 10.03 | Verified | New failure | Failed |

Across both orders the 16 corrected visits had complete execution, 12 failed verifications, two verified matches and two unavailable results. SQLite query-only mode and an authorizer guarded all 16 destination connections. The visits used 16 catalog discoveries, 24 key probes, 24 field scans, zero source calls and zero attempted mutations. Source, destination and staging bytes were unchanged across each visit. Checks compared gate artifacts including timestamps, decisions, intents, records, crosswalks, receipts, execution scopes and destination identities. All archived report bytes, timestamps, outcomes, digests, financial snapshots and raw event prefixes survived. Each new revision matched the current summary, certificate and event pair on full and cursor replay. HTML and extracted PDF text showed the fresh discrepancy and withheld the inaccessible total.

### Implementation and challenges

* `engine/runner.py`, `numeric.py` and `api/manager.py` route explicit repeats before discovery, including managed resumes with an expired source. Financial controls no longer require a unitless accumulator or arithmetic version. `execution.py` validates the financial report digest and fingerprints ordered settlement seals. The runner takes a short local snapshot before reading and checks for competing changes before publication. A merge regression exposed a missing proposal on return. The approved redacted proposal now supplies that decision without reopening staging.
* `engine/reconcile.py` publishes financial check issues independently of unitless totals. `connectors/identity.py` distinguishes repeated keys within a shared scan. A repeated A had hidden the mismatch on B. An ambiguous key page delivered first also hid a later contradiction. Scoped repeats, a missing sibling and unreadable key pages now withhold uncertain observations while preserving provable mismatches. A repeated child key also masked an orphan on a different source. The unaffected child mapping now verifies its own references.
* Further damage checks found that simultaneously increasing the raw and excluded counts preserved the net count. The engine now checks individual scope counts, the financial input digest format and explicit merge choices. `hitl/ledger.py`, `engine/state.py` and `financial.py` withhold uncorroborated totals and handle damaged snapshots during summary, replay and export. A valid retained failure stays failed even when its measurements lose support.
* `engine/verification.py` recovers unresolved control origins from compatible, digest-checked history when an older report omitted the issue list. Copies of the two reference ledgers recovered the original Payment failure on four visits with no source calls or writes. A separate enumeration compared 13,122 two-field transitions against an independent record of unresolved revisions in both field orders. All agreed.
* `tests/unit/test_financial_recheck.py` exercises the rotation, alternating fixed and mapped units, offsetting changes, reordered pages, interrupted publication, concurrent decisions, settlements and reports, broken history, managed execution and sealed exports. The managed HTTP checks constructed the destination twice, with two discoveries, three probes, three scans and zero mutations. `frontend/src/__tests__/studio.test.tsx` covers the retained currency reason beside the newly observed amount without a unitless field.
* Isolated processes using archived source at `742c681` produced two historical passes. Copies reopened with unavailable verification. Two explicit reads each detected `9007199254740992.01` versus `9007199254740992.02` and `1.00000001` versus `1.00000002`. Each read used one destination discovery, probe and scan with no source access or mutation. Original report bytes and decisions survived.
* A shared target with 10,007 rows required one two-page scan per visit and no key probes. Two offsetting changes failed despite an equal total. With amounts hidden on the first page, a discrepancy on the second page still provided fresh evidence. When both controls lacked complete observations, both failures survived. Restoring visibility confirmed one correction on the fourth visit and both on the fifth.
* A separate managed transfer encountered a mismatch on the first readback. Four invalid session or connection requests stopped before connector construction. Four changes to the approved mapping stopped before discovery and left the valid resume configuration intact. Two visits without table access preserved the first revision. After a manager restart, a new connection to the same resource confirmed the discrepancy, verified a correction and reported a later gap as unavailable.

### Verification and limits

The focused suite passed 216 tests in 113.00 seconds. This included the 12 currency cases, all 12 mixed and 12 partial verification cases, 69 numeric history tests and 111 financial tests. The separate destination-only suite passed 38 tests in 32.01 seconds.

The final `uv run pytest` collected and passed 1,649 tests in 752.73 seconds with zero skips. The two new modules account for all 50 additions. `uv run ruff check src tests` passed. Studio typecheck passed and Vitest passed all 67 tests across two files in 11.00 seconds with zero skips, including one new currency case. Existing tests emitted React `act` and jsdom navigation diagnostics. The production build passed lint and type validation and generated four static pages. All required commands exited zero.

The checks used synthetic databases and local transports. A sequence of destination reads can span snapshots. Missing or incompatible historical evidence limits attribution. History consumes local disk space, and key tracking scales with the approved identities. No new dependency, service, runtime setting or ledger migration is required.

## 2027-01-01 | M8.1 Slice 5A Corrective | Partial verification

Local main, origin/main and live main started at `807aeb2caa8b5780fae265f677778726ea61374d`. The previous baseline recorded 1,575 backend and 65 Studio passes. FRD v3.42 adds FR-08.2j and archives the exact v3.41 document at Git blob `15579e8fed34bf0dce439742a1334ae8f2e01890`. M8.1 remains open.

### Reproduction and measurements

The twelve cases in `tests/unit/test_numeric_mixed_recheck.py` use separate SQLite source and destination files. Both mappings use source ID 1 and destination key A. The matrix varies mapping order, Invoice access and the visit under assertion. The reference failed eight cases and passed the four full-read controls. The connector read Payment at 10.02, but losing Invoice access returned the whole previous report. West still showed a verified 10 in the runner, reopened summary and sealed JSON. HTML and PDF omitted the new discrepancy. Correcting Invoice while hiding Payment then produced a completed run with unavailable verification.

All twelve cases passed after the correction. A separate instrumented run checked physical storage and current evidence after every visit. The final column counts destination key probes and field scans per recheck.

| Visit | Stored Invoice / Payment | East | West | Probes / scans |
| --- | --- | --- | --- | --- |
| Initial transfer | 10.00 / 10.00 | Verified | Verified | — |
| Invoice changed | 10.01 / 10.00 | Failed | Verified | 2 / 2 |
| Payment changed, both readable | 10.01 / 10.02 | Failed | Failed at 10.02 | 2 / 2 |
| Invoice table unreadable | 10.01 / 10.02 | Unresolved | Failed at 10.02 | 1 / 1 |
| Invoice amount unreadable | 10.01 / 10.02 | Unresolved | Failed at 10.02 | 2 / 2 |
| Invoice corrected, Payment unreadable | 10.00 / 10.02 | Verified | Unresolved | 1 / 1 |

All 30 rechecks retained complete execution and failed verification. They made 30 destination discoveries, 50 key probes, 50 field scans, zero source calls and zero destination mutations. SQLite query-only mode and an authorizer guarded each destination connection. No mutation attempts occurred. Both endpoint files stayed byte-identical across each recheck. Comparisons covered the approval artifacts and decisions, write intents, records, crosswalks, receipts, scopes and destination bindings. Each distinct new revision had a matching digest and exactly one current parity and failure pair, including replay from the prior parity cursor. Original event prefixes and archived report bytes, timestamps, outcomes and digests matched.

### Changes and independent checks

* `engine/verification.py`, `reconcile.py`, `numeric.py` and `runner.py` resolve exceptions per approved check. The report records a current observation separately from the revision that last established a discrepancy. Retaining that reference never copies an old total. Revalidation covers the original report digest and the latest approval decisions. Competing reports and changed approvals during a matching scan prevented stale publication.
* `engine/certificate.py`, Studio's `types/studio.ts` and `Step4TransferReport.tsx` show unresolved failures beside independently observed values. The existing SQLite history, manager, HTTP and replay paths consume the same published report. No new service, database migration or runtime setting is required.
* `tests/unit/test_partial_verification.py` and `frontend/src/__tests__/studio.test.tsx` cover rotation across three targets, alternating fields, shared keys scoped by source, interruption, restart and recovery. A hidden key had permitted a pass. A duplicate column and an intact but nonnumeric settlement could each hide a sibling mismatch. The checks now withhold only unsupported observations. A financial disagreement before an interrupted shared scan survives the next unavailable read. The frozen financial result is replaced with a copy. After full correction the three-target case verified, then correctly reported unavailable access alone and failed again on a new 10.04 discrepancy.
* Separate processes generated two ledgers and sealed certificates from the reference Git archive. One used two unitless fields and one combined a currency control with a unitless field. The current local API reopened both, detected a new 10.02 discrepancy alongside an inaccessible prior failure, retained the new failure across a change in access and verified after both fields were corrected. The six managed rechecks used six discoveries, probes and scans, with zero source calls and destination mutations. The original seals, decisions and events survived.

### Verification and limits

The focused numeric and financial suite passed all 192 tests, including historical one-cent and eighth-decimal discrepancies, held runs, Undo and interrupted publication. All 12 additional partial verification tests passed. A separate enumeration of three checks over three visits compared all 19,683 sequences of matches, failures and missing observations with an independent record of unresolved revisions. All 59,049 transitions agreed in both field orders.

`uv run pytest` passed all 1,599 tests in 764.07 seconds. `uv run ruff check src tests` passed. In `frontend/`, `pnpm typecheck`, `pnpm test` and `pnpm build` passed with 66 tests and four static pages. The existing nonfatal React `act` and jsdom navigation diagnostics remain.

Unitless totals cannot prove individual row equality or currency. A read can span multiple destination snapshots. Older unattributed failures require complete observations for their mapping. Retaining each revision consumes local disk space. The checks used isolated synthetic data and local transports.

## 2026-12-31 | M8.1 Slice 5A | Historical numeric verification

Local main, origin/main and live main started at `b1bde02398947f4c2e0704dfb50c36793fad5766`. The Slice 5 baseline recorded 1,506 backend tests and 53 Studio tests. FRD v3.41 archives the exact v3.40 document at Git blob `11d61f3d3ed64ed812fa7d96ea0c8b9d0b3a66d2`. M8.1 remains open.

### Reproduction and independent observations

Separate Python processes loaded verified Git archives of Slice 4 (`742c6812c174122f13a425b37f624fc40e4420b0`) and Slice 5. Each case used its own local SQLite databases and staging directory. A single inserted row had a unitless amount check. A destination trigger changed its stored text. Direct queries checked both physical databases and an unrelated pre-existing row. The original Slice 4 ledgers and stages were retained. Only copies were reopened.

| Submitted text | Stored text | Slice 4 | Slice 5 on open | Fresh Slice 5 | Current view on open | Two explicit rechecks |
| --- | --- | --- | --- | --- | --- | --- |
| `9007199254740992.01` | `9007199254740992.02` | Passed | Verified | Failed | Unavailable | Failed twice |
| `1.00000001` | `1.00000002` | Passed | Verified | Failed | Unavailable | Failed twice |

Before the change, opening either old run produced a verified manager summary, a newly sealed verified certificate and a 100% match in HTML. Repeating the run detected the mismatch, but replay still included the earlier pass and completion beside the failure. Opening now retains complete execution and one independently observed row, withholds both sums and reports unavailable verification with a reason. Viewing and exporting require no endpoint access.

Each of the four explicit checks ran in a separate process with zero source discoveries, zero source reads, one destination discovery, one key probe, one field scan and zero destination mutations. Direct queries confirmed the same stored values and the untouched unrelated row. Read-only comparisons found identical source and stage files, original report bytes and timestamps, approval records, gate artifacts, crosswalks, write intents, receipts and execution scopes. All five original events survived each case. Each check appended one parity failure and one terminal failure. Only the latest pair appeared in current replay. Independently recomputed digests matched both replacement reports.

An additional check copied only the original ledger for each case. No source or staging copy was available. SQLite enforced `query_only` at the destination and an authorizer rejected mutation attempts. Both rechecks detected the drift with the same read counts, no attempted writes and unchanged destination file hashes.

An isolated certificate check blocked network connections and all SQLite opens except the local state database. It loaded sealed documents issued by the archived Slice 5 code. Their original bodies and seals still verified after current HTML and native PDF rendering withheld the unsupported match. Both new certificates passed a separate digest calculation.

A second SQLite experiment summed signed values at scale 38 with an independent integer calculation. All 10,007 scoped rows matched across two destination pages. Changing the final scoped row by one unit at the 38th decimal place then failed verification. Each repeat used one probe and one field scan, with no source access. Destination file hashes stayed identical across each read. An unrelated nonnumeric row was ignored and retained.

### Implementation and challenges

* `engine/numeric.py`, `reconcile.py`, `execution.py`, `state.py`, `financial.py` and `repair.py` separate arithmetic provenance from key coverage, bind final canonical amounts and check retained approvals. Legacy expectations require a reproducible submission digest. A 5,001-row compact run exposed a whole-number total beyond the safe browser integer range. Decimal strings now preserve those digits through export.
* `engine/runner.py`, `connectors/identity.py` and `api/manager.py` route repeated numeric verification before source discovery. The checks freeze retained totals, restrict reads to approved, currently readable fields and revalidate evidence after intervening ledger changes. Deleting an approval or replacing a payload during a matching scan produced no new pass. Missing reports and interrupted histories could previously re-enter source discovery. A read limitation could erase a prior failure. The regression cases now preserve the prior evidence and avoid dispatch.
* A destination discovery timeout exposed another way to replay a completion beside a transfer failure. The direct and background paths had treated an aborted recheck as failed execution. Both now surface the request error without replacing the report or adding a transfer event. Four regression cases cover interrupted requests and subsequent retries against old and current reports.
* `hitl/ledger.py`, `engine/state.py`, `api/app.py` and `engine/certificate.py` preserve report history and filter current results by durable revision. Reconnect tests replaced the verdict during WebSocket acceptance and replay. Other checks stopped publication after saving a report, reused timestamps and started replay after an old parity event. Direct SQLite readers now initialize the same publication view, respect pending review and retire verification after Undo. A missing repair decision withdraws the affected claim.
* The full suite exposed an overstrict check after an approved parent repair. The connector could prove the keys during the original scan but lacked a persistent resource address. Numeric receipts now bind the destination key contract. The fresh observation remains valid, while later reads still require an address. A separate experiment swapped receipts across two databases with identical run IDs, selectors and amounts. Both ledgers withdrew verification across two reopens each, with no connector calls during rechecks and no change to either endpoint file.
* Studio types, `Step4TransferReport.tsx` and `liveClient.ts` keep a delayed summary, a cached event or a mismatched JSON and HTML pair from restoring an old pass. If a replacement event arrives but refreshing the summary fails, Studio withdraws the old preview and downloads. It also refreshes on a terminal event if the parity frame was missed. `Step3CleanReview.tsx` and `StudioWorkspace.tsx` distinguish a new transfer from navigation back to a held report. Reopening and reconnecting leave repair proposals and approvals untouched.
* `tests/unit/test_numeric_history.py` and `frontend/src/__tests__/studio.test.tsx` exercise these cases offline without depending on Git history. Coverage includes count-only and write-only destinations, held records, exact currency checks alongside unitless checks and known failures.

### Verification and limits

At the root, `uv run pytest` passed all 1,575 tests in 702.95 seconds, including 69 numeric history cases. `uv run ruff check src tests` passed. In `frontend/`, `pnpm typecheck`, `pnpm test` and `pnpm build` passed. All 65 Studio tests passed across two files. The production build generated four static pages. The existing nonfatal React `act` and jsdom navigation diagnostics remain.

Unitless totals cannot establish individual pair equality, currency, or precision already lost before submission. Historical compact, merged or relationship records can lack the inputs to validate a submission. These remain unavailable unless retained evidence supports a new observation. Reads can span more than one destination snapshot. The existing key index scales with scoped identities. Retaining report revisions requires local disk space. No client system or external benchmark was used.

## 2026-12-31 | M8.1 Slice 5 | Exact financial reconciliation by currency

The starting local main, origin/main and live main all resolved to `742c6812c174122f13a425b37f624fc40e4420b0`. The previous baseline recorded 1,395 backend and 48 Studio passes. FRD v3.40 preserves v3.39 at Git blob `53e7b5b0beda0a3b641c44f2d57d9b00987ce91c`. M8.1 remains open.

### Reproduction and physical results

Four two-row SQLite transfers used separate source and destination databases, a pre-existing unrelated row and a destination trigger. Each old run used `numeric_reconcile_fields`. Each new run selected the mapped amount, scale, precision and stored currency. Direct queries checked the actual rows independently of the connector responses.

| Destination change | Incorrect stored rows | Baseline | With approved controls |
| --- | ---: | --- | --- |
| One cent added above the exact binary integer boundary | 1 | Completed and passed | Failed |
| One unit added at the eighth decimal place | 1 | Completed and passed | Failed |
| Opposing one-cent changes within one currency | 2 | Completed and passed | Failed |
| Equal amounts exchanged between two currencies | 2 | Completed and passed | Failed |

The last two cases keep the same totals within every currency. Comparing each settled pair catches both errors. Independent HTTP tests used a declarative profile and an isolated SQLite store behind the transport. A successful response could echo the request while the stored amount differed. The subsequent read exposed the change. An ID count or unavailable read withheld amount verification. Every run retained the unrelated destination row.

### Design and recovery

* `schema/ir.py`, `engine/field_binding.py`, `api/models.py` and `api/manager.py` bind controls through compilation, preview, edits and schema review. The empty option serializes away to preserve unconfigured hashes. Controlled mappings exclude row samples from compilation. Studio types, `liveClient.ts`, `FinancialControls.tsx` and `Step2MatchFields.tsx` preserve explicit choices and stop on a changed or missing financial binding.
* `strict_json.py`, `schema/arrow_codec.py`, the SQL and file upload connectors, `hygiene/normalize.py` and `engine/transform.py` retain exact input before inference or cleanup. `engine/financial.py` converts bounded decimals to scaled integers. Addition can exceed the individual precision. This keeps the existing connector interface and ordinary field types. The receiving fields must be writable non-key text. Binary approximations, unsupported conversions, invalid units and out-of-range projected values cannot authorize a write.
* `engine/runner.py`, `state.py`, `execution.py`, `repair.py` and `self_heal.py` bind the policy and published payload, including compact successes and final Gate 4 replacements. `reconcile.py` joins bounded Arrow batches of canonical settlements to the independent keyed destination scan in disk-backed DuckDB. Aliases, excluded inputs, holds and relationship patches add no extra amounts. Legacy numeric checks continue to compare unitless aggregates.
* `hitl/ledger.py`, `engine/certificate.py` and `Step4TransferReport.tsx` show exact strings, per-unit counts, coverage, mismatch reasons and unavailable observations. A failed check has priority over missing observations. A completed write-only transfer has no verification credit. Current views withhold unsupported observations while stored reports and events remain available for audit.

`tests/unit/test_financial.py` and `frontend/src/__tests__/studio.test.tsx` exercise ordinary and atomic dispatch, independent storage, both shared-source orders, filtered and merged rows, updates, deferred references, Undo, approval changes, compact payloads at 5,000 and 5,001 rows, interruption and approved repair. The API test recomputes the certificate digest and checks the HTML and native PDF. Further probes exposed a submission echo, later-page schema drift, a timeout after an observed mismatch, stale approval after a repair and a superseded completion event. The fixed cases retain known failures and withhold unsupported totals. A 10,002-row transfer exceeded 38 digits in the total, then detected both a first-page cent change and a final-page overflow without another write.

An additional SQL run combined 5,001 compact successes with two confirmed refusals. A controlled test supplied two explicit Gate 4 corrections, one changing the amount and one changing the currency. One batch published the two repairs. Reopening verified 5,003 records with no writes. Changing one repaired cent then produced one mismatch with no writes. Undo removed the owned records and retained the unrelated row. Independent CSV and workbook reads preserved a negative high-precision amount, a zero and a 38-digit amount before and after reopening the ledger.

A separate seeded integer oracle checked all 10,007 physical records in a two-field run with five stored currencies and one fixed unit. It generated signed values directly from integers at scales 18 and zero. Opposite changes of one unit at the eighteenth decimal place kept all six totals equal. The verifier and the independent row comparison both found two errors. A malformed unrelated row stayed untouched. Neither reopen issued a write.

A separate atomic graph used a local declarative profile with capacity set to 5,100 for this test. One request delivered 5,003 self-referencing records to an isolated SQL store. The transport returned the receipts in reverse order. An independent integer comparison and the certificate both verified all records at scale 38 on initial delivery and reopen. Opposite one-unit changes at that scale then failed two pairs while each currency total and count stayed equal. All three visits used one destination field scan each. There was no second graph request.

Another test changed only the amount source column between schema approval and the first write. An automatic resume had accepted that substitution. The full approved mapping now remains frozen, including input columns and explicit picklist replacements. The same substitution stopped with zero dispatches and the original approval intact. With controls absent, a separate shared transfer against both revisions produced identical mapping, gate, stage, execution, migration and write-ahead log digests.

Workbook tests paired a large decimal stored as text with a binary number in the same column. Type inference had discarded the exact text, and preview had accepted a binary number formatted as text. Both display formats now produce the same preview and physical result. Only the original text amount was written. A separate merge check found both source amounts in the returned sample. Gate 2 now binds the original proposal by digest and exposes the decision without the financial samples.

A partial transfer held one row and delivered another. Removing a publication, report snapshot or any of the three approvals left the successful subset marked verified. Reopened reports, event replay and certificates now withdraw that claim together while retaining the hold and original report. Testing an interruption between saving a failed report and emitting its event exposed an older completion on reconnect. Replay now checks the current report digest, including when the cursor falls just after the old parity event.

Losing a hygiene or execution decision between Gate 4 approval and repair had allowed a write. Repeating each case after the fix dispatched nothing. Missing schema evidence no longer exposes a quarantined payload. Four whole-batch exception tests covered bulk refusal, expired credentials, timeout and unexpected failure. Rejected requests kept their refusal evidence. An exception after commit left one physical row and no repeat write. The returned errors, summaries and events contained no adapter response bodies.

### Local performance

`tests/unit/benchmark_financial.py` used two physical source tables of 6,001 rows each with overlapping source IDs, distinct destination keys and two currencies. Every measurement verified the 12,002 delivered rows and one unrelated destination row. The independent oracle used integer minor units. Five fresh processes per configuration measured median elapsed seconds, with fixture setup outside the timer. Separate traced runs measured peak Python allocations. Sizes use MiB. Ledger sizes include SQLite side files.

| Configuration | Initial s | Reopen s | Python peak initial / reopen | Ledger initial / reopen |
| --- | ---: | ---: | ---: | ---: |
| Baseline unitless | 2.4951 | 0.7133 | 18.81 / 6.84 | 6.27 / 6.31 |
| Current unitless | 2.5945 | 0.7622 | 18.93 / 7.47 | 6.28 / 6.32 |
| Current exact | 2.9717 | 1.3364 | 19.77 / 7.50 | 7.13 / 7.18 |

Each initial transfer read the two sources once each, dispatched two batches of 6,001 with two bulk settlements, and scanned the destination once with zero separate key probes. Each reopen used one destination scan, zero source reads and zero writes. The retained stage measured 2.26 MiB in every case. The unitless checks took 4.0% longer initially and 6.9% longer on reopen than the baseline. With the additional approval and event checks, exact verification added 19.1% initially and 87.4% on reopen relative to baseline. Recovery validates retained publications and pairs them with fresh observations. Reusing the publication view removed two redundant joins and lets history validation check retained digests without decoding row bodies again. The memory figures exclude native allocations. The existing identity index scales with key count and atomic groups retain their existing size limits. Remote latency and vendor storage guarantees were outside this local benchmark.

### Verification

The first full run passed 1,447 tests before the additional challenges. A later run passed 1,477 and failed one existing compatibility test. Restricting all entity mapping extensions had rejected unrelated legacy metadata. Restoring the existing metadata behavior while keeping financial controls strict fixed the original test. Catalog tests also required pre-dispatch rejection of compound fields, reference fields, hidden inputs and non-writable destinations. A full run then passed 1,490 tests including both workbook variants. The additional evidence, repair, privacy and merge challenges added 16 regression cases after that run.

Final checks all exited 0. From the repository root, `uv run pytest` passed 1,506 tests in 652.99 seconds, including all 111 financial cases. `uv run ruff check src tests` passed. In `frontend/`, `pnpm typecheck` passed, `pnpm test` passed 53 tests in two files and `pnpm build` generated four static pages. The frontend tests emitted the existing nonfatal React `act` and jsdom navigation warnings.

## 2026-12-30 | M8.1 Slice 4 | Shared-Target Execution Closure

Local HEAD, main, origin/main and an independent live main query agreed on `5037cd9fcefdeab2eb6af7e6c10280764ac46a43`. The supplied `tests/unit/test_shared_target_review.py` was the only untracked file and retains Git blob `98cf07da5801d4511d057be7af71a5b8b51d3706`. FRD v3.39 archives the exact v3.38 document at Git blob `8b744833254966defbb9f2a5adc307fba1c03ad3`. The preceding full suite recorded 1,322 backend and 46 frontend passes. Deployment requirements, dependencies and financial rules are unchanged.

### Phase 0 and physical evidence

Separate SQLite source tables held East ID 1 and West ID 2 or 1. The physical destination started with Z / unrelated. A production YAML profile used an isolated HTTP transport. Each POST inserted the submitted code and returned HTTP 201 and its stored key. Every case ran twice across reopened connectors and persistent state. The unchanged review suite initially passed all eight single-source controls and failed all eight shared cases. Reversal changed the omitted mapping.

| Approved sources | Original physical IDs | Original result after both attempts | Corrected result after both attempts |
| --- | --- | --- | --- |
| East alone or West alone | A,Z or B,Z | One POST and one settled record | One POST and one settled record |
| East then West | A,Z | One POST, one success | A,B,Z with two POSTs and two successes |
| West then East | B,Z | One POST, one success | A,B,Z with two POSTs and two successes |

Gate 1 retained both mappings. Each raw count was one. A single target phase looked up only the first mapping. Only that source had a write intent, canonical publication, successful record and creation entry. Readable runs failed after a partial write. Write-only runs emitted completion with unavailable verification. Neither dispatched the second source on restart. Native SQL against a separate SQLite destination also failed in both orders and retained only the first row and Z.

Corrected runs retained exactly A / east, B / west and Z / unrelated. Each source has its own settled intent, canonical crosswalk and creation owner. Readable observations cover one row per mapping. Write-only observations remain null with verification unavailable. Deliberately dropping a mapping, a phase, a projected row or deferred work prevents completion. Direct and managed paths expose incomplete execution separately from a failed readback. Current events, summaries, Studio and assurance reports withhold unsupported success.

### Design and recovery

* `schema/ir.py`, `engine/planner.py`, `engine/runner.py` and `preflight/blast_radius.py` retain target dependency order and bind each phase to all approved sources. Siblings serialize within a resource. Independent waves retain their concurrency. Source-specific idempotency in `bulk_resilience.py` separates otherwise identical submissions.
* `engine/execution.py` and `state.py` freeze canonical membership before dispatch and compare sorted, bounded identity streams with bulk SQLite publication and hold evidence. The intent join uses all primary-key columns. Cyclic work also checks that supplied references have an intent or a hold. A fresh visit is required even for an empty or previously settled source. `reconcile.py` records execution and observation separately and streams shared destination rows once for per-source membership.
* `relationships.py`, `cycle_patch.py`, `repair.py` and `self_heal.py` use the source namespace for parent and alias resolution, repair and replay. Ambiguous supplied references stay held. The connector base, YAML and OData drivers correlate shared atomic groups without exposing internal references as source IDs. File export exposes hidden selectors only to verification.
* `hitl/ledger.py`, `engine/certificate.py`, API manager and models, hygiene readiness, Studio types and steps 3 and 4 preserve the source on fixes and project incomplete histories safely. `test_shared_execution.py`, the supplied suite and Studio tests cover physical outcomes, omission, alternate-key collisions, filtering, aliases, rejection, repair, cancellation, process exit, duplicate creation, updates, export, graph and cursor evidence.

All eight preserved v3.38 shared YAML histories, including four false write-only completions, opened as failed with incomplete execution in the manager and certificate. Opening the copies left the destinations unchanged. Explicit resume dispatched only B after East or A after West. A second restart sent no writes. For each history two Undo attempts removed A and B once in total, recorded two compensations and preserved Z. Replaying all 16 histories with the final completion events hidden also withheld the four stale write-only parity successes and preserved the single-source controls. The native SQL histories also recovered both rows in both orders and verified again without a third creation. A process exit inside the second settlement left East settled and West dispatching despite both physical rows existing. Reopening held replay and Undo.

The old Gate 3 list and last-source estimate are recognized only when the rest of the risk assessment agrees. An independently discovered blocking trigger on resume stopped all dispatch. Removing settlement rows and progress events together once caused a retry of both inputs. Recovery now checks the first source of each target against the preserved report. A lost alias, intent, receipt, record or canonical publication withholds success from the current views even when the original report remains intact. SQLite change counters invalidate cached evidence across connections.

A missing intent alone cannot establish non-dispatch on damaged storage. Recovery requires compatible original evidence, retained staging and a trustworthy write-ahead history. Earlier ledgers lack the new stage-content digests. Changed approvals, missing or contradictory publications and unresolved effects require review. Old audit data stays available. Automatic Undo requires independently supported creations and owned patches. Shared selectors with competing creation claims or updates cannot authorize deletion. Indivisible graph requests retain their existing memory and endpoint limits. Incompatible supplied shapes hold the group. A source namespace still requires one unambiguous mapping.

### Local performance

`tests/unit/benchmark_shared_execution.py` used separate physical SQLite databases with the native SQL connector. Each timed pair ran the approved revision and the working implementation in fresh Python processes, reversing order on the second of three rounds. The tables show median elapsed seconds. An additional process per case measured peak traced Python allocations. The 72 results include retained baseline traces and original failing cases. Each process verified the loaded source path, physical counts, run state and destination sentinel where applicable. Fixture preparation and initial interrupted execution were outside timing. These are local execution costs. No network latency was measured.

Every dispatch had one bulk intent begin and one bulk settlement. Read counts show collection scans / scoped existence checks. Physical Item totals include the unrelated Z. The mixed test merged one of three parents, resolved the approved alias, excluded 1,000 of 10,000 children and blocked 1,000. Both revisions retained two parents and exactly 8,000 linked children in review. The other rows below completed. The split controls executed two independent single-source run IDs against one destination and ledger. Each had the same writes as a complete shared run. Restart reopened the connectors and ledger after the first 10,000 settlements and timed only recovery.

| Workload | Baseline s | Current s | Change | Physical rows | Rows dispatched | Batches | Reads | Python peak MiB old / new | Stage MiB each | Ledger MiB old / new |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Single 10k | 1.8751 | 1.9464 | +3.80% | 10,001 | 10,000 | 1 | 0 / 1 | 27.51 / 27.51 | 1.76 | 5.13 / 5.21 |
| Single 100k | 17.5149 | 18.0360 | +2.98% | 100,001 | 100,000 | 10 | 0 / 1 | 39.79 / 39.80 | 3.01 | 48.15 / 48.86 |
| Mixed | 1.7205 | 1.7811 | +3.52% | 2 + 8,000 | 8,002 | 2 | 1 / 2 | 23.42 / 23.43 | 2.26 | 4.02 / 4.06 |
| Split, distinct IDs | 3.6978 | 3.8268 | +3.49% | 20,001 | 20,000 | 2 | 0 / 2 | 27.97 / 27.98 | 3.52 | 10.50 / 10.61 |
| Split, equal IDs | 3.6324 | 3.8636 | +6.36% | 20,001 | 20,000 | 2 | 0 / 2 | 27.95 / 27.96 | 3.52 | 10.42 / 10.51 |
| Split restart | 2.1643 | 2.2406 | +3.53% | 20,001 | 10,000 | 1 | 0 / 2 | 27.15 / 27.33 | 3.52 | 10.42 / 10.51 |

The following rows separate observed failures from complete work. A failed baseline left half the migration missing. Its elapsed time provides no measure of overhead.

| Shared run, 10k per source | Result | Seconds | Physical rows | Rows dispatched | Batches | Reads | Peak MiB | Stage MiB | Ledger MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Baseline, distinct IDs | Failed | 2.0260 | 10,001 | 10,000 | 1 | 1 / 1 | 27.56 | 2.26 | 5.14 |
| Current, distinct IDs | Completed | 3.7864 | 20,001 | 20,000 | 2 | 1 / 0 | 27.89 | 2.26 | 10.01 |
| Baseline, equal IDs | Failed | 2.1630 | 10,001 | 10,000 | 1 | 1 / 1 | 27.56 | 2.26 | 5.14 |
| Current, equal IDs | Completed | 3.7749 | 20,001 | 20,000 | 2 | 1 / 0 | 27.87 | 2.26 | 9.94 |
| Baseline restart | Failed | 0.3690 | 10,001 | 0 | 0 | 1 / 1 | 7.36 | 2.26 | 5.14 |
| Current restart | Completed | 2.1172 | 20,001 | 10,000 | 1 | 1 / 0 | 27.09 | 2.26 | 9.95 |

Against the complete baseline split controls, current shared execution took 2.40% more time for distinct IDs, 3.92% more for equal IDs and 2.18% less for restart. Shared execution pays for staged content digests and publication checks, and saves a separate run and a second destination read. Split controls also include two separate approval sequences. Single-source runs avoid the shared content digest. The 100k median increased by 0.52 s and the ledger grew by 0.71 MiB. Tracing excludes native Arrow, DuckDB and operating system allocations. Stage size measures retained DuckDB files after execution. Temporary peak disk use can be higher. Three pairs establish local costs only.

A separate SQLite trace reopened shared ledgers with 20 and 20,000 canonical records. The initial state read used 12 statements at both sizes. Five rounds of state, report and event reads plus certificate generation shared one bulk publication join. Removing a single intent through another connection caused a second join and withdrew completion. The number of statements is bounded. The join still examines the published rows.

After strengthening the recovery checks, eight more fresh processes paired the final shared restart directly with the complete baseline split restart. Three untraced pairs gave medians of 2.1102 s and 2.0908 s respectively (+0.93%). Each sent only the remaining 10,000 rows in one batch, with one intent begin and settlement, and ended with 20,001 physical rows. The shared restart scanned the destination once. The split control issued two scoped checks. Separate traces measured 27.09 / 27.15 MiB of peak Python allocations, 2.26 / 3.52 MiB of retained staging and 9.95 / 10.42 MiB of ledger storage. This comparison supersedes the restart comparison above for the final recovery path.

### Final verification on 2026-12-31

During development, the 100k regression exposed a partial index lookup on the intent join. Adding the operation predicate restored use of all five key columns. Seven older patch controls also required compatibility with unscoped, uniquely matched single-source creations. The first full run had five failures across cached merge lineage, parity for the acknowledged subset of a held transfer and the Pass 2 summary shape. The fixes preserved the original assertions. A subsequent run passed 1,392 tests. The final suite below includes the additional recovery and reporting cases.

| Check | Result | Exit |
| --- | --- | ---: |
| `uv run pytest -q --tb=short` | 1,395 passed in 600.88 s | 0 |
| `uv run ruff check src tests` | Passed | 0 |
| `pnpm.cmd typecheck` in frontend | Passed | 0 |
| `pnpm.cmd test` in frontend | 48 passed in two files | 0 |
| `pnpm.cmd build` in frontend | Production build and four static pages generated | 0 |
| `git diff --check` | Passed | 0 |
| `git diff --cached --check` | Passed | 0 |

The backend total includes all 16 supplied shared-target cases, 57 additional shared execution cases and the 21 previous independent Slice 4 cases. The frontend tests emitted nonfatal React `act` and jsdom navigation diagnostics. Staged file review confirmed the supplied test and the v3.38 archive match their original Git blobs. No deployment changes were needed.

## 2026-12-30 | M8.1 Slice 4 Targeted Closure | Bulk receipts and destination coverage

HEAD, main, origin/main and independent live main agreed on `81f1f1e4350068266444ce9c6e2d365da02ac984`. Only the two supplied review suites were untracked. FRD v3.38 archives v3.37 at Git blob `1b364229593bfd76b9953a14845094c93ae37c27`. Deployment settings, dependencies and financial rules are unchanged.

### Phase 0 and physical evidence

The supplied tests on that commit gave 12 failures and four controls for CSV and two failures and three controls for cursor readback (combined exit 1). Each run used the migration runner, Arrow, disk-backed DuckDB, file SQLite state, isolated HTTP and an independent SQLite destination. The table uses A-space for the two-character TEXT key ending in one ASCII space. Both readable and write-only profiles ran each case. Every job sent POST, PUT and PATCH followed by polling and result reads. The old destination contained A with code old. PATCH added the listed key with code fresh.

| CSV case | Added | Original claim and DELETE | Original rows left | Corrected DELETE | Corrected rows left |
| --- | --- | --- | --- | --- | --- |
| Plain | B | B | A | B | A |
| Quoted space | A-space | A-space | A | A-space | A |
| Bare space | A-space | A | A-space | A-space | A |
| Repeated ID B,A | B | A | B | None | A and B |
| Repeated ID A,B | B | B | A | None | A and B |
| Repeated created false,true | B | B | A | None | A and B |
| Extra cell | B | Exception | A and B | None | A and B |
| Open quote | B | A | B | None | A and B |

The original extra-cell cases raised validation errors after remote execution and left FAILED, DISPATCHING, no WAL and no report. The other original cases returned COMPLETED with one CREATED entry. Readable cases passed parity after a collection GET, even when the key pointed to the old row. Write-only cases returned UNAVAILABLE. Each first Undo marked COMPENSATED and VERIFIED and returned ROLLED_BACK. Each reopened second Undo repeated that state without another DELETE.

The corrected valid cases kept those completion and verification semantics with exact keys. All ten ambiguous cases persisted UNCERTAIN, one UNRESOLVED entry, zero crosswalk keys and FAILED parity. Both attempts stayed in QUARANTINE_REVIEW with no DELETE. Separate SQLite inspection checked actual rows, intents, ownership, reports and WAL.

One GraphQL mutation acknowledged A and B. A separate deletion removed absent keys before the first cursor observation. The destination stayed static. A,B and B,A verified with two physical rows in both versions. A alone failed with one. A,A and B,B originally returned COMPLETED, VERIFIED, passed and two rows with just one physical key. Both now return FAILED with one observed identity and a missing-key diagnostic. The supplied files passed all 21 cases unchanged (exit 0).

### Design and recovery

* `connectors/yaml_spec.py` validates the complete stream before correlation. Structural ambiguity holds a job chunk. Independent chunks and uniquely correlated siblings retain their own outcomes. A separate writer round trip preserved all fields in 20,000 randomized rows under minimal and full quoting. Windows-1252 and UTF-16 controls also passed. Tests cover duplicate metadata and correlation headers, invalid bytes, inconsistent widths, empty streams, embedded newlines, commas, escaped quotes, failed jobs and contradictory outcomes.
* `connectors/identity.py`, `yaml_spec.py`, `openapi.py`, `odata.py` and `engine/reconcile.py` track exact membership across pages. One flag per expected key replaces the collection membership set. Any repetition disqualifies the target for sums and relationship evidence. DuckDB semi joins isolate shared mappings. A focused test caught an unfinished DuckDB count result before the next registration. Consuming that result fixed the multi-mapping path.
* `engine/state.py`, `hitl/ledger.py`, `engine/runner.py`, `engine/certificate.py` and Studio's `Step4TransferReport.tsx` carry evidence into restart, events, manager views and assurance outputs. Failed parity cannot display a rounded 100% match. The two independent suites, `test_receipt_coverage.py` and `studio.test.tsx` cover the changes. A spawned process exited inside settlement before commit. Neither result leaked into the WAL, both intents remained dispatching, and replay and Undo were blocked.
* Before editing production code, saved the real pre-Undo claim for A, the compensated claim after A was deleted and the false A,A report. Reopened copies with corrected code twice in separate processes. Runner and manager blocked both YAML histories with zero verified credit. Pending storage still held A and A-space. Previously damaged storage still held A-space alone. The historical GraphQL execution remained recorded as completed with only A present. Its current verification became UNAVAILABLE. Raw reports and WAL evidence remained intact.
* Old YAML fingerprints cannot distinguish a bulk CSV receipt from a single-resource receipt. A replacement profile cannot remove that uncertainty. Unmarked YAML operations require review, including otherwise valid ones. Unrelated protocols retain their Undo bindings. A real baseline SQL run preserved verified parity when reopened. Undo removed both new rows and retained the pre-existing row across two fresh processes. Count-only page history cannot identify which key was absent. The projection retains independently proven checks. Recovery of deleted records requires separate backups or destination audit history. Independent reads can observe different snapshots. Exhausting all pages can require additional reads after early matches.

### Paired measurements

Identical local harnesses asserted module paths under the approved Git archive or the working source tree in fresh processes. Pairs below show baseline / corrected. Untraced times are medians of five runs per version. One separate run per version measured elapsed time and peak Python allocations with tracemalloc. These peaks exclude native Arrow and DuckDB memory, process overhead and fixture setup.

| Workload and size | Median ms | Traced ms | Python peak MiB | Requests / ledger reads |
| --- | --- | --- | --- | --- |
| CSV parse 1,000 | 8.3 / 8.2 | 40.0 / 42.5 | 1.78 / 1.76 | 0 / 0 |
| CSV parse 10,000 | 106.7 / 105.5 | 429.8 / 493.7 | 17.59 / 17.44 | 0 / 0 |
| Ordered 10,000 | 73.9 / 74.4 | 122.4 / 123.1 | 3.16 / 2.28 | 1 / 1 |
| Reverse 10,000 | 61.0 / 63.3 | 102.8 / 114.3 | 3.16 / 2.27 | 1 / 1 |
| Repeated 10,000 | 95.2 / 69.6 | 167.4 / 118.7 | 2.00 / 2.00 | 10 / 1 |
| One missing 10,000 | 63.7 / 59.9 | 119.2 / 116.1 | 3.16 / 2.27 | 1 / 1 |
| Ordered 100,000 | 319.2 / 313.2 | 867.0 / 825.6 | 20.81 / 20.81 | 10 / 1 |
| Reverse 100,000 | 308.1 / 312.8 | 817.6 / 823.0 | 20.81 / 20.81 | 10 / 1 |
| Repeated 100,000 | 310.7 / 259.8 | 759.6 / 695.5 | 20.81 / 20.81 | 10 / 1 |
| One missing 100,000 | 326.1 / 320.0 | 777.7 / 838.3 | 20.81 / 20.81 | 10 / 1 |
| CSV job 1,000 | 99.2 / 98.0 | 240.7 / 246.7 | 2.53 / 2.51 | 6 / 5 |
| CSV job 10,000 | 932.1 / 923.9 | 2312.8 / 2375.6 | 22.93 / 22.93 | 6 / 15 |

CSV parse covers response decoding and correlation with no I/O. CSV job covers intent registration, YAML dispatch through an isolated HTTP transport, SQLite insertion at close, both streams and atomic settlement. The request and ledger columns count HTTP calls and SELECT or WITH statements for the job. Both versions published all 1,000 or 10,000 distinct keys and preserved the independent old record. Neither CSV path needs DuckDB staging.

Verification used SQLite-backed Arrow pages of up to 10,000 IDs and the production reconciler. Request counts here mean local pages delivered, with one bulk succeeded-ID query per workload and no HTTP calls or destination mutations. Ordered and reverse passed with all keys. Missing runs read 9,999 or 99,999 physical keys and failed. Ten passes over 1,000 or 10,000 physical keys produced 10,000 or 100,000 observations. Baseline passed at the inflated count. Corrected reports failed at the distinct count. Closed DuckDB files before cleanup were 536,576 bytes for the smaller workloads and both repeated workloads, 798,720 bytes for the other large workloads in both versions.

The first two pairs included spikes on both sides, including a 568 ms corrected reverse scan and a 263 ms baseline small ordered scan. Three additional pairs brought the large reverse median within 2% of baseline. The traced large parser sample cost about 15% more time, while untraced parsing and whole-job medians did not regress. Duplicate-heavy scans stage fewer rows. These local measurements exclude network latency and cannot predict remote page costs.

### Verification

The first complete backend run had 1,321 passes and one failure (exit 1). Isolating `test_async_retry_preserves_prior_job_and_blocks_uncorrelated_success` reproduced the failure. A legitimate header-only companion echoed the submitted key with a different error label. Permit that empty stream while requiring the result column when rows exist. The retry control and 45 additional cases then passed. The final complete sequence used the corrected production and test tree.

| Check | Result | Exit |
| --- | --- | --- |
| `uv run pytest -q --tb=short` | 1,322 passed in 540.72 s | 0 |
| `uv run ruff check src tests` | Clean | 0 |
| `pnpm.cmd typecheck` | Clean | 0 |
| `pnpm.cmd test` | 46 passed in two files | 0 |
| `pnpm.cmd build` | Four static pages | 0 |
| `git diff --check` | Clean | 0 |
| `git diff --cached --check` | Clean, including the byte-identical v3.37 archive | 0 |

Frontend tests retained non-failing React act warnings and jsdom navigation diagnostics. Git reported Windows LF to CRLF conversion notices.

## 2026-12-30 | M8.1 Slice 4 Closure | Lossless identities and unavailable verification

Started on clean `main`. Local HEAD, origin/main and independently queried live main matched `2e469a1dfe7eb80758ff193e08b1d121da9bb07b`. The original FRD and the v3.36 archive have Git blob `70ccdb3a7668b938f7c51a7d3cdadabb593bf5e4`. The optional independent test file was absent. The new `tests/unit/test_yaml_undo_key.py` used the production runner, SQL source, Arrow batches, isolated HTTP service, independent SQLite destination and a reopened file ledger and connector for each Undo.

### Phase 0 and physical results

The first 13 cases on the approved tree produced seven failures and six passing controls (exit 1). A POST inserted (8, fresh) alongside (7, old). With a declared read there was one GET after the POST on the baseline. Without a read there was none. Each line below ran both ways. Paths list DELETE requests in dispatch order.

| Receipt | Route | Baseline requests | Corrected requests | Baseline rows left | Corrected rows left |
| --- | --- | --- | --- | --- | --- |
| 007 | Individual | /Item/007 | None | (8, fresh) | (7, old), (8, fresh) |
| 007 | Batch | /bulk?ids=007 | None | (8, fresh) | (7, old), (8, fresh) |
| 007 | Empty 405 | /bulk?ids=007 then /Item/007 | None | (8, fresh) | (7, old), (8, fresh) |
| 8 | Individual | /Item/8 | /Item/8 | (7, old) | (7, old) |
| 8 | Batch | /bulk?ids=8 | /bulk?ids=8 | (7, old) | (7, old) |
| 8 | Empty 405 | /bulk?ids=8 then /Item/8 | Same | (7, old) | (7, old) |

On the baseline, 007 failed parity with a read and falsely passed without it. All twelve attempts reported ROLLED_BACK. Corrected disputed cases made only the POST, persisted UNCERTAIN and UNRESOLVED without ownership, and stayed in QUARANTINE_REVIEW with zero credit. Canonical controls rolled back exactly one record. Reopening and repeating Undo sent no additional mutation in any case.

A separate write-only POST acknowledged 8 without persisting it. Only (7, old) existed. The baseline reported COMPLETED, expected 1, actual 1 and passed. The corrected result is COMPLETED with one acknowledged write, expected 1, actual null, UNAVAILABLE and passed false. The readable missing-row control observed zero and failed. Its otherwise valid creation evidence remained independently eligible for Undo.

### Recovery and implementation

A writer imported from the baseline Git archive created two real ledgers with original integer contracts. The pending ledger held CREATED, 007, APPLIED. The other had already deleted 7 via a 405 fallback and held CREATED, 007, COMPENSATED, VERIFIED. The corrected reader reported a blocked Undo on the first and FAILED with review guidance on the second. Two attempts on each sent no requests and earned zero credit. Both retained the original compensation entries and report. The pending destination kept 7 and 8. The previously damaged destination kept only 8. Review requires independent destination audit evidence or backups.

* `connectors/identity.py` compiles exact scalar and ordered structured checks with the existing schema converter. `engine/state.py` applies these before publication, alias release, atomic group claims, Gate 4 recovery, Undo and checkpoint credit. `engine/runner.py` checks historical publications before resumption. A missing resource cannot authorize compensation.
* `connectors/base.py` guards scoped compensation requests and preserves unavailable observations. `yaml_spec.py`, `openapi.py`, `odata.py`, `sql.py`, `graphql.py` and `mcp.py` retain protocol-specific selection and observation rules. File exports retain their hidden text selector. Review also reproduced bare JSON -0 decoding to the selector 0. `strict_json.py` now preserves its sign in receipt evidence for `http_receipts.py`, OData and MCP text results. Normal source and audit decoding are unchanged.
* `engine/reconcile.py` separates missing observations from measured counts and uses destination reads for scoped field checks. `hitl/ledger.py`, `api/manager.py`, `engine/certificate.py`, Studio types and `Step4TransferReport.tsx` keep acknowledged writes separate from destination parity. Reports without an availability marker remain intact in storage and appear unverified in current views. Tests in `test_destination_values.py`, `test_yaml_undo_key.py`, `test_repair_intent.py` and `studio.test.tsx` cover these boundaries, including decoded PDF streams.
* The FRD is now v3.37. Architecture documents the contract and recovery. Deployment, schema storage, external dependencies and currency policy are unchanged. Independent field reads can scan a collection and are not a shared remote snapshot. An internally consistent but wrong acknowledgement, prior key reuse or normalization upstream of the adapter may be undetectable. An Undo hold cannot repair historical damage.

### Compensation measurements

Eight fresh processes imported the archived baseline or working modules. Each seeded integer creations and successful records, reopened the ledger and dispatched YAML DELETE batches of at most 200 against separate SQLite storage. Mixed endpoints deleted even IDs and returned unverified errors for odd IDs. Every process asserted the exact remaining IDs, pending set, verified set and request sizes. Counts agreed in both versions. Times include Python allocation tracing. Peak values are Python allocations, excluding native storage and process overhead.

| Rows and policy | Left / verified | DELETEs | Ledger SELECTs / commits | Seconds baseline / corrected | Peak MiB baseline / corrected |
| --- | --- | --- | --- | --- | --- |
| 1,000 all | 0 / 1,000 | 5 | 38 / 15 | 0.4704 / 0.5026 | 3.61 / 3.61 |
| 1,000 mixed | 500 / 500 | 5 | 29 / 14 | 0.4133 / 0.4128 | 3.70 / 3.70 |
| 10,000 all | 0 / 10,000 | 50 | 128 / 105 | 4.5511 / 4.6771 | 28.36 / 28.36 |
| 10,000 mixed | 5,000 / 5,000 | 50 | 119 / 104 | 3.9602 / 4.0795 | 28.51 / 28.51 |

The static catalog required no remote probes or per-row reads. These single samples characterize the measured workloads only.

### Verification

The first focused check passed 287 tests with the write-only failure still open. Subsequent overlapping sets passed 270, 45, 38 and 105 cases, covering integration, relationship, graph, cyclic, repair, compensation, API and assurance behavior. All thirteen original regressions passed. Ten focused Studio tests passed. The complete `uv run pytest -q --tb=short` passed 1,248 tests in 522.88 seconds before the final receipt-only signed-zero check and eight additional cases. The latter eight passed independently. The final receipt, adapter, graph, retry, repair, cycle, compensation and cross-protocol run passed 599 tests in 141.64 seconds (exit 0). `uv run ruff check src tests`, `pnpm.cmd typecheck`, `pnpm.cmd test` (46 tests, two files) and `pnpm.cmd build` (four static pages) all exited 0. Frontend tests emitted non-fatal React act warnings.

## 2026-12-30 | M8.1 Slice 4 Corrective | Destination identity and current verification

Branch `main`, HEAD, origin/main and independently queried live main matched `c5d9c395a90570c8dfa1a5e906345e0ca7ab564f`. The v3.35 archive has the original Git blob `86ea3835ab0bf9edea37838356c7a0cfb6601e19`. The only initial worktree entry was the supplied combined `tests/unit/test_undo_identity.py`. Its Git hash remains `e45b8fd6094fcec8c9a3f0e7d745fbd54554604a`. The two separately named files were absent.

### Phase 0 and corrected effects

The unmodified combined tests failed seven cases and passed three controls on the approved baseline (exit 1). The fixture migrates from SQLite through Arrow into separate SQLite storage, using isolated transports for HTTP. The two cycle cases seed a durable settled creation and patch history. The corrected cycle fixture supplies original resource and key evidence before recording those writes. Every case reopens the file-backed ledger. Rows below are synthetic tuples of ID, code and optional parent. Operation counts cover external Undo mutations only.

| Case | Before Undo, also the corrected rows for blocked cases | Baseline mutations and remaining rows | Corrected mutations and verified / pending |
| --- | --- | --- | --- |
| Code lookup | (A,fresh), (B,A) | One DELETE /Item/A removed B, leaving (A,fresh) | Zero, 0 / 1 |
| Literal collision | (archived,fresh), (B,A) | One DELETE /Item/archived removed B, leaving (archived,fresh) | Zero, 0 / 1 |
| Integer parameter | (007,fresh), (7,A) | One DELETE /Item/007 removed 7, leaving (007,fresh) | Zero, 0 / 1 |
| Cyclic code lookup | (A,fresh,P), (B,A,Q), Parent P | PATCH /Item/A with `{"parent":null}`, DELETE /Item/A, DELETE /Parent/P. Only (A,fresh,P) remained, with no parent | Zero, 0 / 3, P retained |
| SQL key changed to code | (A,fresh), (B,A) | One DELETE WHERE code IN ('A') removed B, leaving (A,fresh) | Zero, 0 / 1 |
| Same change without a match | (A,fresh), (B,X) | Zero mutations, both remained, incorrect ABSENT | Zero, 0 / 1, no absence credit |
| Exact route | (A,fresh), (B,A) | One DELETE /Item/A, leaving (B,A) | Same, 1 / 0 |
| Exact cycle | (A,fresh,P), (B,A,Q), Parent P | Same three operations as the cyclic case, leaving (B,A,Q) and no P | Same, 3 / 0 |
| Unchanged SQL | (A,fresh), (B,unchanged) | One DELETE WHERE id IN ('A'), leaving (B,unchanged) | Same, 1 / 0 |

All nine baseline attempts reported ROLLED_BACK. The six corrected negative cases return to COMPLETED with an Undo issue, zero verified evidence and the pending counts shown. Unsupported resource operations are retryable once fixed. SQL drift requires destination review. All three positive controls remain ROLLED_BACK. The extra tests cover path and operation parameters, aliases, case, conflicting types, ambiguous routes, encoded keys and literals, endpoint replacement, tampered and missing authority, key order, composite and renamed keys, collation, absence, harmless additions and recovery.

For the tenth case one YAML batch DELETE /Item with IDs B,A removed (A,first), confirmed B's refusal and left (B,second). Reopening showed COMPLETED, ROLLBACK_PARTIAL, COMPENSATED=1 and SUCCEEDED=1 in both versions. Previously the summary returned the passed migration report and HTML claimed a 100% match. The historical report remains passed. The corrected summary and certificate have null current reconciliation and the renderers use a shared Undo review status. Explicit retry sent only B, left no rows and reported ROLLED_BACK without reviving the snapshot. A separate interruption between committed chunks preserved the verified sibling, blocked drift on restart and completed only after the original schema returned.

Five isolated processes checked the actual report text in HTML and the decoded PDF page streams. Migration showed 100% Match. The manager's mixed attempt and the next reader both showed Undo Requires Review. The successful retry and a final reader both showed Transfer Undone. No reader dispatched a request. All five exited 0.

An additional baseline writer created one pending ledger and one falsely completed SQL drift ledger. Two fresh corrective readers retained the APPLIED and COMPENSATED rows respectively. The first destination still contained A and B. The second still contained only A. The historical false completion was reported as FAILED with zero verified credit. No reader inferred a new contract or changed a destination. All three processes exited 0.

### Changes and limits

* `connectors/identity.py`, `base.py`, `engine/runner.py` and `state.py` project immutable resource contracts before execution, bind log entries on publication, compare the live address before compensation and include it in receipt membership and checkpoint evidence. The same write path covers atomic graphs, cyclic updates and repairs. Existing authority, source hygiene and uncertainty checks remain in force.
* `openapi.py` validates route uniqueness, literal collisions, exact type and case, and explicit primary-key aliases. `sql.py` checks physical selectors, caches reflected tables for the current SQLite schema version and retains transactional postconditions. `yaml_spec.py`, `odata.py`, `graphql.py`, `mcp.py` and `file_export.py` supply their own addressing evidence.
* `api/manager.py`, `engine/certificate.py` and `Step4TransferReport.tsx` retire current verification independently of retry eligibility. The ledger's historical snapshot and events remain intact. The FRD and architecture guide describe the contract. Deployment settings and topology are unchanged.
* Tests include the combined regression, `test_destination_selectors.py`, `studio.test.tsx` and the Undo, cycle, repair, relationship and SQL rollback suites. The shared HTTP test catalog and OpenAPI target fixture declare actual operation metadata. Synthetic writes now record original contracts. The repair mock uses the same HTTP destination from initial rejection through Undo.
* An old row with no verifiable original address stays available for operator review. No authority is backfilled. Metadata cannot prove server honesty, key reuse, a physical replacement at the same logical address or an account change behind an unchanged profile. Remote schema changes between discovery and dispatch remain a race. Use destination audit history for uncertain effects. No later slice was started.

### Direct rollback measurements

Each of 48 fresh Python processes asserted the imported runner, ledger, base, YAML and SQL module paths against a Git archive of the approved baseline or the working source. Identical workloads seeded CREATED and successful records, reopened SQLite ledger storage and kept an independent SQLite destination. A mock YAML batch endpoint applied all, even IDs or none and returned per-ID successes or undeclared DENIED errors. SQLite BEFORE DELETE triggers ignored none, odd IDs or all. Every reader checked actual rows, pending entries and verified compensations against the requested outcome. The first count column gives both remaining rows and pending entries, followed by verified entries. Paired measurements give baseline / corrective.

| Adapter, rows, effect | Left / verified | HTTP or DELETE calls | Ledger SELECTs | Commits | Seconds without allocation tracing | Seconds with tracing | Peak Python MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| YAML 1000 all | 0 / 1000 | 5 | 35 / 38 | 15 | 0.2304 / 0.1994 | 0.4939 / 0.5318 | 3.18 / 3.59 |
| YAML 1000 half | 500 / 500 | 5 | 26 / 29 | 14 | 0.1753 / 0.1705 | 0.4335 / 0.5603 | 3.20 / 3.61 |
| YAML 1000 none | 1000 / 0 | 5 | 26 / 29 | 14 | 0.1524 / 0.1476 | 0.4321 / 0.4367 | 3.39 / 3.87 |
| SQL 1000 all | 0 / 1000 | 2 | 29 / 32 | 9 | 0.1707 / 0.1619 | 0.5152 / 0.6485 | 4.26 / 4.75 |
| SQL 1000 half | 500 / 500 | 2 | 20 / 23 | 8 | 0.1556 / 0.1531 | 0.4430 / 0.4645 | 4.25 / 4.74 |
| SQL 1000 none | 1000 / 0 | 2 | 20 / 23 | 8 | 0.1673 / 0.1378 | 0.4223 / 0.4703 | 4.25 / 4.74 |
| YAML 10000 all | 0 / 10000 | 50 | 125 / 128 | 105 | 1.6617 / 1.6306 | 4.8123 / 5.1020 | 24.54 / 28.41 |
| YAML 10000 half | 5000 / 5000 | 50 | 116 / 119 | 104 | 1.4523 / 1.5556 | 4.3275 / 4.4496 | 24.71 / 28.59 |
| YAML 10000 none | 10000 / 0 | 50 | 116 / 119 | 104 | 1.3110 / 1.3434 | 4.2107 / 4.4808 | 30.15 / 35.89 |
| SQL 10000 all | 0 / 10000 | 20 | 65 / 68 | 45 | 1.4554 / 1.4007 | 4.6870 / 4.8207 | 26.67 / 29.49 |
| SQL 10000 half | 5000 / 5000 | 20 | 56 / 59 | 44 | 1.3210 / 1.3376 | 4.1803 / 4.1342 | 26.71 / 29.51 |
| SQL 10000 none | 10000 / 0 | 20 | 56 / 59 | 44 | 1.1946 / 1.1023 | 4.1054 / 4.0412 | 31.27 / 35.96 |

The baseline made zero catalog discovery calls during rollback. The corrective made one per run, local for static YAML. Neither used per-row destination requests or ledger SELECTs. SQL destination PRAGMAs changed from 14 to 13 at 1,000 rows and 140 to 31 at 10,000. Destination SELECTs changed from 10 to 17 and 100 to 71 respectively. Ledger UPDATEs remained two per input. Commits, external mutation calls and outcomes were identical. All benchmark commands exited 0.

Each cell is a single observation. Both modes counted SQL statements, and only the traced runs enabled tracemalloc. Measurements exclude setup, migration and the final independent count checks. They exclude native allocations, real WAN latency and production database contention. The two revisions ran in separate sessions on the same workstation. At 10,000 rows the untraced mixed YAML case rose from 1.4523 to 1.5556 seconds. Peak Python memory rose by 2.80 to 5.74 MiB across those larger runs. The full plan and evidence remain linear in the number of entries. These samples do not establish a throughput guarantee.

### Verification

The independent and added regressions passed 37 tests. The API, certificate, cycle and protocol checks included a 210-test passing run. The full run also covered ownership, graph membership, repair and source evidence. The final 26-case recovery check covered changed migration scope, patch correspondence and the supplied combined file. The frontend focus passed 14 tests with 30 deselected. Each passed command exited 0. Intermediate failures exposed stale mock metadata, a fresh connector missing reflection at Gate 4, a test comparing cumulative checkpoints to one retry and a preflight check that prevented existing evidence revalidation. The runner now checks prior scopes before sealing addresses and distinguishes a refused preflight from a dispatched Undo when resuming. No safety assertion was relaxed.

Final checks all exited 0. `uv run pytest -q --tb=short` passed 1,213 tests in 522.58 seconds. `uv run ruff check src tests` passed. In `frontend/`, `pnpm.cmd typecheck` passed, `pnpm.cmd test` passed 45 tests in two files and `pnpm.cmd build` generated four static pages. The frontend tests emitted non-fatal React act warnings. The worktree and index whitespace checks passed. The supplied test and archived FRD hashes were rechecked in the index.

## 2026-12-29 | M8.1 Slice 4 | Verified compensation and rollback outcomes

Clean main, origin/main and independently queried live main matched `9c3e505bc9cdc77788c5dae6890abcfa82c250bc`. The v3.34 archive matches the original FRD blob `1968eeb47f461679c19237771a51616170ecb565`. FRD v3.35 and the architecture guide describe the new evidence rules. Deployment settings and topology are unchanged.

**Reproduction before production edits**

No independent review file was present. `tests/unit/test_undo_receipts.py` used the production runner, a file-backed StateStore, pinned in-memory MCP sessions, isolated GraphQL HTTP and a separate SQLite database. The completed run had a CREATED entry for Item, source s, destination A. A initially referenced P. The ten core cases produced nine failures and one passing control. Four additional cycle tests failed. The combined run with `test_mcp_bridge.py` exited 1 with 13 failures and two passes.

| Scenario | External calls in each isolated case | Baseline observation | Corrected observation |
| --- | --- | --- | --- |
| Missing MCP delete | Zero | A survived | Unsupported, A remains pending |
| MCP tool error | One change tool call with ID A | A survived | Uncertain, A remains pending |
| GraphQL application error, wrong deletedId B or endpoint 404 | One deleteItem request for A per case | A survived | All three uncertain, A remains pending |
| GraphQL deletedId A | One deleteItem request for A | A removed | A removed and verified |
| Missing MCP patch, tool error, GraphQL application error or endpoint 404 | Zero for missing binding, otherwise one tool or updateItem request with parent null | All four left A.parent=P and returned A in the success callback | All four leave A.parent=P and report A only as failed |

All six original delete attempts returned ROLLED_BACK with one compensated entry and zero pending, even after reopening the ledger. Only the control legitimately achieved that outcome. Corrected failures retain one APPLIED entry and zero compensated through restart. The successful control retains one bound checkpoint and issues no further request.

For the full cycle, the fixture registered and settled the forward patch with a digest and saved Item-before-Parent deletion order. The baseline reported three compensations in every negative case. Missing MCP issued zero calls, the bound MCP error issued two and both GraphQL failures issued updateItem, deleteItem, then deleteParent. All three entries now stay pending without any delete. Even a lost reply after the destination actually cleared parent leaves deletion blocked across restart. Both positive protocol controls clear the field, delete Item, then delete Parent and retain all three checkpoints.

**Changes and recovery**

* `connectors/base.py` binds compensation evidence to operation, entity, target and exact field names. The dispatcher validates membership and buffered callbacks before releasing each chunk. It no longer treats a normal return, exception text or HTTP status alone as general absence evidence.
* `connectors/mcp.py` checks explicit bindings, unique live pins, local input and output schemas and consistent structured or strict text receipts. `pyproject.toml` and `uv.lock` declare the already locked JSON Schema and reference libraries directly. An empty registry prevents external schema lookups. `connectors/graphql.py` requests cleared fields and checks the exact mutation envelope, application errors and ID.
* `connectors/http_receipts.py`, `openapi.py`, `odata.py` and `yaml_spec.py` verify addressed operations and strict bulk partitions. The bulk v2 and composite graph YAML profiles explicitly declare the record-specific deleted code. Only documented refusal evidence can release an attempted operation for retry. `sql.py` checks exact primary keys and postconditions before commit. `file_export.py` checks the staged table, key and complete patch field set.
* `engine/state.py` registers the exact pending work in SQLite, checks the binding again and atomically settles log evidence and record status. `engine/runner.py` checkpoints independent results, gates all later waves on complete prerequisites and verifies final preflight. `api/manager.py` and `engine/certificate.py` withhold unverified historical completion. `Step4TransferReport.tsx` requires explicit Undo completion, shows review status and suppresses a misleading match label. Existing source evidence, publication and creation rules remain in force.
* The new suite covers malformed and duplicate replies, callbacks, drift, SQL triggers, mixed results, refusal, process interruption, settlement failure and background and direct execution. `test_m8_0_sql_rules_and_rollback.py` and `test_undo_evidence.py` now use explicit proof and refusal contracts. `test_standard_relationships.py` and `test_repair_intent.py` declare the DELETE routes supplied by their mock OpenAPI handlers. Their ownership and destination assertions remain intact. `studio.test.tsx` checks blocked records and incomplete responses.

In a separate process check, an exported baseline produced a false MCP completion and a second ledger represented a legacy partial attempt. Two fresh readers per case retained A with parent P, preserved the unbound COMPENSATED row for review and held the pending partial attempt as UNCERTAIN. A third writer exited deliberately with code 47 after the real SQL delete committed and before local settlement. Two readers preserved APPLIED with DISPATCHING and left a replacement A untouched. The harness exited 0.

**Measured cost**

Two fresh-process pairs alternated baseline and working source, checking the imported module path. Each run seeded 1,000 CREATED entries and separate SQLite rows. A mock YAML batch endpoint applied all, even IDs only or none and returned exact per-ID results. Failed items had an undeclared error code. Times include SQLite statement tracing and Python allocation tracing during rollback. The full test suite was running concurrently.

| Workload | Rows left and pending | Baseline seconds | Slice 4 seconds | Baseline peak MiB | Slice 4 peak MiB | Ledger commits before / after |
| --- | --- | --- | --- | --- | --- | --- |
| Successful | 0 | 0.165, 0.179 | 0.565, 0.544 | 1.93, 1.95 | 3.23 | 14 / 15 |
| Mixed | 500 | 0.217, 0.216 | 0.676, 0.451 | 2.30 | 3.29 | 13 / 14 |
| Failed | 1,000 | 0.135, 0.139 | 0.392, 0.402 | 3.25 | 3.24 | 3 / 14 |

Every run sent five requests of 200 IDs and no remote verification reads. Only complete success emitted rollback completion. Slice 4 used ten immediate transactions for the five chunks, ten membership reads and two checks of recorded Undo evidence. Ten bulk update calls executed 2,000 keyed log updates, up from five set updates for successful and mixed workloads and zero for total failure. Record upserts remained 1,000, 500 and zero. Commit totals include preflight, run and event work. SQL destinations separately incur grouped key and postcondition reads. Each native SQL batch also reflects table metadata. The measurements show added local overhead. They exclude native allocations and network latency. Requests are bounded, while the pending plan and accumulated receipt summaries still scale with run size.

A separate SQLite target check used 1,000 text keys and a trigger that ignored none, half or all of the deletes. Both versions sent two bulk deletes. Baseline reported 1,000 compensated and ROLLED_BACK in all three cases, including when 500 or 1,000 rows survived. Slice 4 verified 1,000, 500 and zero effects respectively and completed only the first run. Target statement counts rose from seven PRAGMAs and three SELECTs to 14 PRAGMAs and ten SELECTs including reflection. Ledger commits changed from eight for each case to nine, eight and eight. Single traced timings were 0.132, 0.146 and 0.102 seconds before and 0.522, 0.381 and 0.367 seconds after. Python peaks were 2.00, 1.76 and 1.86 MiB before and 4.29, 4.24 and 4.10 MiB after.

**Limits**

The system trusts correct protocol contracts and the configured destination. Neither a lost response nor an earlier unbound checkpoint proves what happened remotely. Review uncertain operations against destination history or backups. Upgrades preserve the old rows and events and cannot identify unrecorded attempts, detect subsequent key reuse or correct previously exported reports. This slice adds no restore or manual adjudication workflow.

**Verification**

The original and extended Undo reproductions with MCP pinning passed 72 tests. The broader checks exposed older assumptions about empty connector returns, endpoint errors and undeclared mock routes. After correcting the fixtures, the focused API and Undo run passed 97 tests and the OpenAPI repair and vertical slice rerun passed 17. The first full run reported 1,170 passes and two failures in the standard relationship fixture. Its 15 echo cases passed after declaring its mock DELETE routes. The final full backend run passed 1,176 tests in 494.42 seconds with exit code 0. Ruff, frontend typecheck, all 42 frontend tests and the production build exited 0. Vitest emitted the existing jsdom navigation warnings.

## 2026-12-29 | M8.1 Slice 3C.4 Targeted Closure | Disputed alternate keys

Clean main, origin/main and live remote main matched `fe2aeed4f9ff7e486dc73df2cc5d48d7c2d3707c`. Before production edits, both unchanged wide controls passed. Adding code 7 to the second x fragment passed forward and failed in reverse with the actual join `('fraction', 'Z', 'df')`. The expanded fixture passed four cases and failed four. Both reproduction commands exited 1. The YAML reader split 200 additional fields into two parent requests over isolated HTTP. The production runner used Arrow, disk-backed DuckDB, a reopened SQLite ledger and a separate foreign-key-enforcing SQLite destination.

**Raw stage and destination evidence**

The table shows x's raw codes in surplus and assembly order. Both x rows carried the id hold. The other raw rows were z with uid Z and code 8, and w with uid W and code 9. A failure means both `('fraction', 'Z', 'df')` and `('good', 'W', 'dg')` joined. A pass means only the second joined.

| Initial codes | Later code | Baseline forward | Baseline reversed |
| --- | --- | --- | --- |
| 7, 8 | omitted | 8, 7 pass | 7, 8 pass |
| 7, 8 | 7 | 8, 7 pass | 7, NULL fail |
| 7, 8 | 6 | 8, NULL pass | 7, NULL fail |
| 7, 6 | 8 | 6, NULL fail | 7, NULL fail |

In every failure only two physical occurrences were blocked. Verified publications, write intents and CREATED compensation entries covered P/z to Z, P/w to W, C/good to good, D/dg to dg, C/fraction to fraction and D/df to df. The ledger reported no unresolved writes or Undo blocker. Each passing case held four occurrences and had only the first four publications, intents and receipts. Both outcomes persisted through two restarts in QUARANTINE_REVIEW with failed reconciliation.

**Correction and recovery**

Wide assembly recorded disputed field names, then cleared the selected value before staging. When 8 was absent from the surplus row this erased the only competing claim. Duplicate decoded JSON members had the same loss. In `src/gtadx`, `connectors/yaml_spec.py` and `strict_json.py` now retain competing observations while clearing executable values. `schema/arrow_codec.py` carries disputed identity scalars on their original batch. `engine/source_identity.py` applies the bound scalar rules and bulk stages distinct spellings per field and batch outside physical rows. `engine/runner.py` combines them with raw pairs under a null owner. Missing evidence for a flagged alternate disables its namespace. One lookup protects standard, graph, cycle and saved Gate 4 relationships.

All eight corrected cases retained only `('good', 'W', 'dg')`, with two parent requests, four blocked occurrences (x twice, fraction and df), four legitimate creations and only w in the saved alternate namespace. Reopening twice added no dispatch. `tests/unit/test_repeated_source_identity.py` also covers paginated duplicate members, one-row batches, text spelling, missing evidence, graph dispatch, cyclic patches and interrupted upgrade. `tests/unit/test_source_evidence.py` now checks that duplicate members claiming 7 and 8 veto both, while the independent parent remains published.

A separate four-request check used all six orderings of three codes above 2^53. It retained 18 competing spellings across 30 physical parent rows and preserved all six independent joins through restart.

The v4 fingerprint rejects incompatible stages. `engine/state.py` reseeds pending checks on older ledgers even when both source tables exist. In a separate four-process check, the exported baseline created the bad join. An interrupted second parent request on upgrade left only the surplus row in the partial stage and all three entities pending. Revalidation recovered both 7 and 8, withdrew verification for fraction and df, blocked automatic Undo and retained the six historical receipts and both destination joins without dispatch. A further restart preserved this result. In a fresh run, removing the competing table forced two parent requests, followed by zero on reuse. Gate 4 dispatched nothing and Undo removed the four verified creations.

**Performance and limits**

The unchanged `tests/unit/benchmark_relationships.py` harness had blob `463a5818acc338dfecff30502fe9a0abca5eccc6`. Each fresh-process pair used `uv run python tests/unit/benchmark_relationships.py 10001 10000 --no-trace` with the exported baseline and working source. Module paths confirmed the imports. Every process exited 0, verified 10,001 joins, counted 52 filtered ledger reads and sent 250 P, 250 Q, 10,000 C and one C. An initial three pairs measured 2.820, 2.734, 2.737 seconds on baseline and 2.842, 2.729, 2.708 seconds during development. The final measurements below followed the test runs.

| Final SQL pair | Baseline seconds | Corrected seconds |
| --- | --- | --- |
| Baseline first | 2.707 | 2.700 |
| Corrected first | 2.652 | 2.665 |
| Baseline first | 2.699 | 2.670 |

The median changed from 2.699 to 2.670 seconds, about 1.1% lower. The ranges overlap. The small sample does not establish a speed improvement. `uv run python tests/unit/benchmark_identity_conflicts.py` exited 0 in 0.600 seconds with 10,001 conflicting identities, 20,002 blocked occurrences, 37 ledger reads, two dispatches and three independent creations.

`uv run python tests/unit/benchmark_wide_extraction.py` exited 0. Each case staged 768 parent rows with 200 additional fields, read the parent twice and read each dependent entity once. The normal case verified 512 joins in 5.731 seconds with a 5.6 MiB Python peak and a 2,895,872-byte stage. The overlap case verified 256 independent joins, blocked 768 occurrences and stored 512 competing spellings in 4.599 seconds with a 3.9 MiB peak and a 3,158,016-byte stage. The latter file was 256 KiB larger. Fewer writes and warm caches limit timing and memory comparisons. Tracing excludes native Arrow and DuckDB memory.

Wide reads still assemble the primary membership in memory. Extra batch metadata and local staging scale with disputed observations. Normal values have no duplicate evidence store. An upstream producer that discards both a conflict and its marker leaves no signal to recover. Historical effects with unresolved evidence require operator review.

**Verification**

The targeted run passed 35 tests and the broader source, relationship, graph, cycle, repair and recovery run passed 451. The full backend suite passed 1,105 tests in 518.03 seconds. Ruff, frontend typecheck, 41 frontend tests and the production build exited 0. Vitest reported the existing jsdom navigation and React act warnings. FRD v3.34 and `docs/ARCHITECTURE.md` describe the correction. The unchanged `docs/frd_history/FRD_v3.33.md` matches the original FRD blob `0a640a8c922ee7ff970deb89f12ed16b56c3aa03`. Deployment settings and topology are unchanged.

## 2026-12-29 | M8.1 Slice 3C.4 Closure | Repeated source identity integrity

Clean main, origin/main and independently queried remote main matched `b90582e6d19c2c9e5c0819d0d31cffb0bb630f54`. The original suite passed 1,067 tests in 448.89 seconds. No supplied test file was available. Before production edits the first 13 independent cases in `tests/unit/test_repeated_source_identity.py` yielded 11 failures and two passing distinct-ID controls. The production runner read real Arrow batches from isolated HTTP transports into disk-backed DuckDB. Each completed fixture reopened the SQLite ledger and checked actual joins at a separate FK-enforcing SQLite destination across two restarts.

| Fixture | Baseline | Corrected |
| --- | --- | --- |
| OpenAPI parent x twice, disputed uid and alternate 8, either order | x published A. Both fraction to A with df and good to Z with dg survived. | Only z to Z, good to Z and dg to good. Three creations. Both x observations, fraction and df are blocked. |
| YAML child fraction twice, escaped duplicate member on a cursor page, reversed, one page, separate batches or 7.9 | Both fraction to H with df and good to A with dg survived. | Parents 7 to A and 8 to H, good to A and dg to good. Four creations. Both fraction observations and df are blocked. |
| Two valid conflicting references, identical repeats, null versus omission, integer versus string | A and H reached the destination. Registration raised before any child joined. | The same four independent creations as the other repeated-child cases survive. |
| Distinct IDs | With disputed y, x still published A and z published Z. With disputed other, fraction joined H and released df. | Both controls retain their independent joins and hold only the bad row and its dependents. |

The first two failures had six verified keys, six intents, six creation receipts, zero blocked records, failed parity, no unresolved writes and no Undo blocker. The corrected runs stay in quarantine review with failed parity. The tests check exact payloads, clean membership, statuses, receipt and intent membership, alias publication and physical counts. Additional coverage exercises upsert eligibility, atomic groups, cycles, Gate 4 and safe Undo. A wide YAML control exposed a discarded repeat that let fraction join Z and release df in one order. Both orders now block that shared alternate.

**Implementation and recovery**

In `src/gtadx/engine`, `source_identity.py` and `runner.py` group the complete typed stage before hygiene. Even identical repeats require review because projection can erase distinctions. Distinct eligible IDs remain mergeable. Raw alternate values retain null owners for disputed rows. The same ambiguity applies to saved repair namespaces. `connectors/yaml_spec.py` forwards surplus observations within wide field requests. `engine/state.py` replaces stale lineage, persists the physical count beyond addressable records and seeds source revalidation on upgrade. The runner withholds old parity reports. `engine/self_heal.py` and `api/manager.py` guard historical recovery. Manager readiness rebuilds require checked stages.

Older ledgers with an empty v2 revalidation table were reopened, interrupted during a fresh read and resumed through the manager. Conflicting historical parent or child writes and their dependent writes became uncertain. Two more restarts left the original destination links untouched and blocked Undo. Matching history revalidated without redispatch and retained working Undo.

**Fresh-process SQL measurements**

The unchanged `tests/unit/benchmark_relationships.py` harness had Git blob `463a5818acc338dfecff30502fe9a0abca5eccc6`. Each pair alternated the exported b90582e6 source tree and working source tree under `uv run python`. The printed runner and SQL module paths confirmed the imports. All eight valid processes exited 0, passed reconciliation and verified all 10,001 joins across four references. Each measured 52 filtered bulk ledger reads and four dispatches of 250 P, 250 Q, 10,000 C and one C.

| Arguments | Baseline seconds | Corrected seconds |
| --- | --- | --- |
| `10001 10000 --no-trace` | 2.606, 2.667, 2.632 | 2.678, 2.660, 2.647 |
| `10001 1000` | 8.704 | 8.650 |

The untraced median rose from 2.632 to 2.660 seconds, about 1.1%. The ranges overlap and one pair was faster after the change. The single traced pair peaked at 32.2 MiB each. Tracing excludes native Arrow and DuckDB allocations. These local measurements cannot establish remote throughput or a memory ceiling.

`uv run python tests/unit/benchmark_identity_conflicts.py` exited 0 in a separate process. It measured 0.614 seconds for 10,001 conflicting IDs across 1,000-row batches, 20,002 blocked occurrences, two valid parents and one valid child joining A. It counted 37 SQLite SELECT or WITH statements during execution, including reads outside the valid harness filter. Two dispatches produced three intents and three receipts. Bulk writes still scale with the number of held identities.

**Verification and limits**

The focused source and relationship run passed 188 tests. After adding the last upgrade controls, all 23 new tests and four manager and readiness integration tests passed together. The full backend suite passed 1,090 tests in 457.59 seconds. Ruff, frontend typecheck, 41 frontend tests and the production build all exited 0. Vitest reported jsdom navigation and React act warnings. Git reported working-copy line ending normalization.

The engine cannot restore evidence already discarded upstream. Wide assembly retains its existing in-memory object set. A repeated export of the same record requires correction and re-extraction. Prior repairs without a safe ordinary resume require manual review. Deployment settings and topology are unchanged. FRD v3.33 and `docs/ARCHITECTURE.md` describe the contract. The unchanged `docs/frd_history/FRD_v3.32.md` matches the baseline FRD blob `5aa45515d45b22356df32b71ed4c9c1211887261`.

## 2026-12-29 | M8.1 Slice 3C.4 Final | Field binding and source evidence

Clean main, origin/main and live main matched `e7534d19a6796a470f7c10e7aef8464db75203a6`. Before production edits, the ten initial cases in `tests/unit/test_source_evidence.py` returned eight failures and two passes with exit 1. They used the production runner, SQLAlchemy, Arrow, disk-backed DuckDB, reopened SQLite state and an independent foreign-key-enforcing destination. OpenAPI and YAML received raw bytes from isolated HTTP transports. The table reports rows dispatched for P, C and D. Each entity used one dispatch. Every initial result persisted on restart with no additional dispatch. The foreign key checks alone detected none of the incorrect joins.

| Input and source evidence | Baseline joins and publication | Corrected joins and publication |
| --- | --- | --- |
| A1. SQLite stored 7 as integer and 7.9 as real in Ref. They joined A and B at source. | Mapping ref sent both children to A and released dg and df. 3/2/2 rows, seven intents, verified keys and creation receipts. Completed with passing parity. | Both spellings give good to A and dg to good. 3/1/1 rows and five verified creations, including all three parents. Fraction and df stay held. Parity fails. Exact Ref also behaved correctly before the fix. |
| A2. C.Ref referenced P.code. Code 7 belonged to B while primary 7 belonged to A. | Exact Ref joined c to B. Mapping ref joined c to A. Both released d and completed with passing parity. | Both spellings join c to B and d to c. 2/1/1 rows and four verified creations with passing parity. |
| B1. OpenAPI and YAML supplied 7 to A and 8 to H, a valid sibling and two child members decoding to ref. | Last value 7 produced A and last value 8 produced H. Both released df, completed and passed parity with 2/2/2 rows and six verified creations. | In either order, good joins A and dg joins good. 2/1/1 rows and four verified creations. Fraction and df stay held and parity fails. |
| B2. A 200-business-field YAML query exceeded the 5,500-character threshold. The same child supplied 8 and 7 in separate chunks. | Reversing the two chunks switched A to H, again with 2/2/2 rows, six verified creations, df released and passing parity. | The two real field requests preserve only good to A and dg to good, with 2/1/1 rows, four verified creations and failed parity. Consistent repeats and disjoint fields pass. |

**Implementation and recovery**

Under `src/gtadx`, `schema/ir.py` and `connectors/sql.py` describe identifier matching. `engine/field_binding.py`, `engine/source_identity.py`, `engine/relationships.py`, `engine/runner.py`, `engine/repair.py` and `api/manager.py` share physical names across ingestion, projections, readiness, graph and recovery. The execution copy preserves approval evidence. DuckDB parses expression dependencies before binding. Unavailable declared alternates retain an empty namespace. The engine rejects ambiguous catalog or Arrow names before DuckDB can rename them.

`strict_json.py`, `schema/arrow_codec.py` and the OpenAPI, YAML, OData, GraphQL and MCP connectors isolate duplicate evidence before conversion. Only actual selected objects can carry row-level conflicts. YAML compares typed overlaps and field ownership before merging. A malformed second page exposed a cancellation race. The runner now waits for a native DuckDB write to finish before closing the shared connection. A fresh read starts from the first page.

`engine/state.py` and `engine/reconcile.py` withhold prior evidence while revalidation is pending. The historical fixture reopened an older ledger with a wrong child and descendant. Gate 4 and Undo were blocked before extraction and again after interruption. Fresh validation preserved good and dg, marked fraction and df uncertain and left the destination unchanged. Another restart did not redispatch. Existing tests retain Undo for verified creations when there is no disputed historical write.

**Final paired benchmarks**

Each process used `uv run python` in the same environment with the same harness. The printed module paths alternated between the exported e7534d19 src tree and the working src tree for the runner and SQL adapter or the OpenAPI adapter. All 14 final processes exited 0.

| Harness and arguments | Baseline seconds | Corrected seconds | Median before / after |
| --- | --- | --- | --- |
| `tests/unit/benchmark_relationships.py 10001 10000 --no-trace` | 2.644, 2.777, 2.669 | 2.717, 2.655, 2.656 | 2.669 / 2.656 |
| `tests/unit/benchmark_relationships.py 10001 1000` | 8.783 | 8.745 | single traced pair |
| `tests/unit/benchmark_source_read.py` | 0.0541, 0.0522, 0.0530 | 0.1079, 0.1070, 0.1088 | 0.0530 / 0.1079 |

All SQL processes completed reconciliation and verified 10,001 joins against both parents and all four references. Each counted 52 bulk ledger reads under the harness filter and four dispatches of 250 P, 250 Q, 10,000 C and one C. Median untraced throughput including parents was 3,934.3 and 3,953.5 rows/s respectively. The small difference falls within run variation. Traced peaks were 32.2 MiB each, excluding native allocations.

The HTTP measurement timed ten reads of 10,001 two-field rows after warmup, including isolated transport, decoding and Arrow batches of 1,000. Strict member detection roughly doubled local read time, adding 5.49 ms per page at the medians. This measurement excludes remote latency, wide-object memory, invalid-row populations and destination execution. Wide reads still retain the assembled object set in memory.

**Verification and limits**

The final focused source and standard relationship run passed 167 tests with exit 0. The full backend suite passed 1,067 tests in 443.02 seconds. Ruff, frontend typecheck, 41 frontend tests, the production build and the working diff check all exited 0, as did the backend suite. Vitest emitted jsdom navigation warnings. Git reported working-copy line ending normalization. FRD v3.32 and the architecture describe the contract. The unchanged v3.31 archive has baseline Git blob `a522c19db6592b0dfc01c30f871cfc07e4feaca8`. No deployment settings or topology changed.

A connector cannot reconstruct evidence already discarded by a driver, upstream service or structured tool session. Schemas with names that collide in DuckDB require explicit disambiguation upstream. A projected duplicate without its original object or inconsistent wide membership requires a fresh read. Pending historical repairs without a safe ordinary resume require operator review. The retained ledger and single-owner requirements remain.

## 2026-12-28 | M8.1 Slice 3C.4 Corrective | Source identity preservation

Before editing, clean main, origin/main and live GitHub main matched `02c000b6447e44ef9127e57ee76cea9097a3a8a2`. The first production-runner regression set returned 16 failures and 6 passes before production edits. It used Arrow, disk-backed DuckDB, SQLAlchemy, a reopened SQLite ledger, an independent FK-enforcing SQLite destination and isolated transports.

| Probe | Baseline observation | Corrected evidence |
| --- | --- | --- |
| SQLite source INTEGER affinity | Source storage classes integer 7 and real 7.9 joined A and B respectively. The typed Arrow reader reduced 7.9 to 7. Both C rows joined A, both D rows executed, both FK checks were clear and reconciliation and restart accepted the result. | P published 7 to A and 7.9 to B. Only good joined A and only dg joined good. Both FK checks stayed clear. The fraction and df stayed blocked across restart. |
| Integer-declared HTTP references | OpenAPI and YAML dispatched 7.9 and 7.1 as 7 and ?7.9 as ?7. YAML mapped true to 1, 007 to 7 and oops to null. Mixed inputs could also fail the whole read. | Fractional numbers, booleans, noncanonical numeric text, malformed and empty text, signed overflow and containers held locally. Canonical zero, 7, null and an omitted field stored C, A, null and the server default A respectively. GraphQL, OData and an in-memory MCP session also covered mapping-only references. |
| Mixed Arrow | With integer first, DuckDB mapped 7.9 and decimal 7.9 to 8 and true to 1. Reverse order lost the valid sibling. | Both orders retained 7 and held the unsupported row. Empty and null-first batches, mixed widths, both INT64 bounds and distinct text 007 retained their outcomes. An approved arithmetic expression produced identical results with source chunks of 1, 2 and 10,000. |
| Parent ownership | Fractional primary and alternate values could authorize children keyed by 7. | The valid parent and child survived. No fabricated primary, lineage or alternate owner appeared. An ownerless alternate stayed ambiguous at Gate 4. |

Under `src/gtadx`, `schema/arrow_codec.py` and `connectors/{sql,yaml_spec,odata,file_upload}.py` preserve invalidity separately from omission. OpenAPI, GraphQL and MCP already call the shared codec. `engine/source_identity.py` compiles the protected fields and validates Arrow producers. `engine/runner.py` versions raw and clean reuse and excludes invalid inputs before hygiene. `engine/transform.py`, `hygiene/normalize.py` and `api/manager.py` preserve protected inputs during projection and readiness rebuilds. `engine/state.py` keeps ownerless matches from becoming unique in stored alternate evidence. `engine/reconcile.py` records the hold independently of count parity.

The SQL run retained four verified intents, crosswalks and creation receipts. No held row acquired a write or delete right. Reopening, proposing and approving Gate 4 added no dispatch. Undo removed exactly the verified creations. An incompatible stage forced re-extraction. A separate fixture with an already published wrong join disputed the prior intent, withheld the parent key and stopped Undo without altering the destination. Correction of historical effects remains an operator decision.

**Performance measurements**

Use `uv run python tests/unit/benchmark_relationships.py` with each argument pair below. Append `--no-trace` for the last measurement. Three consecutive baseline/corrective pairs per configuration used the same harness and local environment. Fresh processes printed the runner and SQL module paths under an exported baseline src or the working tree src. Each timed migration and reconciliation included 500 parents. The harness asserted completion and every expected four-reference child join after timing. SQLite statement tracing counts SELECT and WITH reads against the publication, record, lineage, intent and compensation tables. Traced peaks exclude native DuckDB and Arrow memory.

| Children / chunk | Baseline seconds (three runs) | Corrected seconds (three runs) | Median seconds before / after | Median rows/s before / after | Peak MiB both | Reads both | Dispatches both |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1,000 / 1,000 | 1.548, 1.572, 1.539 | 1.701, 1.552, 1.555 | 1.548 / 1.555 | 969.0 / 964.7 | 4.2 | 39 | 3 |
| 10,001 / 1,000 | 8.891, 8.680, 9.046 | 8.795, 8.788, 8.808 | 8.891 / 8.795 | 1,181.1 / 1,194.0 | 32.2 | 52 | 4 |
| 10,001 / 10,000 | 8.739, 8.570, 8.589 | 8.808, 8.538, 8.592 | 8.589 / 8.592 | 1,222.6 / 1,222.1 | 32.2 | 52 | 4 |
| 10,001 / 10,000 untraced | 2.696, 2.623, 2.640 | 2.722, 2.654, 2.640 | 2.640 / 2.654 | 3,978.3 / 3,956.4 | off | 52 | 4 |

All 24 paired processes exited 0. Each sent 250 P and 250 Q in one batch each, followed by either 1,000 C or 10,000 C and one C. The local medians varied by about one percent or less. Python tracing materially increases elapsed time. The harness measures valid SQL rows and ledger reads, without modeling remote latency, large invalid populations or native peak memory. Parent indexes still scale with the referenced namespaces. Upload loss flags require additional local storage. The implementation adds no remote inference pass, per-row lookup or service.

**Verification and limits**

The regressions in `tests/unit/test_source_identity.py` share the isolated HTTP and SQLite helpers in `test_standard_relationships.py`. A focused relationship, graph, cycle and repair run passed 280 tests. The final focused source, file, namespace and scale run passed 53 tests. Both exited 0. The full backend suite passed 1,024 tests in 400.33 seconds with exit 0. The working and staged whitespace checks passed. The frontend typecheck, 41 tests and production build exited 0. Vitest reported jsdom navigation and React act warnings. Ruff passed with exit 0.

FRD v3.31 and the architecture describe the contract. The v3.30 archive matches baseline blob `56eacc796cb33c970c3e6d62a70881aebe6f1561`. No deployment or topology changes were needed. Only exact signed integers and text are supported identities. Third-party producers must preserve the original representation and row-aligned metadata. Data changed by the source system, driver or a custom producer before that boundary cannot be reconstructed. Wide reads with inconsistent or unidentifiable membership require a fresh source read. Missing historical evidence, unavailable source data and disputed writes require review. The existing single-owner and retained-ledger requirements remain.

## 2026-12-28 | M8.1 Slice 3C.4 | Standard relationships

Clean main, origin/main and live main matched `b6c9523224d04c60cfe30f77c9181604fa6a04e8`. Before production changes, the first SQL assertions in `tests/unit/test_standard_relationships.py` produced 28 failures and 8 passes. The expanded suite produced 50 failures and 31 passes. These runs used the real runner, staged DuckDB, persistent state, isolated HTTP transports and a separate SQLite destination with foreign keys enabled.

| Baseline input | Destination and ledger evidence |
| --- | --- |
| Missing parent source 7 | C joined unrelated P/7. Without P/7 the runner still sent C to SQL. |
| Three references spelled 7 | Both source orders produced (a,a,a) in place of (a,b,c). Missing and ambiguous alternates also selected a. |
| Published text 007 and unrelated text 7 | C stored integer 7. The join using the parent key's text affinity selected only 7. Both signed overflows reached Arrow. A reference to P.code also joined unrelated P/7 through code 8. |
| Missing intent, contradictory crosswalk, disputed or compensated log | C still reached the destination. A changed mapping after a confirmed refusal redirected C to 7 on restart. |
| OpenAPI received 8 and stored and echoed 7 | Both children and both grandchildren committed and parity passed. String and null echoes also passed. Configured nested YAML insert and upsert checks already held these conflicts. |

Under `src/gtadx/engine`, `relationships.py` shares binding, alternate indexing, lossless scalar conversion, homogeneous batching and receipt validation with `runner.py`, `cycle_patch.py` and `repair.py`. The graph path retains its independent digest and membership checks. `state.py` corroborates aliases and applied publications in bulk and adds the nullable `migration_digest` to the existing intent table. `transform.py` and `hygiene/normalize.py` protect identity inputs. `schema/ir.py` and `connectors/sql.py` distinguish server defaults without retaining expressions. `schema/arrow_codec.py` carries sparse presence from the OpenAPI, YAML, GraphQL, OData and MCP readers. OpenAPI passes relationship metadata to the shared receipt policy. GraphQL keeps proven application refusals separate from successful envelope status.

The corrected SQL runs dispatched neither missing reference, preserved (a,b,c) in both orders across restart and held ambiguous or unrepresentable identities locally. The sparse HTTP source tests independently reproduced omission becoming null. Another test showed a second Arrow batch containing text 007 reaching the same row as integer 7. After correction, SQLite stored default 7, explicit null and verified 8 in separate rows. Mixed batches selected 8 and 9 respectively. Local holds retain untranslated payloads and hashed alternate evidence for Gate 4.

The disputed HTTP child remained at P/7 for review. Its verified sibling joined P/8 and only the sibling released a descendant. Restart sent no additional writes, parity failed and Undo sent no deletes. Correct inserts allowed reverse deletion of only this run's creations. A confirmed update carried no delete rights. A confirmed refusal could repeat an identical submission. Cancellation, process exit, a lost response, failure after registration, failed settlement and changed retry evidence all prevented automatic replay and Undo.

**Local performance check**

Run `uv run python tests/unit/benchmark_relationships.py 1000 1000`, then repeat with `10001 1000` and `10001 10000`. Use the same harness and environment for each revision. For the baseline, point `PYTHONPATH` to a separate export of `b6c9523`'s `src` and verify the imported runner path. Each fresh process measures migration and reconciliation for 250 P rows, 250 Q rows and children with four references, including two uses of one alternate namespace. The harness verifies every destination join after timing. Throughput includes parents. The second argument controls extraction chunk size. Execution still uses the 10,000-row boundary.

| Children / source chunk | Baseline seconds / rows per second | Corrected seconds / rows per second | Peak Python MiB before / after | Ledger reads before / after | Write batches before / after |
| --- | --- | --- | --- | --- | --- |
| 1,000 / 1,000 | 1.683 / 891.2 | 1.532 / 979.1 | 4.1 / 4.2 | 35 / 39 | 3 / 3 |
| 10,001 / 1,000 | 8.365 / 1,255.4 | 8.717 / 1,204.7 | 30.9 / 32.2 | 48 / 52 | 4 / 4 |
| 10,001 / 10,000 | 8.312 / 1,263.3 | 8.567 / 1,225.8 | 30.9 / 32.2 | 48 / 52 | 4 / 4 |

These are individual Windows runs with Python 3.12 and `tracemalloc`, which excludes native DuckDB and Arrow allocations. The two larger cases lost about 3 to 4 percent throughput. SQLite tracing counts SELECT and WITH statements touching publication, record, lineage, intent or compensation tables. The added scope read and three entity history reads stayed constant. Existing claim checks scale in bounded groups. No per-row lookup or additional destination probe was added. Parent indexes and alternate pairs scale with the relevant parent namespaces. Sparse omission, null and integer shapes required three child dispatches instead of one. Timings have no CI threshold.

The v3.30 FRD, its v3.29 archive (blob `63c015fca2e3b983033e448f11e513622e29944f`) and `docs/ARCHITECTURE.md` record the change. Deployment settings and topology are unchanged. Missing echoes cannot prove actual stored joins. Historical write evidence and values discarded by upstream readers cannot be reconstructed. Destination alternate and composite keys still need independent proof. Unresolved effects require destination review. The ledger still assumes retained storage and a single active run owner.

The initial cross-slice run found four graph regressions with 538 passes. Restoring the parent diagnostic and leaving atomic payload changes to the graph digest fixed all four. Overlapping focused runs then passed 327, 316 and 65 cases. The first full run exited 1 with 987 passes and four failures. A fresh cycle had two hygiene lineage entries. Restoring its approved stage into a new ledger had zero and held one patch. Pass 2 now checks the approved membership alongside the published crosswalk. A separate regression checks actual manager assignments and Undo in both runs. Three direct retry assertions in `tests/unit/test_sql_write_outcomes.py` lacked the original digest. They now capture the submitted intent and verify that missing or changed digests cannot reopen a write, while an identical proven refusal remains eligible. All 11 targeted checks passed with exit 0.

Final verification passed 992 backend tests in 388.98 seconds, including 92 in the new standard relationship suite. Pytest, Ruff, frontend typecheck, 41 frontend tests, production build and both Git whitespace checks exited 0. Vitest reported non-failing jsdom navigation warnings. No deployment changes were required.

## 2026-12-28 | M8.1 Slice 3C.3 Final | YAML receipt provenance

Clean `main`, `origin/main` and live main matched `b764c913af311f058bff0dbfb06c1b37e2bb52dd`. Before production edits, `tests/unit/test_repair_intent.py` reproduced three failures with nine passes. The expanded run with `tests/unit/test_write_responses.py` had 83 failures and 23 passes. The tests parsed YAML with the production connector and JMESPath 1.1.0. A real migration refusal, approved Gate 4 `ABS("budget")` repair, persistent state and an HTTP transport committing to a separate SQLite database with enforced foreign keys exposed the following differences.

| Baseline response | Observed effect |
| --- | --- |
| HTTP 201 with key 7, success and creation both false, or key 7 with direct ID 8 | Both committed P/8 with budget 42. `result.key` held each. `result."key"` published 7 as created, joined C/1 to P/7 with budget 99, released D/1 and passed parity. After reopening state, Undo deleted D/1, C/1 and P/7 and reported rollback. Only P/8 remained. |
| C received integer 8 and stored and echoed 7 | The unquoted selector held C. The quoted one published all three keys, released D and completed with successful parity despite the join to P/7. Undo deleted D/1, C/1 and P/8. |
| Null key selected by `detail."code"` in a diagnostic | A 401 reached credential handling and a configured 409 counted as refusal. A configured 429 repeated insert, upsert and patch. A keyed 503 repeated insert and upsert. The nonempty patch transport guard stopped the 503 replay. |

The prior regular expression omitted valid resource contexts that JMESPath could still select. Under `src/gtadx/connectors/`, `yaml_receipts.py` and `yaml_spec.py` now derive a single enclosing path from the compiled selectors. Quoting, escaping and fixed object indices preserve the selected evidence. Computations, fallback, projection and disconnected paths fail configuration validation. `http_receipts.py` and `http_resilience.py` use the same context for refusal, authentication, transport and final settlement. YAML patches check the addressed key, creation claims and submitted fields. Both bundled YAML profiles compiled unchanged.

With either spelling each disputed parent caused one POST, no mapping, no ownership and no descendants. Both P/7 and P/8 survived. In the child case only P/8 was published. The disputed join to P/7 remained available for review with no D. Restart preserved the holds and withheld parity. Direct and manager Undo sent no deletes. Verified runs, including genuine refresh and throttle retry, deleted only D/1, C/1 and P/8. A mixed batch retained two verified siblings, a refusal and a disputed row.

`docs/FRD.md` v3.29 and `docs/ARCHITECTURE.md` document the contract. `docs/frd_history/FRD_v3.28.md` preserves blob `7dfdc2e82bb995f318562961668fb9d728e2daa3`. Compiled path caching and response-local decoding limit added work to path and evidence checks within bounded batches. No new SQL queries, destination reads or deployment changes were required. The adapter depends on the installed parser's syntax tree and rejects unknown node kinds. Omitted echoes and historical receipts still require destination review when relationships are in doubt. Standard insert relationship resolution, raw fallback and conversion remain in Slice 3C.4.

The initial 106 regression cases passed after correction. Overlapping focused runs passed 502 and 117 tests. The single full backend run passed 900 tests in 346.92 seconds. Pytest, Ruff, frontend typecheck, 41 frontend tests, production build and Git whitespace checks exited 0. Vitest reported a non-failing jsdom navigation warning. Suite duration includes the new cases and does not measure throughput.

## 2026-12-27 | M8.1 Slice 3C.3 Corrective | Creation receipts and repair relationships

Clean `main`, `origin/main` and the live remote matched `4d953e6606a197824354af816fd0dd4a2ff2f5e1`. Before production edits, the new cases in `tests/unit/test_repair_intent.py` and `tests/unit/test_write_responses.py` produced 10 failures and 4 passes, then 61 failures and 6 passes. The fixture used a real migration refusal, approved `ABS("budget")` for source P=89, a separate ledger and an HTTP transport committing to SQLite with enforced foreign keys.

| Baseline evidence | Observed destination and recovery |
| --- | --- |
| Duplicate IDs 8 and 7, or ID 7 with negative success and creation flags | P=8 committed. The runner published 7, linked C to the unrelated row and released D. Parity passed. Undo deleted D/1, C/1 and P/7, leaving only P/8. |
| Contradictory configured 429, refreshable 401 or keyed 503 | Two parent requests committed P=8 and P=9. Only 9 was published. Undo removed D/1, C/1 and P/9 and left 7 and 8. |
| Contradictory 401 without refresh | One commit created 8. The ledger recorded rejection and allowed empty Undo to report rollback. |
| C received integer 8 but stored and echoed 7 | The destination join reached P=7 while the saved submission referenced 8. C and D succeeded, parity passed and Undo removed D/1, C/1 and P/8. A string echo of 8 also passed. |
| Cancellation or response loss | Dispatch protection survived restart and blocked Undo. The earlier migration parity snapshot remained visible as passed. |

Normal JSON decoding discarded earlier members. Success handling extracted a key without validating the whole acknowledgement. Authentication, keyed transport and rate-limit handling could resend before the adapter saw the evidence. Repair checked the primary key alone. YAML also accepted conflicting configured and direct values, and a bad middle key survived prefix recovery.

Under `src/gtadx/`, `strict_json.py` rejects numeric overflow. `connectors/http_receipts.py`, `http_resilience.py`, `openapi.py` and `yaml_spec.py` share strict response decoding, refusal checks and operation-specific creation evidence. The existing OAuth callback guards both challenges. YAML compiles selectors outside row loops. `graphql.py` mutations and YAML graph and bulk JSON paths use strict decoding. `connectors/base.py`, `odata.py`, `engine/cycle_patch.py` and `repair.py` compare exact optional echoes, including deferred nulls and wrapped changeset fields. `engine/reconcile.py`, `runner.py` and `hitl/ledger.py` guard parity and keep the original snapshot intact.

After correction each initial contradictory parent reply resulted in one POST, no mapping, no descendants and no deletes. The disputed child remained at P=7 with only P=8 verified and D absent. Reopening state blocked runner and manager Undo and API reapplication. Valid repairs with and without echoes deleted only D/1, C/1 and P/8. Genuine throttling and authentication challenges each incurred one safe retry. The mixed batch retained two verified rows and one refusal alongside the disputed row, reusing the fourth request key for the permitted retry.

`docs/FRD.md` v3.28 and `docs/ARCHITECTURE.md` record the contract. The exact `docs/frd_history/FRD_v3.27.md` archive has blob `252027d57f00135bd930e8d8019b5c0650be152d`. Deployment is unchanged. Strict receipt parsing and typed comparisons add local CPU work, with response-scoped caching and bounded Arrow batches. No per-row database queries or additional destination reads were added. Unknown refusal envelopes can require manual review. Missing echoes and historically discarded evidence cannot prove actual stored joins. Standard insert resolution, source fallback and conversion remain in Slice 3C.4.

The first 81 regression cases passed after the fix. Overlapping focused runs passed 526, 309 and finally 313 tests. The single full backend run passed 784 tests in 331.68 seconds. Pytest, Ruff, frontend typecheck, 41 frontend tests, production build and Git whitespace checks exited 0. Vitest reported non-failing jsdom navigation and React `act()` warnings. Suite timing includes 96 additional tests and does not measure throughput.

## 2026-12-27 | M8.1 Slice 3C.3 | Durable repair and dependent replay

On clean main at `e5a134c84bfd19437be3781e3b944b0e762ee5eb`, the first ten cases in `tests/unit/test_repair_intent.py` failed. A real migration refusal, approved DuckDB repair, committed SQLite insert and lost acknowledgement produced two destination rows after restart. Cancellation, process exits on both sides of dispatch and a failed local commit left no outstanding repair evidence. Registration failure did not prevent a write. Changed inputs, rule, run and embedded hash passed the old approval check.

Under `src/gtadx/`, `engine/self_heal.py` previews sparse transformations and seals the input and output digests. `hitl/ledger.py` reads Gate 4 evidence strictly. `engine/repair.py` validates the decision, membership and payload, then executes the stored plan in dependency order. `engine/runner.py` retains untranslated refused inputs and alternate namespaces and gates parity on settled work. `engine/cycle_patch.py` shares relationship checks and dispatch with a separate repair origin. `connectors/base.py` and `engine/bulk_resilience.py` check receipt consistency before accepting outcomes or retrying a refusal.

`engine/state.py` adds nullable evidence columns, a repair index and source alternate lookup storage. Registration commits the attempt and dispatch evidence before I/O. Settlement uses the existing claim, dispute and publication transaction. Restart and Undo compare the resulting records, aliases and compensation entries in bulk. `api/manager.py` and `api/app.py` guard execution, approval and resume conflicts. Ordinary resume cannot reopen a migration refusal after Gate 4 starts.

The final focused run passed 197 tests. The single full Windows run passed 688 backend tests in 324.13 seconds. Backend tests, Ruff, frontend typecheck, 41 frontend tests, the production build and Git whitespace checks all exited 0. Coverage includes real process termination, mixed receipts, attempt limits, registration and settlement faults, enforced joins, sparse defaults, approved aliases, ambiguous keys, required cycles, parent and patch restart, compensation integrity, completion and Undo.

`docs/FRD.md` v3.27 and `docs/ARCHITECTURE.md` describe the contracts. The exact v3.26 archive in `docs/frd_history/FRD_v3.26.md` matches baseline blob `9ed50ff15eb3df438aa85c20b32fd8eb57188fdc`. Deployment is unchanged.

The local preview adds transformation work. Arrow batches are bounded at 1,000 rows, and field and type combinations can increase request counts. Bulk evidence and parent indexes scale with run size. Keep one active owner and retain the state database. Interrupted registrations may include unsent rows. Uncertain effects, incomplete atomic groups and historical writes without evidence require review. Slice 3C.4 still needs to address permissive standard insert conversion, raw reference fallback and alternate-key collisions.

## 2026-12-27 | M8.1 Slice 3C.2 Corrective | Cyclic receipt and recovery evidence

On clean main at `d9f49079d32029b22916831b4b3d82e68ba2a70b`, the initial regression set in `tests/unit/test_cycle_patch.py` and `tests/unit/test_graph_receipts.py` had 38 failures and 11 passes. OpenAPI and YAML accepted duplicate identity, relationship and error fields. A contradictory 409 reopened after rejection. Repeated contradictory responses produced five requests for a configured 429 and three for a keyed 503. JSON and multipart OData could discard an outer relationship and publish an inconsistent changeset. Altered compensation fields, values and additional entries survived restart and direct Undo preflight. A changed selector survived restart. Further tests caught duplicate 401 evidence before authentication handling and a conflicting outer OData 429 before rate-limit retry.

`src/gtadx/strict_json.py` shares duplicate detection across HTTP, OData and ledger reads. In `connectors/http_resilience.py` the shared OpenAPI and YAML patch path checks the complete receipt before extraction or retry. An optional challenge check in `auth/oauth.py` lets the adapter withhold authentication replay. `connectors/odata.py` validates direct and wrapped fields against each correlated operation and holds the entire changeset on conflict.

`engine/state.py` commits a compensation digest and ordinary patch origin with each verified settlement. Restart and Undo compare both ledgers in bulk, including exact field presence and types. Direct Undo accepts already compensated checkpoints. `engine/self_heal.py` marks independent repair entries without adding repair intents. The additive upgrade leaves older evidence intact. Unbound ordinary successes require manual review. The digest checks correspondence within retained state and assumes one active owner. Reads and comparison memory scale with the relevant ledger entries. No per-row reads, remote verification or deployment changes were added. Standard insert conversion and self-heal intent, conversion and sparse update limitations remain.

`docs/FRD.md` v3.26 and `docs/ARCHITECTURE.md` describe the correction. `docs/frd_history/FRD_v3.25.md` matches baseline blob `7f368452d604ecc90aefeade4e55cf05d3099bd5`.

The focused suite passed 351 tests. The final corrective set passed all 57 cases. The single full Windows run passed 638 backend tests in 304.77 seconds. Ruff, frontend typecheck, 41 frontend tests, production build and whitespace checks all exited 0.

## 2026-12-26 | M8.1 Slice 3C.2 | Durable cyclic relationship patches

On main at `77ce01e81b4aa450b1bb8e6e564d2f903597028b`, eight full-runner cases in `tests/unit/test_cycle_patch.py` failed before production changes. SQLite with FK enforcement lost one sparse relationship. A text reference `007` reached the integer receiver as `7`. Reopening state repeated a successful mutation. A missing parent and a lost response left no patch intent. A verified refusal, a conflicting destination ID and an unknown effect all allowed completion.

In `src/gtadx/engine/`, `runner.py` caches deferred fields, shares alternate indexing with graph binding and stops subsequent waves on incomplete patches. `cycle_patch.py` validates published selectors and parents, hashes the typed operation and sends bounded batches with identical field presence. `state.py` adds nullable digest and diagnostic columns plus a partial index. It commits phase registration before dispatch and commits each batch's outcomes and exact compensation fields together. Original migration intents, ownership, canonical mappings and aliases remain intact. Staged approvals can restore merged aliases from the published crosswalk. `bulk_resilience.py` checks refusal consistency before retry. `self_heal.py` blocks application while patches remain incomplete.

In `src/gtadx/connectors/`, `base.py` defines the patch refusal check. `sql.py` and `file_export.py` require an exact selector and one affected row. `http_resilience.py`, `openapi.py`, `yaml_spec.py` and `odata.py` preserve scalar selectors and check conflicting receipts. The tests inspect Arrow and HTTP payloads, actual joins, mixed outcomes, local failures, process exits, restart, schema upgrade, API guards and Undo. The focused suite passed 247 tests. Full Windows verification passed with 581 backend tests in 345.81 seconds, Ruff, frontend typecheck, 41 frontend tests and the production build. All returned exit code 0.

`docs/FRD.md` v3.25 and `docs/ARCHITECTURE.md` document the lifecycle. `docs/frd_history/FRD_v3.24.md` matches baseline blob `d4013badd5d8f77da64c669bb64780d0c32b94e3`. No deployment changes are required.

Registration and lookup memory scale with the phase and parent indexes. Sparse field combinations can increase request counts. An interruption holds unsettled registered rows, including any unsent batches, for destination review. A single active owner and retained state are still required. Standard inserts still use permissive parent conversion. Self-heal repairs, dependent replay and repair patches still lack independent dispatch intents. Repair patches retain permissive conversions and sparse-row exposure. Historical writes cannot be reconstructed from missing receipts.

## 2026-12-26 | M8.1 Slice 3C.1 Final | Lossless external graph identity

At `067922c`, the full runner confirmed the reported collision. The verified parent was text `007`. With foreign keys enforced, SQLite joined integer A.parent to text P.id `7` and reported zero violations. A, B and Child all succeeded. Without the second parent the commit failed. Malformed text reached SQLite and overflow raised during Arrow conversion. Both HTTP adapters dispatched the unsafe case. Four of six initial runner cases and three of fifteen wire and restart cases failed before the fix.

`src/gtadx/schema/ir.py` checks text lengths and exact signed INT64 round trips against both destination fields. `src/gtadx/engine/runner.py` selects the converter per external graph edge and checks cached IDs before registration. Unsafe values use the existing durable local hold. Prior intents remain subject to review and Undo checks. No new queries, schema discovery, state migrations or deployment changes are required.

`tests/unit/test_graph_intent.py` covers enforced joins, both HTTP request bodies, conversion boundaries, mixed fields, restart and a changed SQLite column after registration. The focused graph and receipt suite passed 103 tests. A final 26-case subset passed with the physical schema change. `docs/ARCHITECTURE.md` and `docs/FRD.md` v3.24 describe the contract. The v3.23 archive matches baseline blob `a7845795467a6cc332b14819198f637694f23dff`.

Full Windows verification passed with 528 backend tests in 467.19 seconds, Ruff, frontend typecheck, 41 frontend tests, production build and Git whitespace checks.

Remaining exposure from inspection only

- Standard inserts in `runner.py` still use permissive `_coerce_fk_value` on parent-map IDs. Cyclic patches use it for the row primary key and deferred reference-map IDs.
- In `engine/self_heal.py`, dependent writes coerce the published parent ID. Deferred repair patches coerce both their primary key selector and referenced crosswalk IDs.
- Both helpers accept noncanonical integer spelling and return unparseable strings unchanged. These paths still lack parent field verification. This slice does not repair historical writes or infer narrower native integer widths absent from the canonical catalog.

## 2026-12-26 | M8.1 Slice 3C.1 Closing | External graph destination keys

At `d52fd55`, the real runner published P900 for source parent 7. The enforced SQLite join in `tests/unit/test_graph_intent.py` found A linked through code P900 to unrelated ID 7, with zero foreign key violations. Without a collision the same dispatch failed at commit. A test adapter publishing an encoded composite ID also linked to an unrelated row through one component.

`src/gtadx/schema/ir.py` checks whether a scalar ID identifies the referenced field, including catalogs that flag multiple key columns without listing them. In `engine/runner.py` each external graph edge checks that condition independently before using cached parent IDs. The ledger has no verified alternate-field values. The existing local hold protects the group and its dependents across restart without deriving evidence from source rows. Internal references, constants, group digests, settlement and Undo retain their existing paths.

`docs/FRD.md` v3.23 and `docs/ARCHITECTURE.md` document this boundary. The v3.22 archive matches the baseline blob. No deployment changes are required.

Windows verification passed with 73 focused tests, 498 backend tests in 472.16 seconds, Ruff, frontend typecheck, 41 frontend tests, production build and Git whitespace checks.

Separate follow-up findings from inspection only

- Standard inserts in `runner.py` assign IDs from parent maps after source lookup.
- Cyclic patches in `runner.py` assign IDs from reference maps to deferred fields.
- Dependent repair and deferred repair patches in `engine/self_heal.py` assign crosswalk IDs directly.

These paths still lack destination-field verification. This change neither discovers alternate values nor repairs previously committed relationships.

## 2026-12-25 | M8.1 Slice 3C.1 corrective | Graph relationships and OData evidence

At `dc88626` the first calibrated regressions failed in 12 of 13 runner cases and 10 of 15 standard OData cases. With SQLite foreign keys enforced, A pointed to unrelated parent 7 even though the runner had published P900. Missing and ambiguous references released the graph and child. YAML and OData both sent merged alias 2. An outer error or conflicting 201 identity released the child. A contradictory 400 triggered a second graph request on restart.

`src/gtadx/engine/runner.py` resolves source alternate keys by edge, follows merge lineage and checks internal membership or verified parent publication before registration. `engine/state.py` joins canonical crosswalks to successful records and intents, binds relationship inputs to the group digest and persists local holds. A previously registered group that loses its parent evidence requires review. No new tables or deployment settings are needed.

`connectors/base.py` identifies mapped relationships. `connectors/yaml_spec.py` and `connectors/odata.py` serialize internal references by target entity and preserve constants even when their values collide with member IDs. Standard and grouped OData writes check envelopes, operation outcomes and direct and wrapped identities before exposing keys or authorizing retries. Additional tests caught duplicate JSON fields and an outer HTTP refusal policy masking successful operations.

`tests/unit/test_graph_intent.py` verifies P900 in the destination, alternate and alias resolution, durable holds, restart, Undo preflight and serialized requests. `tests/unit/test_graph_receipts.py` covers composite keys, contradictory responses, verified refusals and multipart evidence. The v3.21 archive matches the baseline blob. `docs/FRD.md` v3.22 and `docs/ARCHITECTURE.md` describe the corrective scope.

Windows verification passed with 71 focused tests and 493 backend tests in 449.08 seconds, Ruff, frontend typecheck, 41 frontend tests, production build and Git whitespace checks.

The ledger still requires a single active owner. Earlier digests without matching relationship evidence require review. Database tests use local SQLite files and protocol tests use simulated HTTP responses. Cyclic patch execution and repair intent integration remain outside this slice.

## 2026-12-25 | M8.1 Slice 3C.1 | Durable atomic graph execution

At `2f17291` all 11 initial runner regressions failed. A timeout or cancellation after two SQLite inserts left both destination rows in place while Undo reported `ROLLED_BACK`. Aborting record publication for B left A marked successful. Reopening a successful run produced a second graph call after the child write. The adapter regressions then exposed nine failures in twelve cases, including a mismatched graph envelope and conflicting changeset evidence.

In `src/gtadx/engine/state.py`, two nullable digests and a partial index extend the existing write intents. Registration commits all canonical members before dispatch. Grouped and standard settlement share claim checks and publication helpers. `engine/runner.py` checks the plan and transformed inputs on restart, reuses completed groups and holds dependents after unsafe outcomes. `engine/self_heal.py` excludes grouped rows from individual repair and checks unresolved parents before dependent replay.

`connectors/base.py` checks entity-scoped coverage and a single consistent outcome. `connectors/odata.py` and `connectors/yaml_spec.py` retain protocol evidence for verified rollback and reject contradictory acknowledgements. `tests/unit/test_graph_intent.py` exercises separate SQLite files, process exits on both sides of the remote commit, cancellation, failed registration and settlement, repair, dependent release, restart and Undo. `tests/unit/test_graph_receipts.py` covers protocol envelopes and correlation. The v3.20 archive matches the baseline blob. `docs/FRD.md` v3.21 and `docs/ARCHITECTURE.md` describe the boundaries.

Windows verification passed with 64 focused tests, 460 backend tests in 405.66 seconds, Ruff, frontend typecheck, 41 frontend tests, production build and Git whitespace checks.

The ledger still requires one active owner and retained SQLite storage. Interrupted calls require destination review even if the process stopped before sending. A legacy graph with no recorded evidence cannot be reconstructed. Tests used local databases and simulated protocol responses. No deployment changes were needed.

## 2026-12-25 | M8.1 Slice 3B.2 closing | Bulk rejection evidence and SQL transaction outcomes

At `b34a9a3` the first focused run had 12 failures and 10 passes. A mocked async job committed parent 901 to SQLite and returned its ID and a positive creation flag with a receipt error in the failed stream. The reopened ledger had no unresolved write. The real SQLAlchemy connector reported A as successful after both a unique constraint and an after-trigger rolled back the transaction. A separate test showed A and a later committed C both claimed the reused key 901.

In `src/gtadx/connectors/yaml_spec.py`, correlation retains the matched input for checking configured result fields. A same-field ID echo can accompany validation failure. A creation claim or unexplained ID requires review. A further regression caught an unmatched conflicting receipt hidden by otherwise complete validation rows. `tests/unit/test_bulk_acknowledgements.py` covers these cases and verified siblings. `tests/unit/test_response_correlation.py` checks the job request sequence, surviving parent, withheld child, restarted ledger, blocked redispatch, approved repair and Undo.

In `src/gtadx/connectors/sql.py` the SQLite driver’s transaction state bounds the provisional results revoked after a native constraint rollback. No extra queries or per-row commits are needed. `tests/unit/test_sql_write_outcomes.py` verifies destination rows, intents, compensation evidence, mappings, children, restart, eligibility and Undo. The baseline already preserved A on ABORT and left a surviving FAIL row uncertain. A deferred foreign key failure at commit and loss of acknowledgement after commit both already propagated out of SQLAlchemy and kept intents dispatching, despite opposite destination outcomes. The tests retain those controls and cover unexpected transaction loss.

`docs/ARCHITECTURE.md` and `docs/FRD.md` v3.20 document the rules. The archived v3.19 matches the baseline Git blob. Windows verification passed with 425 backend tests in 381.98 seconds, Ruff, frontend typecheck, 41 frontend tests, production build and Git whitespace checks.

Evidence still depends on accurate result field declarations. Native rollback detection is SQLite-specific. Lost commit acknowledgements and historical claims require destination review. Live endpoints and other database engines were not exercised.

## 2026-12-25 | M8.1 Slice 3B.2 corrective | Rejection evidence and bulk job identity

At `43ec1d1` the focused baseline run had 25 failures and three passes. In `tests/unit/test_response_correlation.py`, a mocked MCP tool and a custom adapter each committed parent 901 to SQLite and reported an error. Neither left an unresolved write on restart. A job response with a boolean ID led to a PUT. The regressions now verify one submission, the surviving parent, an uncertain intent and unresolved compensation entry, no crosswalk or child, and blocked redispatch, resume, previously approved repair and Undo.

Under `src/gtadx/`, `connectors/base.py` requires positive non-application evidence. Dispatch checks prefixes and combined results, and `engine/state.py` reclassifies copies and mutations before selecting ledger entries in the existing transaction. `connectors/mcp.py` keeps tool errors uncertain. `connectors/sql.py` checks SQLite constraint failures against the connection change counter. A trigger raising FAIL after insertion can leave the row in place. `connectors/file_export.py`, `engine/bulk_resilience.py`, `connectors/graphql.py`, `connectors/odata.py` and `connectors/yaml_spec.py` identify verified refusals at their source. YAML validates the returned job ID before any follow-up request.

`tests/unit/test_write_replay.py` covers result mutation, suffix retry, direct settlement, SQL execution faults, invalid job receipts and integer job ID zero. The pre-write refusal fixtures in `test_write_intent.py`, `test_connection_probe.py` and `test_self_heal.py` now declare their evidence. `docs/ARCHITECTURE.md` and `docs/FRD.md` v3.19 describe the rules. The archived v3.18 matches the baseline Git blob.

Windows verification passed with 400 backend tests in 382.56 seconds, Ruff, frontend typecheck, 41 frontend tests, production build and Git whitespace checks.

Historical rejections still require destination review. The ledger relies on accurate adapter evidence. SQL failures without proof and accepted jobs with unusable receipts require reconciliation. Live endpoints, graph intent integration and recovery UI remain outside this correction.

## 2026-12-24 | M8.1 Slice 3B.2 | Write retry and replay safety

At `0150bbc` the first focused run had 23 failures and 34 passes. SQLite-backed tests in `tests/unit/test_response_correlation.py` reproduced the extra POST after a committed 422 and the missing review entry after a GraphQL receipt failure. Reopening the ledger now preserves the surviving row, withholds its key and dependent writes, and blocks repair, resume and Undo. Verified sibling results still settle.

In `src/gtadx/connectors/`, `base.py` separates non-application evidence from a keyed replay guarantee. `http_resilience.py` limits exact replay to the buffered request within a dispatch. `openapi.py`, `odata.py`, `graphql.py` and `yaml_spec.py` no longer negotiate headers by repeating mutations. GraphQL payload refusals require documented codes. OData retains proven atomic refusals and requires a token challenge for CSRF refresh. Later job failures cannot resubmit creation. In `engine/bulk_resilience.py` and `engine/runner.py` every dispatch now requires evidence before retry or bisection. Existing intent and settlement transactions, authentication refresh and guarded reads remain in place.

`tests/unit/test_write_replay.py` checks transport loss, false retry hints, throttling, exact keys and bodies, replay exhaustion, CSRF refresh and job stages. Existing bulk, write response, GraphQL, header, Undo and integration fixtures declare the refusals they actually enforce. The control-plane integration test caught a loss of repair grouping. Confirmed HTTP refusals now retain a structured diagnostic identifier without copying free-form details. The original repair and Undo assertions pass. `docs/ARCHITECTURE.md` and `docs/FRD.md` v3.18 describe the decisions. The archived v3.17 matches the baseline Git blob.

The first full backend run had 370 passes and one control-plane repair failure. After preserving the diagnostic identifier and declaring the fixture's pre-write refusal, all 371 backend tests passed in 265.76 seconds. Ruff, frontend typecheck, 41 frontend tests, production build and Git whitespace checks passed.

The guarantees depend on accurate endpoint contracts, key scope and retention. Live endpoints and historical duplicates remain unverified. Graph, separate patch and repair intent integration and manual recovery remain outside this slice.

## 2026-12-24 | M8.1 Slice 3B.1 corrective | Response correlation and uncertain writes

At `a7390ce` the first focused run had 19 failures and 11 passes. Reversed JSON responses swapped keys 901 and 902. Uncertain GraphQL replies left no review entry. A redirected receipt supplied its own ID and 307 or 308 sent a second POST. The multipart parser also counted the nested changeset wrapper as a reply.

Under `src/gtadx/connectors/`, `odata.py` uses the standard MIME parser and validates request identity before mapping JSON or multipart results. `graphql.py` separates validation refusals from execution uncertainty by alias. `http_resilience.py` disables automatic redirects per write through authentication refresh. `base.py` classifies redirected writes as uncertain. `yaml_spec.py` identifies reads explicitly and stops redirected job submissions. OpenAPI inherits the shared protection. The existing SSRF transport, state transactions, replay guards and compensation checks remain in place.

`tests/unit/test_response_correlation.py` exercises mock transports backed by SQLite commits, parent and child records, connector counts, restart, an earlier repair plan, resume and Undo. `test_graphql_driver.py` now expects uncertainty for an execution error while preserving sibling success and validation rejection. `docs/FRD.md` v3.17 and `docs/ARCHITECTURE.md` document the rules. The v3.16 archive matches the baseline Git blob.

Windows verification passed with 335 backend tests in 320.33 seconds, Ruff, frontend typecheck, 41 frontend tests, production build and Git whitespace checks. A separate check matched 10,000 shuffled OData responses and rejected duplicate coverage and repeated MIME Content-ID headers.

Historical incorrect mappings need destination review. Adapters still depend on truthful operation IDs, atomicity and validation contracts. Redirected writes require reconciliation and a canonical endpoint. Live endpoints, broader retry capabilities and additional pre-dispatch intent paths remain outside this correction.

## 2026-12-24 | M8.1 Slice 3B.1 | Write responses and destination identity

At `ee31912` the first run of `tests/unit/test_write_responses.py` had 12 failures and two passes. A 408 or 500 followed by a different row's 429 and 422 could lead to false Undo success. OpenAPI treated 202 and 204 as rejections. YAML published unverified keys. The tests use mock HTTP calls backed by real SQLite mutations and check restart, parent survival, child calls, crosswalks, intents, resume and Undo.

Under `src/gtadx/connectors/`, `base.py` classifies results and validates prefix membership separately from fulfillment. `engine/bulk_resilience.py` uses the shared status rule. `openapi.py` and `yaml_spec.py` preserve pending and fulfilled responses. YAML client-assigned primary keys require an explicit endpoint contract. Focused regressions also exposed key substitution in `mcp.py`, `odata.py` and `sql.py`, and an ambiguous OData changeset treated as a rollback. `graphql.py` checks returned keys and pending or empty responses.

`engine/state.py` includes applied unknown writes without keys in indexed review lookups. `tests/unit/test_self_heal.py` checks an existing repair plan and `test_mcp_bridge.py` checks missing keys. The v3.15 archive matches the baseline Git blob. `docs/FRD.md` v3.16 and `docs/ARCHITECTURE.md` document the contract.

Windows verification passed with 303 backend tests in 323.60 seconds, Ruff, frontend typecheck, 41 frontend tests, production build and Git whitespace checks. An additional 18 mixed-prefix cases preserved ambiguity and rejection separately. In an analyzed SQLite ledger of 12,000 successful writes the missing-identity index located the one keyless row.

Remaining risks include historical guessed keys, incorrect adapter declarations and unverified live endpoints. Retry capability policy remains for 3B.2. Additional dispatch intent paths remain for 3C.

## 2026-12-24 | M8.1 Slice 3A | Durable migration write intent

At `22a6001` the first ten cases in `tests/unit/test_write_intent.py` failed. Two destination rows survived timeout, cancellation and abrupt worker exit while Undo preflight found no blocker. A connector TypeError produced two writes and a gateway timeout produced five. A later transport test observed three POST attempts after a lost response.

Under `src/gtadx/engine/`, `runner.py` commits standard migration eligibility through `state.py` before dispatch. The logical key includes the run, both entities, operation and canonical source ID. A second transaction publishes outcomes, compensation entries, claim revocations, aliases and record states. Unsettled inputs survive failed publication. The runner and `api/manager.py` share a snapshot of both ledgers before Undo. Resume and `engine/self_heal.py` check pending dispatches before further writes.

`engine/bulk_resilience.py` checks keyword compatibility before calling and guards ambiguous responses in standard migration. Under `connectors/`, `http_resilience.py` stops reissuing writes after a dropped response. `base.py`, `openapi.py`, `yaml_spec.py` and `profiles/salesforce_bulk_v2.yaml` distinguish explicit whole-dispatch rejection from missing evidence. `tests/unit/test_self_heal.py` checks an old plan. `test_m7_3_zero_dead_states.py` retains background retry with a zero processed count and checks refusal without that evidence. `docs/ARCHITECTURE.md` and `docs/FRD.md` v3.15 document the boundary. The v3.14 archive matches the original Git blob.

Windows verification passed with 285 backend tests in 313.25 seconds, Ruff, frontend typecheck, 41 frontend tests, production build and Git whitespace checks. Vitest reported non-failing jsdom navigation warnings. An in-memory SQLite trace counted two commits for 12,000 successful writes and 12,001 mappings. One additional outstanding input blocked compensation of all 12,000. The query planner used the partial dispatch index.

A crash before I/O can require conservative review of the entire batch. Recovery depends on the original ledger and truthful adapter evidence. There is no automatic resolution or backfill. Broader retry behavior remains for 3B. Graph, separate patch and repair dispatch integration remains for 3C. M8.1 remains in progress.

## 2026-12-24 | M8.1 Slice 2B | Creation claims and partial retries

At `f252da3`, the first focused run of `tests/unit/test_bulk_acknowledgements.py` had 12 failures and 12 passes. Independent creators published the same destination ID and malformed retry prefixes advanced the batch. Further red tests exposed stale mappings on upgrade and a duplicate source split across the retry boundary.

Under `src/gtadx/`, `connectors/base.py` and `engine/bulk_resilience.py` validate prefix membership, request offsets and combined coverage. `engine/state.py` checks indexed creation claims and revokes disputed mappings transactionally. `engine/runner.py` and `engine/self_heal.py` use the checked results before releasing dependents. The regression suite checks SQLite rows, crosswalks, calls, offsets, restart and compensation counts. `docs/ARCHITECTURE.md` and `docs/FRD.md` v3.14 describe the changes. The v3.13 archive matches the baseline Git blob.

Verification passed with 270 backend tests in 344.09 seconds, Ruff, frontend typecheck, 41 frontend tests, production build and Git whitespace checks. A separate in-memory SQLite check processed 12,000 claims in 15 batched lookups, retained 8,000 mappings and flagged both sides of 2,000 conflicts.

Adapters must still supply truthful identities and request counts. A later conflict cannot recall an earlier external side effect. The remote write and local ledger remain separate commits. M8.1 remains in progress.

## 2026-12-24 | M8.1 Slice 2A | Bulk acknowledgements and record mappings

At `59e37e6`, `tests/unit/test_bulk_acknowledgements.py` produced ten failures and one pass. Reversed successes swapped destination IDs. Missing and duplicate results broke destination survival or dependent key assertions. The new cases exercise actual SQLite parent and child rows, connector calls, restart, resume, rejection and valid Undo.

Under `src/gtadx/`, `connectors/base.py` separates uncertain acknowledgements from confirmed rejection. `connectors/yaml_spec.py` checks unique signatures and requires an explicit ordering guarantee for positional correlation. `engine/bulk_resilience.py` and `engine/runner.py` check source coverage. `engine/state.py` persists unresolved writes and `engine/self_heal.py` excludes them from replay. `docs/ARCHITECTURE.md` and `docs/FRD.md` v3.13 describe the contract. The v3.12 archive matches the previous Git blob.

`test_self_heal.py` checks that a prior plan cannot replay unresolved writes. `test_undo_evidence.py` also checks the acknowledgement status from a multi-job retry through a mock transport. The first full run identified identical projected orders in `test_m7_7_non_empty_reconcile_and_audit.py`. Its mock now declares its guaranteed order. The production profile retains the safe default. Explicitly echoed blanks can identify unique validation failures.

Final Windows verification passed with 253 backend tests in 326.97 seconds, Ruff, frontend typecheck, 41 frontend tests, production build and Git whitespace checks.

Incomplete history from older runs cannot be repaired automatically. Incorrect ordering declarations and unreliable destination echoes remain integration risks. A remote commit and local logging still cannot be atomic. M8.1 remains in progress.

## 2026-12-24 | M8.1 Slice 2 | Verified creation evidence for Undo

On the `7eb9b91` baseline the first isolated regression selection had 11 failures and 3 passes. SQLite lost both the existing and new rows after a mixed write and restart. Ambiguous repairs and dependent replay each triggered four deletes. A legacy log triggered an unowned cycle patch. The report also offered a retry for a permanent block. Later tests caught SQLite conflict replacement and replay of an acknowledged YAML upsert.

Under `src/gtadx/connectors/`, `base.py` defines the outcome contract. `sql.py`, `file_export.py`, `openapi.py`, `odata.py`, `yaml_spec.py` and `profiles/salesforce_bulk_v2.yaml` supply protocol evidence. Under `engine/`, `bulk_resilience.py` retains acknowledged prefixes and retry offsets. `runner.py`, `self_heal.py` and `state.py` share durable outcome recording and check every pending action before compensation. The existing SQLite action column distinguishes verified creates, updates, unknown outcomes and historical intent without a backfill.

`api/manager.py` and `api/app.py` serialize Undo and repair and expose blocked attempts. `Step4TransferReport.tsx` and `types/studio.ts` distinguish manual recovery from resumable failures. `docs/FRD.md` v3.12 and `docs/ARCHITECTURE.md` document the contract. The archived `docs/frd_history/FRD_v3.11.md` matches the prior Git blob.

Regression coverage spans `test_undo_evidence.py`, `test_bulk_resilience.py`, `test_enterprise_profiles.py`, `test_m7_2_write_path_and_ux.py`, `test_m8_0_sql_rules_and_rollback.py`, `test_yaml_and_ai_mapper.py` and `studio.test.tsx`. Existing positive checkpoint and ordering fixtures now declare verified creations. Separate historical SQLite fixtures prove that pending legacy inserts block Undo on reopen.

Final Windows verification passed with 241 backend tests in 202.69 seconds, including 16 Undo evidence cases. Ruff, frontend typecheck, 41 Vitest tests, production build and Git whitespace checks passed. Vitest emitted non-failing jsdom navigation and React act warnings.

Manual restoration still requires target history or backups. Evidence depends on truthful adapter responses and stable keys. A crash between remote mutation and local logging or a lost acknowledgement can require reconciliation. Live vendor endpoints and other SQL dialects remain unverified. M8.1 remains in progress.

## 2026-12-24 | M8.1 Slice 1A | Encrypted vault mutations

At `b6c2fc7`, the first 12 cases in `tests/unit/test_vault_mutations.py` failed. A second run confirmed that a 128-byte partial write changed the live file and that competing additions and delete/update pairs lost changes in both threads and spawned processes.

`src/gtadx/auth/vault.py` now requires integer version 1 and holds the lock across each read, modification and save. `src/gtadx/auth/_vault_file.py` coordinates writers through a stable sibling lock with a five-second contention limit. The OS releases the lock after a crash. Writers flush and sync a private encrypted sibling before atomic replacement. Linux also syncs the directory and reports an uncertain durable outcome if that step fails. Windows uses a protected access list at creation. `pyproject.toml` and `uv.lock` declare the already locked Windows-only `pywin32` dependency directly for access control.

`.env.example` corrects the keyless startup description. `docs/ARCHITECTURE.md` records filesystem limits. `docs/FRD.md` v3.11 adds FR-01.7 and `docs/frd_history/FRD_v3.10.md` matches the previous Git blob.

On Windows, all 16 mutation tests and 15 startup and broker tests passed. Three focused rounds of the four concurrent cases preserved both writers' changes. An isolated compatibility check opened a vault from `b6c2fc7`, exited a writer immediately before replacement, verified identical original bytes, then wrote successfully and reopened using the old reader. The final Windows access list remained protected.

A four-process check completed 12 additions and four deletions with exactly 12 expected profiles on reopen. Full verification passed with 223 backend tests in 228.47 seconds, Ruff, frontend typecheck, 40 Vitest tests, production build and `git diff --check`. Vitest emitted non-failing jsdom navigation and React act warnings.

Windows does not sync the directory entry here. A killed writer can leave a private encrypted temporary file. Local filesystem locking and atomic replacement must work for every writer. Linux and Docker execution and actual power-loss behavior remain unverified. M8.1 remains in progress.

## 2026-12-24 | M8.1 Slice 1 | Vault credential preservation

`src/gtadx/api/manager.py` selects the vault before opening SQLite. In `src/gtadx/auth/vault.py`, `open_local_vault` checks the existing v1 envelope without writing to it. Missing, blank or incorrect keys, damaged envelopes and read failures stop startup with redacted recovery guidance. Fresh keyless installations use a manager-local `MemoryVault`. Injected vaults and OS keyring selection retain priority over file initialization.

`tests/unit/test_vault_startup.py` initially reproduced ten failures with one compatibility case passing. The final focused run passed all twelve startup cases, including a simulated permission failure, plus three broker tests. Separate Python processes confirmed keyless isolation, byte preservation after failed starts and reopening with the original key.

`docs/ARCHITECTURE.md` describes selection and recovery. `docs/FRD.md` v3.10 adds FR-01.6. The archived `docs/frd_history/FRD_v3.9.md` matches the previous Git blob.

Verification passed on Windows. `uv run pytest` passed 207 tests in 272.15 seconds. `uv run ruff check src tests`, frontend typecheck, 40 Vitest tests, production build and `git diff --check` passed. Vitest reported non-failing jsdom navigation warnings.

Recovery still depends on the original key and an intact file or backup. Files previously encrypted with a discarded random key cannot be recovered by this change. M8.1 remains in progress.

## 2026-12-22 | M8.0 baseline

Revision `6b62b38` • [FRD v3.9](frd_history/FRD_v3.9.md) • [Architecture](ARCHITECTURE.md) • [Deployment](DEPLOYMENT.md)

The current operating boundary is one backend process with local state. A dedicated deployment per customer is the recommended starting point for a managed pilot. Shared hosting requires explicit tenant identity, enforceable resource limits and tested recovery.

### Current production capabilities through M8.0

This inventory describes implemented paths. Production throughput, recovery times and compatibility with individual customer systems remain unverified by this baseline.

| Workflow | Implemented behavior |
| --- | --- |
| Connect | Studio probes endpoints and discovers schemas. The API constructs SQL, OpenAPI 3, OData, GraphQL and declarative YAML connectors. File ingestion and export have separate drivers. MCP sessions can use injected connectors. |
| Authorize connections | The broker supports credential profiles, API keys, OAuth authorization code with PKCE, client credentials and token refresh. Outbound endpoint checks restrict private networks by default. |
| Match and approve | Canonical schemas, field mappings, relationship inspection, side-effect and sequence checks inform approval gates. M8.0 binds mapping expressions against empty DuckDB tables at validation time and rechecks mappings before profiling and writes. |
| Clean and review | Disk staging supports deduplication, survivor review and rule impact previews. M8.0 compiles structured conditions deterministically and checks that predicates return a Boolean. Schema checks cannot guarantee valid conversions for every input value. |
| Transfer | Dependency ordering, key remapping, batched writes, quarantine and dependent-row blocking support controlled replay. Background resume returns HTTP 202 on request. Studio displays live progress over WebSockets. |
| Verify and reverse | Reconciliation, approval history, PDF certificates and file exports support handover. M8.0 tracks rollback progress by chunk and resumes outstanding compensation work. Undo depends on target support for deletion and clearing references. External side effects can require manual remediation. |

### Current tech stack and deployment topology

| Layer | Components and operating constraints |
| --- | --- |
| Browser | Next.js 15 App Router, React 19 and TypeScript. The four-step Studio uses REST and ticketed WebSockets. Configure the public API origin and explicit CORS origins together. |
| Control plane | Python 3.12+, FastAPI, Uvicorn and asynchronous tasks. Run one worker and one replica. Session ownership, connector instances, active tasks and event delivery depend on process memory. Readiness endpoint is `/health/ready`. |
| Execution and storage | DuckDB stages data and spills to local disk. Arrow batches feed the execution engine. SQLite in WAL mode stores run and approval state. State database durability depends on the configured volume. No external queue or warehouse is required. |
| Deployment | Docker Compose supports local or VM operation. The preview splits Vercel and Render. Customer infrastructure can run the two container images behind controlled ingress. Private network access requires explicit configuration and restricted egress. |

### Top 10 architectural bottlenecks and production risks

Ranked by potential customer impact. Paths below are relative to `src/gtadx/` unless indicated. Counts are physical lines at the baseline revision.

| Rank | Evidence and failure mode | Recommended control |
| --- | --- | --- |
| 1 | `api/app.py::_get_session_id` accepts a caller-supplied session header and falls back to `default`. Clients omitting it share a namespace. The optional shared passcode cannot identify an operator or organization. | Bind ownership to authenticated tenant and user identities. Require explicit permissions for approval, download and rollback. Test cross-tenant access on REST and WebSockets. |
| 2 | `connectors/mcp.py::compensate` returns silently without a matching tool. `connectors/graphql.py::compensate` checks HTTP status but can miss mutation errors in a successful HTTP response. Rollback can appear complete while records remain. | Check undo capability before writes, parse application errors and verify target state before recording success. |
| 3 | `connectors/http_resilience.py` supports fallback when an endpoint rejects idempotency headers. A lost acknowledgement after a remote commit leaves replay vulnerable to duplicate writes on targets without deduplication. | Track uncertain outcomes separately. Reconcile by stable external key before retrying. Test disconnects immediately after commit. |
| 4 | `api/manager.py` holds live resources in memory. A restart can leave SQLite history intact while losing the connector, upload or background task required to continue. | Define recoverable checkpoints and required reuploads. Exercise termination during extraction, writes and rollback. |
| 5 | The private-network override broadens reachable destinations for the deployment. In a shared runtime, customer-selected endpoints could reach internal services beyond the intended integration. | Keep default SSRF checks enabled. Isolate private deployments and enforce destination allowlists at the network boundary. |
| 6 | `config.py` exposes session limits, but concurrent DuckDB staging, spill and export compete for the same disk. A single large run can exhaust capacity for other sessions. | Reserve disk before admission, bound concurrent work and test disk exhaustion during cleanup and export. |
| 7 | Local staging files, exports and SQLite history have different lifetimes. A hard stop can bypass normal shutdown cleanup. | Define retention per artifact, audit startup cleanup and verify deletion after forced termination and expiry. |
| 8 | `api/manager.py` (5,968 lines) combines ownership, connection construction, probing and run coordination. Changes to registration can bypass assumptions in eviction or access checks. | Add lifecycle contract tests, then separate the ownership registry, connector factory and task supervision. |
| 9 | `engine/runner.py` (2,709 lines) coordinates staging, writes and reversal. `connectors/yaml_spec.py` (2,324 lines) adds protocol-specific batch behavior. Partial outcomes can diverge between driver and engine. | Define common per-row outcome and checkpoint contracts. Exercise mixed success, expired credentials and interrupted compensation across drivers. |
| 10 | Studio's `Step1Connect.tsx` (3,778 lines) and `Step2MatchFields.tsx` (2,541 lines) concentrate asynchronous requests and selection state. Late responses can invalidate edits after a connection switch. | Test out-of-order responses and rapid switching. Extract request lifecycle and selection state into independently tested hooks. |

### Current test baseline

Local Windows checkout, 2026-12-22. Both suites ran against the unchanged application.

| Suite | Command | Passed | Failed | Skipped | Duration | Exit |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Backend, 195 collected | `uv run pytest` at repository root | 195 | 0 | 0 | 202.17 s | 0 |
| Studio, 2 Vitest files | `pnpm test` in `frontend/` | 40 | 0 | 0 | 21.64 s | 0 |

### Open decisions and suggested roadmap to commercial service readiness

1. **Before a customer pilot** decide who hosts each instance, who can approve cutover and which protocols qualify for writes. Dedicated instances add deployment overhead but contain private connectivity and resource contention. Require isolation tests and a published read, write, retry and undo matrix per supported target.
2. **Before paid cutovers** agree on retention, maximum data loss, recovery time and manual remediation ownership. Demonstrate restore, interrupted rollback and duplicate prevention against representative target sandboxes. Document escalation and reconciliation procedures.
3. **Before offering service levels** set workload limits and availability objectives from measured concurrency, disk usage and recovery drills. Instrument queue time, stage duration, uncertain writes and rollback failures without recording row contents. Assign alert owners.
4. **Before shared hosting** decide whether demand justifies shared infrastructure. Require tenant-bound authorization, quotas and audit trails. Introduce durable task ownership and shared artifact storage before adding replicas. Session affinity alone cannot recover a failed worker.
