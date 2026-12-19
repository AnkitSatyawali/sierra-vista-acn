# Lumenfield member export v2 (synthetic)

This data is synthetic.

| v1 | v2 |
|---|---|
| member_id | subject.id |
| first_name / last_name | subject.name.given / subject.name.family |
| phone | telecom.phone |
| preferred_language | language (ISO code, e.g. `es`) |
| risk_tier | risk.tier (string, e.g. `"T3"`) |
| open_gaps | care_gaps[] of {measure, status: open/closed} |
| contact_prefs | consent.outreach: `granted` / `revoked` |
| deceased_date | vital_status {deceased, date} |
| (none) | record_updated_at (ISO-8601 UTC) |

Other fields keep their names. v2 is paginated the same way as v1. v1 ends 2026-12-17T00:00Z.