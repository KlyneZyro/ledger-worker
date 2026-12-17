# Status report: week of <date>

**Done**
- Stripe dispute webhook: disputes now raise a high alert with the evidence deadline (PR #12, merged after review).
- Retry fix: 429s with a long Retry-After reschedule the job instead of blocking the worker (PR #13, CI green, waiting on review).

**Next**
- Add the "sending" marker for Twilio SMS to close the duplicate-on-crash window.
- QA the lead form on desktop + mobile (iOS Safari, Android Chrome) before marking it done.

**Blocked / need from you**
- Twilio A2P 10DLC brand + campaign registration needs your EIN and business details.
- OK to enable Resend live sending? Free tier covers ~3k emails/month. Anything above that is paid.

**Risks**
- Dead jobs this week: 2 (both invalid phone numbers, alerted, no retry loop).
