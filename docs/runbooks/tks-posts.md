# tks: posts that are no longer public

tks marks a stored post **unavailable** when TikTok stops showing it to a logged-out reader ([`discovery-plan.md` §17](../tiktok/discovery-plan.md#17-posts-that-are-no-longer-public-approved-in-m8), [ADR 0007 §17](../tiktok/adr/0007-tks-data-model-and-contracts.md#17-settled-in-m8b-posts-that-are-no-longer-public)). It is never "deleted": a logged-out reader cannot tell a deletion from a post made private or removed by TikTok. Nothing is deleted from the store (D8).

## How it works

1. **A candidate.** During any list walk (an incremental check, a metrics walk, a backfill), a full `creator` list page is compared with the account's stored visible posts dated between the page's oldest post and the cursor it was asked with. A stored post that no page of the walk returned is a candidate.
2. **A confirmation.** The crawler reads the post's page once, by plain HTTP, on the walk's identity:
   - the page shows the post: it is refreshed from the page and stays visible (`result="visible"`);
   - the page answers a code in `tt.posts.unavailable.codes` (10216, made private; 10204, deleted or removed): the post is published as unavailable with the code and the exit's region (`unavailable`);
   - a code in `account_codes` (the account, not the post): nothing is marked (`account`);
   - a code in `region_codes` (10231, locked for the exit's country as gallery-dl reads it): the post is still there, so nothing is marked (`region_locked`);
   - any other code: nothing is marked, and the code is logged (`unknown_code`).
3. **Guards.** A page with fewer than `min_page_posts` posts marks nothing (0 in production: every page is compared, for the days from its cursor to the next page's); with more than `max_per_page` candidates on one page and `check_crowded` on (production, owner D-168) each is checked on its own page, up to `max_checks_crowded` a walk, until one is still public, which makes the page a reading problem (`reading_problem`); with it off none is checked. A walk that leaves some of them over doesn't count, so the account's next check walks again (`vanish_left` in the job's counters). Otherwise a check reads at most `max_checks` post pages (`deferred`). All crawlers together read at most `per_hour` such pages (30 in production), so the daily profile refreshes and new accounts keep their page loads; the rest is put off, which costs no request (`deferred` counts the same post on every walk). A page with neither the post nor a code (`no_answer`; a photo post's page is such a shell, so a vanished photo post cannot be confirmed) is asked for again after `ask_again_after` too. A page goes through another free exit while the walk's own paces its page loads. A post its page did not settle is asked for again after `ask_again_after` (`asked_lately`); a private, banned or gone account ends its check first, so its posts keep their status.
4. **The date.** `unavailable_since`, and the shared event's `status.since`, is the walk that first missed the post, the same for all posts it missed: many deleted together share one moment. Text, counts, comments and media stay as they were.
5. **Many removed at once.** When an account's video count falls by 10, or by a fifth and at least 3, its year is walked again at its next check (`tks_account_post_drops_total`; the scheduler looks every 10 minutes at the counts the reads stored).
6. **Afterwards.** An unavailable post's page is not read again. If a list returns it later, it is visible again; `post_status_changes` keeps every change.

A post the list leaves out but whose page still shows it (TikTok filtering the list for the viewer: T30) stays visible and is checked again by each walk over its date; `max_checks` bounds what that costs. A steady share of `result="visible"` is that, not an error.

**10204 is not proof of a deletion.** TikTok answers it for a post its author deleted and for one it removed, and yt-dlp reads it as "your IP address is blocked from accessing this post" (gallery-dl: "not available"). A lock by country seems to have its own code (10231), and tks had read the post from the same exits before, so a 10204 is a post no longer visible to us. Say "no longer visible", never "deleted". A fall of the account's video count at the same time supports a deletion.

Read it in the API: `GET /v1/accounts/{account}/posts?status=unavailable` (each with `unavailable_since`, `status_code`, `status_region`). Metrics: `tks_post_vanish_total{result}`, `tks_post_status_changes_total{status}`.

To turn it off: `TKS_TT__POSTS__UNAVAILABLE__ENABLED=false` on the crawler.

## Unknown codes

`TksPostPagesUnknownCode`: post pages answered codes that tks does not know to mean a post is gone, so those posts stay visible.
1. Find the codes in the crawler's logs: `post page answered a statusCode not known to mean a post that is not public code=…`.
2. Do not add a code from a guess. Put it on the owner's next probe list (T34 in `open-questions.md`): the probe reads the page of a post known to be private, deleted or removed, and records the code.
3. Once confirmed, add it to `tt.posts.unavailable.codes` (or `account_codes` if it is about the account) in the deployment's config, and record it in T34. The next walks over those posts' dates mark them.

## Many posts missing at once

`TksPostsVanishingAtOnce`: list pages left out many stored posts of which at least one is still public (with `check_crowded` off: any page with more than `max_per_page` missing), so tks marked none of the rest. The limit is 50 posts in 6 h, or 0.05 per active account if that is more.
1. Is the canary failing or promoting `creator_list` ([tks-canary.md](tks-canary.md))? Then the list changed: fix that first.
2. Look at the accounts in the crawler's logs (`a list page left out many stored posts, one still public`): the same few accounts on every walk are TikTok hiding their posts from this viewer.
3. If many accounts show it, TikTok may be filtering the list for the exit's region (T30): compare with another tier.

## Empty post lists

`TksListHidesStoredPosts`: post-list pages come without a post although visible posts are stored for the week before their cursor. (Empty pages with nothing stored there are normal: the list covers about a week, and quiet accounts have empty weeks. `tks_list_empty_pages_total{stored="none"}` counts those, and `TksOptionalFieldDrift` does not.)
1. Look at captured answers of `creator_list` (`tt.capture_raw: all` for a while). Posts under another name than `itemList`: add the path to `internal/tt/parse/posts.go`.
2. Really empty: compare with another exit and tier, and look at the canary ([tks-canary.md](tks-canary.md)).
3. When it is fixed, the next checks read back to the last post they know; nothing needs to be replayed for a gap within the walk's 30 days.
