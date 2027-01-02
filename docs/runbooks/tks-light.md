# tks: light following

The owner's decision of 2027-01-02 (platform D-232, REQ-032): accounts that matter less are followed lightly, so that the same addresses and disk carry more of them. Setting: `tt.light` (`internal/tt/scheduler/light.go`, `internal/tt/stage/light.go`).

## Who is followed fully

1. Accounts asked for as HOT (`registry.account_request.v1`). tks reads those requests only while `tt.hot.enabled` is true, as it is in production.
2. Accounts marked **important**: `"important": true` on `POST /v1/accounts` or `PATCH /v1/accounts/{account}`. `false` takes the mark away; leaving it out changes nothing. Any registered client may do either. Many at once, without an API key: `tksctl accounts important FILE [--off]` (`/dev/stdin` works), an account a line as for an import. It marks those on the schedule, adds none, changes nothing else of them and prints counts only.
3. The `full_top` (1,000) others with the most comments a day: TikTok's own counts of their posts of the last 30 days, or what discovery saw of an account not read yet.

Everyone else is light, the accounts the owner registered too. The leader works it out every 30 minutes. An account goes **up at once**: its next check reads the last 30 days in full, whatever light following left out of them. It goes **down** once it has been below the line (less a tenth) for 7 days.

## What a light account gets

| | Full | Light |
|---|---|---|
| New posts | every 2 h 45 min | the same; every 6 h if it posts less than weekly |
| Media | `tt.media.max_age` | posts under 72 h |
| Comments | every post, whenever they grow | posts with at least 10; TikTok's top 50 (one request); a day after the post, and on day 7 if they grew by a quarter |
| Replies | every thread | the one quoted beside a comment, and the 5 largest threads of at least 4 replies, one page each |
| Older posts | 30 days daily, a year weekly | 8 days daily |
| Profile page | daily | weekly |
| First read | a year, or `tt.discovery.first_read_days` | 30 days |

What is lost by it: the exact follower count and the link in the bio are up to a week old; older posts' counts no longer move, and their removal is noticed only while they are on the list's first page; comments deleted are not marked, since a partial read proves no deletion. Nothing stored is deleted.

## How a partly read post looks

`Post.coverage` on `content.post.v1`: `comments_state` `COMMENTS_STATE_PARTIAL`, `reason` `"limit"`, with `comments_collected`, `replies_collected`, `comments_reported` and `completeness`. Every comment and reply of such a look carries `selection` `COMMENT_SELECTION_TOP` on `content.comment.v1` (contract v1.22.0), so that nobody takes them for a fair sample. Once the account is followed fully, the whole read of its last 30 days sends the same comments once more without it (`tt.comments.top` keeps the mark). A post whose comments and replies were all read at a look is `COMPLETE`, and its comments carry nothing. A post with fewer than 10 comments is not read, so no coverage goes out for it: its state stays what it was (`NOT_READ` if it never was).

## How an account is followed, for the readers

Every list job of a followed account (checks, walks, first reads, on-demand reads) says so on `collection.coverage.v1`: the counter `tt.light` is 0 (a new post would be read in full now) or 1 (lightly); in record mode, how it would be. 0 is written too; a job without it says nothing. Never why: the marks are confidential.

## Switching it on

1. `tt.light.mode: record`. Nothing is read differently. `tks_accounts_by_following{level}` shows who would be light, `tks_light_left_out_total{what}` what would be left out:
   - `small_post` and `look`: reads of a post's comments light following would not make;
   - `comment`, `thread`: what it would leave of the reads it would make;
   - `walk`, `page`: metrics walks and profile pages.
2. After a day, `tt.light.mode: on`, for the scheduler, the crawlers and the persister together. The accounts placed in record mode become light at their next check.
3. Back: `record` or `off`. Every account is followed fully again from its next check, and partly read posts are read whole as the walks meet them: that is a wave of work.

`tks_important_accounts` counts the marked accounts. No metric or log says which they are.

Accounts on the 6 h interval are left out of `tks_post_store_delay_seconds` and get that much more time in `tks_account_check_oldest_seconds`; light accounts' profile pages count as overdue after 8 days (`tks_account_refresh_overdue`). `tksctl report` still counts every new post.
