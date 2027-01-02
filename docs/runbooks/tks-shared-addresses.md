# tks: the shared addresses

The owner rents a second group of addresses, with unlimited traffic, which strangers use too (platform D-233, REQ-033). TikTok may wall them more than the owner's own ISP addresses, so they have brakes of their own and get only work that can wait. Setting: `tt.proxy.shared`; code: `internal/scrape/proxy/shared.go`, `internal/tt/shared`.

## Setting it up

1. The platform keeps the addresses in the Secret `proxies-shared`, one URL a line (`http://user:password@host:port`). The chart mounts it on `crawler-account` at `/etc/tks-shared-addresses` (`sharedAddresses` in the values). `config.tt.proxy.shared.file` is that path and the Secret's key.
2. `config.tt.proxy.shared.addresses`: `0` none (the default), `10` for the first day, then a number at least as large as the list for all. They are taken from the top.
3. `config.tt.proxy.shared.work`: `[entry]` (found accounts' checks) first, then `[entry, hashtag]`.
4. Set the same values for the scheduler: it stops starting the work while the group rests. Where `networkPolicy.egress` is on, its proxies must include these addresses.

`0` again puts the work back on the ISP addresses. That is the only way it gets there.

## Brakes

| | By address | By group | Whole fleet |
|---|---|---|---|
| Pause between page loads, rest after a wall, breaker (`tt.proxy.page_loads`, `.breaker`) | yes, as for every exit | | |
| Breaker per call (`tt.query_breaker`) | | yes: `query:shared:<call>` in `tks_breaker_state` | |
| Speed limit that falls with blocks (`tt.aimd`) | | | the shared addresses' answers don't count; their calls do use the limit |
| Traffic budget, `tksctl stop` | | | yes |

- **A wall is not got round.** A found account whose check meets a wall waits `walled_wait` (24 h) before it is asked for again; a hashtag `tt.discovery.pages.retry_after` (6 h).
- **The group rests** for 6 hours when more than 10 % of at least 50 page loads, or calls, in an hour are walls, or half of at least 10. A wall is a block, a captcha, a login wall or an empty answer.
- **It is off** after the third rest in a week.
- While it rests, is off, or its Secret is missing, its work **waits**. It never moves to the other addresses.
- tks-signer doesn't have these addresses. It signs hashtag calls for them on pages opened on its own exits: a signature covers the call, not the address (T27).

The fleet's block alerts (`TksBlockRateHigh`, `TksEmptyAnswers`) and `tksctl report`'s requests leave the group out.

## Watching it

- `tks_shared_addresses_state{state}`: open, resting or off. `tks_shared_addresses_rests_total`.
- Answers: `sum by (query, class) (increase(tks_tt_requests_total{tier="shared"}[1h]))`; page loads are `query="page_html"`. Traffic: `tks_proxy_bytes_total{tier="shared"}`. Page loads put off: `tks_proxy_page_loads_deferred_total{tier="shared"}`.
- Results: `tks_entry_checks_total{state}`.
- `tksctl shared-addresses status`.

Before taking all addresses, compare the first day's share of walls and the page loads per address and hour with `tier="isp"`.

## Off

`TksSharedAddressesOff`: the group rested three times in a week. Nothing else is slowed, but its work stands still.

1. Look at the answers above by class. Many `checkpoint` or `login_wall` on page loads: the addresses are worn out.
2. Worth another try: `tksctl shared-addresses on` forgets the rests and opens the group.
3. Not worth it: `addresses: 0`, and the work runs on the ISP addresses as before.
