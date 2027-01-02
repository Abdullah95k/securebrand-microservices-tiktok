// Package metrics holds the Prometheus registry and the service metrics
// shared across binaries. Metric names are prefixed with tks_, never fbs_:
// fbs's alert rules select by metric name alone, so a tks pod exporting
// fbs_ series would feed fbs's alerts (ADR 0004 §5).
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// Registry is the process registry exposed on /metrics.
var Registry = prometheus.NewRegistry()

func init() {
	Registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
}

func counterVec(name, help string, labels ...string) *prometheus.CounterVec {
	c := prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: "tks", Name: name, Help: help}, labels)
	Registry.MustRegister(c)
	return c
}

func counter(name, help string) prometheus.Counter {
	c := prometheus.NewCounter(prometheus.CounterOpts{Namespace: "tks", Name: name, Help: help})
	Registry.MustRegister(c)
	return c
}

func histVec(name, help string, buckets []float64, labels ...string) *prometheus.HistogramVec {
	h := prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: "tks", Name: name, Help: help, Buckets: buckets}, labels)
	Registry.MustRegister(h)
	return h
}

// HotLabel is the accounts label of the HOT metrics.
func HotLabel(hot bool) string {
	if hot {
		return "hot"
	}
	return "rest"
}

func gauge(name, help string) prometheus.Gauge {
	g := prometheus.NewGauge(prometheus.GaugeOpts{Namespace: "tks", Name: name, Help: help})
	Registry.MustRegister(g)
	return g
}

func gaugeVec(name, help string, labels ...string) *prometheus.GaugeVec {
	g := prometheus.NewGaugeVec(prometheus.GaugeOpts{Namespace: "tks", Name: name, Help: help}, labels)
	Registry.MustRegister(g)
	return g
}

var (
	// Requests to the scraped platform.
	FBRequests      = counterVec("tt_requests_total", "Platform requests by query and response class.", "query", "class", "tier")
	FBRequestSecs   = histVec("tt_request_seconds", "Platform request latency.", prometheus.ExponentialBuckets(0.05, 2, 10), "query", "tier")
	FBResponseBytes = histVec("tt_response_bytes", "Decoded platform response size.", prometheus.ExponentialBuckets(1024, 2, 12), "query")
	ProxyBytes      = counterVec("proxy_bytes_total", "Wire bytes through each proxy tier.", "tier", "dir")

	// Parsing.
	ParseTotal        = counterVec("parse_total", "Parser runs by outcome.", "query", "parser_version", "outcome")
	ParseMissingField = counterVec("parse_missing_field_total", "Optional or required fields missing from responses.", "query", "field")
	ParseShadow       = counterVec("parse_shadow_total", "Responses a candidate (shadow) parser also parsed, by outcome (same, differs, drift, error).", "query", "outcome")

	// Identities.
	IdentityActive  = gaugeVec("identity_active", "Live identities in this pod.", "tier")
	IdentityRetired = counterVec("identity_retired_total", "Retired identities by reason.", "tier", "reason")
	// PageLoadsDeferred counts page loads an exit put off: "paced" (the
	// minimum interval) or "backoff" (after a walled or failed page load).
	PageLoadsDeferred = counterVec("proxy_page_loads_deferred_total", "Page loads put off by an exit's page-load gate, by reason.", "tier", "reason")
	Bootstraps        = counterVec("bootstrap_total", "Identity bootstraps.", "method", "outcome")

	// Tasks.
	Tasks       = counterVec("tasks_total", "Crawl tasks by stage, lane and outcome.", "stage", "lane", "outcome")
	TaskSeconds = histVec("task_seconds", "Crawl task duration.", prometheus.ExponentialBuckets(0.1, 2, 12), "stage")
	TaskYields  = counterVec("task_yields_total", "Tasks that yielded a continuation.", "stage")
	DLQ         = counterVec("dlq_total", "Tasks sent to the dead letter queue.", "stage", "reason")
	Retries     = counterVec("retries_total", "Tasks sent to a retry topic.", "stage", "tier")

	// Coverage.
	CommentCompleteness = histVec("comment_completeness_ratio", "Collected / reported comments per post at job completion.", []float64{0.1, 0.25, 0.5, 0.7, 0.8, 0.9, 0.95, 0.99, 1.0, 1.01}, "lane")
	ListStops           = counterVec("list_stops_total", "tks account list walks by mode (full, incremental, refresh) and why they stopped (first_post, age, watermark, max_posts, stuck).", "mode", "reason")
	// PostVanish counts stored posts a full list page covering their date
	// did not return (docs/tiktok/discovery-plan.md §17), by what the
	// check made of them: unavailable (the post's page confirmed it),
	// visible (the page still shows it), account (the page says the
	// account, not the post, is unavailable: nothing marked),
	// unknown_code (a statusCode not known to mean a post that is gone:
	// nothing marked), reading_problem (too many on one page: nothing
	// marked), deferred (over the check's cap, or the page load paced) and
	// error.
	// ListEmpties counts post-list pages without a post by what the store
	// says of the time they cover: none (no post there: a quiet account),
	// posts (visible ones stored there: the list hides them).
	ListEmpties = counterVec("list_empty_pages_total", "tks post-list pages without a post, by whether visible posts are stored in the week before their cursor (none, posts).", "stored")
	// PostDrops counts accounts whose number of videos fell enough to walk
	// their year again (owner D-168).
	PostDrops  = counter("account_post_drops_total", "tks accounts whose video count fell by many posts, so their list is walked again.")
	PostVanish = counterVec("post_vanish_total", "tks stored posts a list page covering their date did not return, by what the check made of them (unavailable, visible, account, region_locked, unknown_code, reading_problem, deferred, asked_lately, no_answer, error).", "result")
	// tks's browser signer (internal/tt/sign; build brief D11).
	SignerSigns     = counterVec("signer_signs_total", "Calls the browser signer signed, by query and result (ok, error, busy).", "query", "result")
	SignerSeconds   = histVec("signer_sign_seconds", "Time to sign one call in a signer page.", prometheus.ExponentialBuckets(0.01, 2, 12), "query")
	SignerPageOpens = counterVec("signer_page_opens_total", "Signer pages opened, by result (ok, error).", "result")
	SignerPages     = gauge("signer_pages", "Signer pages open in this pod.")
	// SignerPagesRefused counts pages replaced because TikTok refused their
	// signed calls tt.signer.max_refusals times in a row.
	SignerPagesRefused = counterVec("signer_pages_refused_total", "Signer pages replaced after TikTok refused their signed calls in a row.").WithLabelValues()
	// SignerPagesMax is tt.signer.pages, the pool's cap: pages at the cap
	// with busy signatures mean the pool is too small.
	SignerPagesMax   = gauge("signer_pages_max", "Signer pages this pod may keep open (tt.signer.pages).")
	SignerPageCloses = counterVec("signer_page_closes_total", "Signer pages closed, by reason (spent, idle, memory, refused, error, room, shutdown, stuck: did not close in time, killed: past kill_page_mb while signing).", "reason")
	// SignerRemoteCalls counts the crawlers' and the canary's calls to
	// tks-signer (tt.signer.mode remote), by call (sign, outcome) and
	// result (ok, busy, error, refused, unreachable, cancelled).
	SignerRemoteCalls = counterVec("signer_remote_calls_total", "Calls to tks-signer by call (sign, outcome) and result (ok, busy, error, refused, unreachable, cancelled).", "call", "result")
	// SignedCalls counts TikTok's answers to the calls a signer page signed:
	// answered, or refused (an empty answer).
	SignedCalls = counterVec("signed_calls_total", "Calls a signer page signed, by TikTok's answer (answered, refused).", "result")
	// SignRetries counts signed calls TikTok refused and the client signed
	// and sent once more, on another page.
	SignRetries = counterVec("sign_retries_total", "Signed calls refused and sent once more, signed on another page.").WithLabelValues()
	// tks's comment reads (internal/tt/stage; ADR 0007 §5).
	CommentReads = counterVec("comment_reads_total", "tks comment reads by kind (post, thread) and how they ended (complete, partial, truncated).", "kind", "state")
	// How whole a post's comment list was at the end TikTok gave, by the
	// size of its total. reached: the share of the total the read accounts
	// for; end: TikTok said so (flag), an empty page, or no way on (stuck).
	// Positions advanced well above listed: pages skip comments; listed well
	// above unique: they repeat them.
	CommentListReads     = counterVec("comment_list_reads_total", "Comment lists read to the end TikTok gave, by size of the total (under_100, 100_up), end (flag, empty, stuck) and share of the total reached.", "size", "end", "reached")
	CommentListPositions = counterVec("comment_list_positions_total", "Over comment lists read to their end: positions advanced, comments listed, different ones, and the total TikTok gives.", "size", "kind")
	CommentEndRechecks   = counterVec("comment_end_rechecks_total", "Comment lists that ended well short of the total and were asked once more, by what came (more, same).", "outcome")
	TimelineTruncated    = counterVec("timeline_truncated_total", "Timelines that hit a login wall before the end of the window.", "reason")

	// Media.
	MediaDiscoveryToStored = histVec("media_discovery_to_stored_seconds", "Time from media discovery to object stored.", prometheus.ExponentialBuckets(1, 2, 14), "kind")
	MediaOutcome           = counterVec("media_download_total", "Media downloads by outcome.", "kind", "outcome")
	SubtitleFetches        = counterVec("subtitle_fetches_total", "Videos' subtitle files the crawlers fetched (M17), by result: fetched; failed (an error, a refusal or not WebVTT); expired (the link had expired); too_large (over tt.subtitles.max_bytes, recorded without its text).", "result")
	MediaDue               = gauge("media_due_files", "tks media files past their deadline and still stored (each media downloader).")
	MediaDueOldest         = gauge("media_due_oldest_seconds", "How long the media file longest past its deadline has been due (each media downloader).")
	MediaDeleted           = counterVec("media_deleted_total", "Media objects deleted by reason.", "reason")

	// Persistence and jobs.
	PersistRows        = counterVec("persist_rows_total", "Rows written by the persister.", "entity", "op")
	ContentHeld        = counterVec("content_held_total", "Records discovery read of accounts nobody follows, kept in tks and not published on content.* (tt.content.found off), by record (Post, PostMetrics, Account, Media, Music, ...).", "record")
	ContentEvents      = counterVec("content_events_total", "The shared contract's content.* events by topic and result: sent; unchanged (the gate held it back); invalid (it broke the contract's conformance checks and was not sent).", "topic", "result")
	PersistQuarantined = counterVec("persist_quarantined_total", "Records the persister set aside in its quarantine topic: undecodable, or refused by Postgres.", "entity", "reason")
	// LoopErrors are the leader scheduler's loop ticks that failed, by loop
	// (planner, discovery, finalizer, ...): the count of the "scheduler:
	// loop failed" log lines, without their text.
	LoopErrors = counterVec("scheduler_loop_errors_total", "tks-scheduler loop ticks that failed, by loop.", "loop")
	// CheckDuration is how long a scheduled job took from dispatch to
	// finish, by kind (check, walk, backfill): a check's comments and
	// replies included.
	CheckDuration = histVec("check_duration_seconds", "tks scheduled jobs from dispatch to finish, by kind (check, walk, backfill), comments and replies included.",
		[]float64{60, 300, 600, 1200, 1800, 3600, 5400, 7200, 9900, 14400, 21600, 43200}, "kind")
	// FinalizeStep is the finalizer's time per job by step (load, deletions,
	// coverage, content, event, schedule, update, and the whole job: total)
	// and lane: 139 jobs an hour finished on 2026-11-14 with no error and no
	// way to see where the time went.
	FinalizeStep = histVec("finalize_step_seconds", "tks finalizer time per job by step and lane.",
		[]float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120}, "step", "lane")
	// FinalizerTick is a finalizer tick's time by phase (sample, batches,
	// finalize).
	FinalizerTick = histVec("finalizer_tick_seconds", "tks finalizer tick time by phase.",
		[]float64{0.01, 0.05, 0.1, 0.5, 1, 2.5, 5, 10, 30, 60, 300, 900}, "phase")
	// QuietCommentReads are account reads that applied the quiet accounts'
	// comment windows (tt.freshness.quiet_comment_windows, owner D-056).
	QuietCommentReads = counter("quiet_comment_reads_total", "Account reads that applied the quiet accounts' comment windows (tt.freshness.quiet_comment_windows).")
	// PlannerSlots are due check slots that met the account's previous job
	// still going: waited (tried again in 15 min), held_walk_cancelled (a
	// walk the budget held in the paused p2 lane gave way to the check) or
	// held_backfill_cancelled (a held backfill gave way to a light first
	// read, tt.freshness.first_read_days).
	PlannerSlots = counterVec("planner_slots_total", "Due check slots that met the account's previous job still going, by what the planner did (waited, held_walk_cancelled, held_backfill_cancelled, check_beside_history: a check dispatched beside a backfill or walk still running in p2), or that dispatched nothing (request_failed, dispatch_failed).", "outcome")
	// CommentsNew are comments and replies stored for the first time, by
	// their post's age when stored: recent (up to 30 days, the comment
	// windows: new posts and their re-reads) or older (backfills, and
	// re-reads the weekly walk starts).
	CommentsNew          = counterVec("comments_new_total", "Comments and replies stored for the first time, by the post's age when stored (recent: up to 30 days; older: over 30 days).", "post_age")
	CommentChanges       = counterVec("comment_changes_total", "Stored comments edited, marked deleted or seen again after a deletion, by kind (edited, deleted, restored).", "kind")
	PostStatusChanges    = counterVec("post_status_changes_total", "tks stored posts whose status changed, by new status (unavailable, visible, private).", "status")
	DeletionChecks       = counterVec("deletion_checks_total", "Full comment reads of a post checked for deleted comments, by outcome (checked, skipped_partial).", "outcome")
	FBCandidates         = counterVec("fb_candidates_total", "Facebook links sent to the Facebook collector, by its result (queued, on_list, added, public_waiting, checked_recently, ignored, accepted) or what went wrong (unavailable: its 503, tried again; error: no answer, tried again; refused: a 4xx, not again).", "result")
	PersistBatchFailures = counterVec("persist_batch_failures_total", "Persister batches that failed to write (each is retried every 2 s and never committed past), by attempt (first, retry) and error class (a Postgres SQLSTATE class such as 40 or 57, or other: Kafka produce, timeouts, connections).", "attempt", "class")
	// Up to 0.005 × 2^16 ≈ 328 s: comment batches ran past the old top
	// bucket of 10.24 s (2026-11-15).
	PersistBatch = histVec("persist_batch_seconds", "Persister batch flush duration.", prometheus.ExponentialBuckets(0.005, 2, 17), "entity")
	// PersistStep times the steps of an entity's write in a batch (comment:
	// upsert, deleted, people, sightings, commit) and the content.* events
	// after it (entity all, step content), to show where a slow batch goes.
	PersistStep = histVec("persist_step_seconds", "Persister batch steps, by entity and step (comment: upsert, deleted, people, sightings, commit; all: content).", prometheus.ExponentialBuckets(0.005, 2, 17), "entity", "step")
	Jobs        = counterVec("jobs_total", "Jobs reaching a terminal state.", "status", "lane")
	ScheduleLag = gaugeVec("schedule_lag_seconds", "Age of the oldest due page in the schedule.", "tier")
	PageTier    = gaugeVec("scheduled_pages", "Scheduled pages per adaptive tier.", "tier")
	// tks's scheduler (internal/tt/scheduler; build brief §8 A1).
	Checks         = counterVec("checks_total", "tks scheduled account checks that ended, by kind (check, walk, backfill), job status and whether they ended within their interval of being started (window: in, late; build brief §8 A1).", "kind", "result", "window")
	CheckOldest    = gauge("account_check_oldest_seconds", "Time since the active scheduled account with the oldest successful check was last checked well (leader scheduler).")
	RefreshOverdue = gauge("account_refresh_overdue", "Active scheduled tks accounts whose daily profile read is more than a day overdue (build brief §8 A1; leader scheduler).")
	// Paced admission of new accounts (docs/tiktok/discovery-plan.md §5.3).
	AdmissionQueue   = gauge("admission_queue", "tks accounts registered and waiting for paced admission before their first read (leader scheduler).")
	AdmittedAccounts = counter("admitted_accounts_total", "tks new accounts paced admission let start their first read.")
	// Discovery's entry check and dormant list (docs/tiktok/discovery-plan.md §3, §4).
	DiscoveryFindings   = counterVec("discovery_findings_total", "tks accounts discovery sources found, by source and the state the finding left the account in (added for one already monitored).", "source", "state")
	EntryChecks         = counterVec("entry_checks_total", "tks entry checks decided, by the account's new state (qualified, not_iraqi, dormant, pending for a retry).", "state")
	DiscoveryRescored   = counterVec("discovery_rescored_total", "Qualified tks candidates scored again, with the keywords of now, before they are added: stands (added), lower (still passes, waits its new turn), no_longer_passes (not_iraqi).", "result")
	DiscoveredAccounts  = counter("discovered_accounts_total", "tks accounts discovery registered for monitoring.")
	DormantMoves        = counterVec("dormant_moves_total", "tks discovered accounts moved from monitoring to the dormant list, by reason (private, inactive, never_posted, banned, gone).", "reason")
	DiscoveryCandidates = gaugeVec("discovery_candidates", "tks accounts discovery found and does not monitor, by state (pending, checking, qualified, not_iraqi, dormant, blocked; added counts those it registered) (leader scheduler).", "state")
	// Discovery part B (docs/tiktok/discovery-plan.md §7): people a
	// monitored account's new posts, bio and comments bring in.
	DiscoverySightings        = counterVec("discovery_sightings_total", "tks people the persister recorded for discovery to count: from monitored accounts' new posts, bios and comments (part B: mention, reply, commenter) from their following and followers lists (part D: following, follower) and as authors of posts found on discovery pages (part C: search, hashtag, sound, feed, related), by source.", "source")
	DiscoverySightingsCounted = counter("discovery_sightings_counted_total", "tks part B sightings the leader scheduler counted into accounts' sources and candidates.")
	DiscoverySightingsBacklog = gauge("discovery_sightings_backlog", "tks part B and D sightings waiting to be counted (leader scheduler).")
	// Discovery part D (docs/tiktok/discovery-plan.md §9): monitored
	// accounts' following and followers lists.
	FollowPages     = counterVec("follow_pages_total", "tks following and followers list pages read, by direction (following, follower) and result (ok, hidden, gone, refused, error).", "direction", "result")
	FollowReads     = counterVec("follow_reads_total", "tks following and followers list reads that ended, by direction and why they stopped (end, known, cap, day_cap, stuck, hidden, gone, refused).", "direction", "stop")
	FollowLinks     = counterVec("follows_stored_total", "tks follow links the persister wrote, by direction and whether the link was new (new, seen).", "direction", "result")
	FollowListsDue  = gaugeVec("follow_lists_due", "tks following and followers lists due to be read and not yet claimed, by direction (leader scheduler).", "direction")
	FollowListState = gaugeVec("follow_lists", "tks following and followers lists by direction and state (new, ok, hidden, gone, refused) (leader scheduler).", "direction", "state")
	// Discovery part C (M12): TikTok's discovery pages.
	// Erasure of personal data (owner D-098, lifecycle.erasure.v1).
	ErasureRecords    = counterVec("erasure_records_total", "lifecycle.erasure.v1 records read, by outcome: recorded (a TikTok account, kept as a request), other_platform, person (no face data in tks), tombstone, invalid, conflict (a replacement ID already used for another subject).", "outcome")
	ErasureRequests   = counterVec("erasure_requests_total", "Erasure requests the leader carried out, by mode (record: counted only; apply) and result (done, recheck, failed, waiting: for the media sweeper to delete the pictures).", "mode", "result")
	ErasureRows       = counterVec("erasure_rows_total", "Rows an erasure changed (apply) or would change (record), by table, action (deleted, replaced, scheduled: a stored file handed to the sweeper) and mode.", "table", "action", "mode")
	ErasureOutcomes   = counterVec("erasure_outcomes_total", "Answers sent on lifecycle.erasure_outcomes.v1, by result (DONE, NOTHING_HELD, REFUSED).", "result")
	ErasurePending    = gauge("erasure_pending", "Erasure requests recorded and not yet applied (leader scheduler).")
	ErasureSuppressed = counterVec("erasure_suppressed_total", "Records of erased accounts the persister and the media downloader dropped (profiles, profile pictures) or rewrote to the replacement, by kind and result.", "kind", "result")
	CommenterAvatars  = counterVec("commenter_avatars_total", "Comment and reply authors' profile pictures (owner D-097): queued for download, known (stored before), or left_out (comments too rarely, owner D-195).", "result")
	DiscoverPages     = counterVec("discover_pages_total", "tks discovery page reads (search, hashtag, sound, feed, related pages), by source and result (ok, gone, refused, error).", "source", "result")
	DiscoverReads     = counterVec("discover_reads_total", "tks discovery page reads that ended, by source and why they stopped (end, cap, day_cap, stuck, empty, gone, refused).", "source", "stop")
	DiscoverPosts     = counterVec("discover_posts_total", "tks posts found on discovery pages, by source.", "source")
	DiscoverTargets   = gaugeVec("discover_targets", "tks discovery targets (keywords, hashtags, sounds, posts, the feed) by source and state (new, ok, gone, refused) (leader scheduler).", "source", "state")
	DiscoverDue       = gaugeVec("discover_targets_due", "tks discovery targets due to be read and not yet claimed, by source (leader scheduler).", "source")
	// tks's delay before a new post is stored (build brief §8 A2): the
	// buckets hold the targets (median 1.5 h, 99 % in 3 h, 99.9 % in 6 h).
	PostStoreDelay = histVec("post_store_delay_seconds", "Time from a new tks post's createTime to its row in Postgres, for posts first read by a scheduled check (mode incremental) or a metrics walk in its place (refresh), at most 7 days after its createTime; backfills are not counted, nor lightly followed accounts checked every tt.light.quiet_list_interval.",
		[]float64{300, 900, 1800, 3600, 5400, 7200, 9000, 10800, 14400, 21600, 43200, 86400}, "mode")
	OldPostsFound = counterVec("old_posts_found_total", "Posts first stored by a scheduled check (incremental) or a metrics walk (refresh) more than 7 days after their createTime: made public again, or missed by the backfill. Not new posts, so not in post_store_delay_seconds.", "mode")
	// HOT accounts, the ones clients watch (owner D-088, tt.hot).
	AccountRequests   = counterVec("account_requests_total", "registry.account_request.v1 records for TikTok, by outcome: hot (HOT asked for the first time), normal (back to the normal schedule), unchanged (a repeat), unknown (not on tks's schedule, passed over), other_action, invalid.", "outcome")
	HotAccounts       = gaugeVec("hot_accounts", "tks accounts asked to be HOT, by state: active (on the HOT schedule), over_cap (past tt.hot.max_accounts, on the normal one) (leader scheduler).", "state")
	HotReadRequests   = counterVec("account_read_requests_total", "Requests sent by finished scheduled checks, walks and backfills while tt.hot is on, for HOT accounts and the rest.", "accounts")
	HotPostStoreDelay = histVec("hot_post_store_delay_seconds", "Like post_store_delay_seconds while tt.hot is on, for HOT accounts and the rest: a HOT account's post should be stored within an hour.",
		[]float64{300, 900, 1800, 2700, 3600, 5400, 7200, 10800, 21600, 43200, 86400}, "accounts")
	AccountsByTier      = gaugeVec("accounts_by_tier", "tks monitored accounts by scheduling tier, set from the account score (scheduler.score; leader scheduler).", "tier")
	AccountsByFollowing = gaugeVec("accounts_by_following", "tks monitored accounts by how they are followed (tt.light): full, light, or not yet worked out (unknown); in record mode how they would be (leader scheduler).", "level")
	ImportantAccounts   = gauge("important_accounts", "tks monitored accounts marked important, always followed fully (leader scheduler).")
	FollowingChanges    = counterVec("following_changes_total", "Accounts whose following changed (tt.light), by what to: full, light.", "to")
	LightLeftOut        = counterVec("light_left_out_total", "What light following leaves out. Comments past the top ones (comment), in mode record and on; in mode record only, what would be left out: reads of posts with few comments (small_post), reads at other times than its looks (look), reply threads, whole or past their first page (thread), metrics walks (walk), profile pages (page).", "what")
	SharedState         = gaugeVec("shared_addresses_state", "1 for the shared addresses' state (tt.proxy.shared): open, resting after too many walls, or off until tksctl shared-addresses on (leader scheduler; only while they are used).", "state")
	SharedRests         = counter("shared_addresses_rests_total", "Times the shared addresses were put to rest after too many walls.")
	ScheduledAccounts   = gaugeVec("scheduled_accounts", "tks accounts on the schedule, by account status (active, private, unavailable, banned, unknown).", "status")
	PostRefreshes       = counterVec("post_refreshes_total", "Post comment refreshes dispatched, by kind (refresh, recrawl).", "kind")
	BreakerState        = gaugeVec("breaker_state", "Circuit breaker state (0 closed, 1 half-open, 2 open).", "name")
	QueryShortCircuit   = counterVec("tt_query_short_circuit_total", "Requests not sent because the query's breaker is open.", "query")
	SchedulerLeader     = gauge("scheduler_leader", "1 on the scheduler pod that holds the leader lock.")
	AIMDCeiling         = gauge("aimd_ceiling_rps", "Fleet-wide Facebook request ceiling set by AIMD.")
	AIMDAdjustments     = counterVec("aimd_adjustments_total", "AIMD ceiling changes by direction.", "direction")
	FleetRPS            = gauge("fleet_rps", "Facebook GraphQL responses per second across the fleet (last AIMD window).")
	BudgetUsed          = gaugeVec("budget_used", "Facebook traffic used today (UTC), by kind (requests, bytes) and lane.", "kind", "lane")
	BudgetProjected     = gaugeVec("budget_projected", "Facebook traffic projected by the end of the day, by kind.", "kind")
	BudgetLimit         = gaugeVec("budget_limit", "Daily traffic budget by kind (0 = none).", "kind")
	// tks's cost (build brief §8 A5; internal/tt/cost), priced by the leader
	// over the last 24 hours.
	CostPerAccount = gauge("cost_per_account_usd", "tks's cost per account a day in USD over the last 24 hours (0 without accounts).")
	CostDay        = gaugeVec("cost_usd_day", "tks's cost over the last 24 hours in USD, by part (proxy, browser, compute, storage, total).", "part")
	CostBudget     = gauge("cost_budget_per_account_usd", "The owner's budget per account a day in USD (tt.cost.budget_per_account_usd; 0 = none).")
	CostAlertShare = gauge("cost_budget_alert_share", "The share of the budget the cost alert fires at (tt.cost.alert_share).")
	CostInputs     = gaugeVec("cost_inputs", "What tks's cost was priced from, by input (accounts, ips, proxy_gb_day, browser_hours_day, stored_gb).", "input")
	CostOverBudget = gauge("cost_over_budget", "1 while tks's cost per account is over the budget, so backfills pause.")
	// SignerPageSeconds is the signer pages' browser time (A5's browser part).
	SignerPageSeconds    = counterVec("signer_page_seconds_total", "Seconds the browser signer's pages were open (opening included).").WithLabelValues()
	BudgetBackfillPaused = gauge("budget_backfill_paused", "1 while the budget holds backfill (p2) back.")
	BudgetStretch        = gauge("budget_stretch", "Interval factor the budget applies to the slow tiers (1 = none).")
	FleetBlockRate       = gauge("fleet_block_rate", "Share of fleet GraphQL responses that were blocks (last AIMD window).")
	LaneSlots            = gaugeVec("lane_slots", "Shared crawl slots per stage and lane: used, or tasks waiting for one.", "stage", "lane", "state")
	APIRequests          = counterVec("api_requests_total", "API requests.", "route", "code")
	KafkaProduce         = counterVec("kafka_produce_total", "Produced records.", "topic", "outcome")
	KafkaCommitted       = counterVec("kafka_commits_total", "Offset commits.", "group", "outcome")
	KafkaHandlerPanics   = counterVec("kafka_handler_panics_total", "Record handlers that panicked (the record is retried; its partition waits).", "group")
	ConsumerLag          = gaugeVec("kafka_consumer_lag", "Records behind the end of each topic, per fbs consumer group (leader scheduler).", "group", "topic")

	// tks-canary (internal/tt/canary; build brief M8).
	CanaryRuns        = counterVec("canary_runs_total", "tks canary runs by status (ok, degraded, error, skipped).", "status")
	CanaryLastSuccess = gauge("canary_last_success_timestamp_seconds", "When the last tks canary run that gave every operation a verdict finished.")
	CanaryChecks      = counterVec("canary_checks_total", "tks operation variant checks on canary accounts, by operation, the variant's status and the verdict (ok, stale, drift, inconclusive).", "operation", "status", "verdict")
	CanaryPromotions  = counterVec("canary_promotions_total", "Operation variants the tks canary made active, by operation and why (failed: the active one stopped answering; unsigned: it answers without a signature).", "operation", "why")
	CanaryHealthy     = gaugeVec("canary_operation_healthy", "1 when the operation's active variant answered on a canary account (or a working one was promoted), 0 when it failed with none to promote.", "operation")
	CanarySigner      = gauge("canary_signer_healthy", "1 when the last tks canary run had its signed checks signed, 0 when the signer failed every one (unchanged when the run signed nothing).")

	// Registry sync (fbs-registry-sync).
	RegistrySyncRuns        = counterVec("registry_sync_runs_total", "Registry sync runs by status (ok, degraded, error).", "status")
	RegistrySyncLastSuccess = gauge("registry_sync_last_success_timestamp_seconds", "When the last registry sync run that gave every query a verdict completed.")
	RegistryChecks          = counterVec("registry_checks_total", "Registry entry checks on canary pages by entry status and verdict.", "query", "status", "verdict")
	RegistryPromotions      = counterVec("registry_promotions_total", "doc_ids promoted to active.", "query")
	RegistryQueryHealthy    = gaugeVec("registry_query_healthy", "1 when the query's active doc_id parsed on a canary page (or a replacement was promoted), 0 when it failed with none to promote.", "query")
	RegistryDiscovered      = gauge("registry_discovered_operations", "Relay operations found in the canary pages' bundles in the last run.")
)
