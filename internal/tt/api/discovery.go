package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/config"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/scrape/ratelimit"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/accounts"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/discovery"
)

// sourceView is a way an account came to tks (account_sources).
type sourceView struct {
	How      string          `json:"how"`
	Via      string          `json:"via,omitempty"`
	FirstAt  time.Time       `json:"first_at"`
	LastAt   time.Time       `json:"last_at"`
	Seen     int64           `json:"seen"`
	Evidence json.RawMessage `json:"evidence,omitempty"`
	Score    *float64        `json:"score,omitempty"`
}

// sources lists where an account came from: the rows of its schedule
// reference or of its user id, oldest first.
func (s *Server) sources(ctx context.Context, ref string, userID int64) ([]sourceView, error) {
	rows, err := s.ReadDB.Query(ctx, `SELECT how, via, first_at, last_at, seen, evidence, score FROM account_sources
		WHERE account_ref = $1 OR ($2::bigint IS NOT NULL AND user_id = $2) ORDER BY first_at, how, via`, ref, nilIfZero(userID))
	if err != nil {
		return nil, err
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (sourceView, error) {
		var v sourceView
		return v, r.Scan(&v.How, &v.Via, &v.FirstAt, &v.LastAt, &v.Seen, &v.Evidence, &v.Score)
	})
	if out == nil {
		out = []sourceView{}
	}
	return out, err
}

// labels lists a client's labels on a registration.
func (s *Server) labels(ctx context.Context, client uuid.UUID, ref string) ([]string, error) {
	rows, err := s.ReadDB.Query(ctx, `SELECT label FROM account_labels WHERE api_client_id = $1 AND account_ref = $2 ORDER BY label`, client, ref)
	if err != nil {
		return nil, err
	}
	out, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if out == nil {
		out = []string{}
	}
	return out, err
}

type importReq struct {
	// Lines are accounts, one each; Text is a whole file (one account a
	// line, or a CSV with an account column). One of the two, at most
	// accounts.MaxAPILines lines a call.
	Lines          []string `json:"lines,omitempty"`
	Text           string   `json:"text,omitempty"`
	Labels         []string `json:"labels,omitempty"`
	DryRun         bool     `json:"dry_run,omitempty"`
	DisableMissing bool     `json:"disable_missing,omitempty"`
	Force          bool     `json:"force,omitempty"`
}

// importAccounts registers a list of accounts for the caller
// (docs/tiktok/discovery-plan.md §6): every line is cleaned, checked and
// registered or reported, and the batch is kept for its later report.
func (s *Server) importAccounts(w http.ResponseWriter, r *http.Request) {
	var req importReq
	if err := decode(r, &req); err != nil {
		problem(w, http.StatusBadRequest, "invalid body", err.Error())
		return
	}
	if (len(req.Lines) == 0) == (req.Text == "") {
		problem(w, http.StatusBadRequest, "invalid body", "give lines or text, not both")
		return
	}
	text := req.Text
	if len(req.Lines) > 0 {
		text = strings.Join(req.Lines, "\n")
	}
	lines, err := accounts.Parse(strings.NewReader(text))
	if err != nil {
		problem(w, http.StatusBadRequest, "invalid list", err.Error())
		return
	}
	if len(lines) > accounts.MaxAPILines {
		problem(w, http.StatusRequestEntityTooLarge, "too many lines",
			"at most 1000 accounts a call: send the list in chunks (tksctl accounts import does)")
		return
	}
	if req.DisableMissing && !req.DryRun && len(lines) > 0 {
		// --disable-missing compares with the whole list, which one call of
		// 1000 lines may not hold: only tksctl runs it on a whole file.
		problem(w, http.StatusBadRequest, "disable_missing", "disable_missing needs the whole list: use tksctl accounts import --disable-missing")
		return
	}
	for _, l := range req.Labels {
		if err := accounts.CheckLabel(l); err != nil {
			problem(w, http.StatusBadRequest, "invalid label", err.Error())
			return
		}
	}
	ctx := r.Context()
	st := s.budget(ctx)
	rep, err := accounts.Import(ctx, s.DB, s.Cfg, lines, accounts.ImportOptions{ClientID: clientFrom(ctx).ID, Labels: req.Labels,
		DryRun: req.DryRun, DisableMissing: req.DisableMissing, Force: req.Force, Budget: st, Now: s.now()})
	if err != nil {
		serverError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, rep)
}

// importReport lists an import's accounts with what tks found since:
// ?problems=true keeps those that turned out private, inactive or gone.
func (s *Server) importReport(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(chi.URLParam(r, "batch"))
	if err != nil {
		problem(w, http.StatusBadRequest, "invalid batch", "batch must be an import's batch id")
		return
	}
	c := clientFrom(r.Context())
	out, err := accounts.BatchReport(r.Context(), s.ReadDB, c.ID, c.Has(ScopeAdmin), id, r.URL.Query().Get("problems") == "true", s.now())
	if errors.Is(err, pgx.ErrNoRows) {
		problem(w, http.StatusNotFound, "unknown batch", "no import of this client has this batch id")
		return
	}
	if err != nil {
		serverError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"batch": id, "accounts": out})
}

// admission shows the admission queue, its rate and estimated finish, and
// what draining it within a day would take.
func (s *Server) admission(w http.ResponseWriter, r *http.Request) {
	q, err := accounts.QueueStatus(r.Context(), s.ReadDB, s.Cfg, s.budget(r.Context()), s.now())
	if err != nil {
		serverError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, q)
}

// budget is the budget controller's last state, nil when tks-api has no
// Valkey or no request budget is set.
func (s *Server) budget(ctx context.Context) *ratelimit.BudgetState {
	if s.Redis == nil || !s.Cfg.Scheduler.Budget.Enabled || s.Cfg.Scheduler.Budget.RequestsPerDay <= 0 {
		return nil
	}
	st, err := ratelimit.LoadBudgetState(ctx, s.Redis, s.Cfg.Kafka.TopicPrefix)
	if err != nil {
		return nil
	}
	return &st
}

// listKeywords lists the discovery keywords (?language=, ?group=,
// ?enabled=, cursor-paged by id with ?after=); ?hits=true adds how many
// accounts each keyword's searches found.
func (s *Server) listKeywords(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	f := discovery.KeywordFilter{Language: q.Get("language"), Group: q.Get("group"), Limit: limitParam(r)}
	if v := q.Get("enabled"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			problem(w, http.StatusBadRequest, "invalid enabled", "enabled must be true or false")
			return
		}
		f.Enabled = &b
	}
	if v := q.Get("after"); v != "" {
		id, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			problem(w, http.StatusBadRequest, "invalid after", "after must be a keyword id")
			return
		}
		f.AfterID = id
	}
	out, err := discovery.ListKeywords(r.Context(), s.ReadDB, f)
	if err != nil {
		serverError(w, err)
		return
	}
	if out == nil {
		out = []discovery.Keyword{}
	}
	if q.Get("hits") == "true" {
		ids := make([]int64, len(out))
		for i, k := range out {
			ids[i] = k.ID
		}
		hits, err := discovery.KeywordHits(r.Context(), s.ReadDB, ids)
		if err != nil {
			serverError(w, err)
			return
		}
		for i := range out {
			n := hits[out[i].ID]
			out[i].AccountsFound = &n
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"keywords": out})
}

type keywordReq struct {
	Term     string `json:"term"`
	Language string `json:"language"`
	Group    string `json:"group,omitempty"`
	Enabled  *bool  `json:"enabled,omitempty"`
}

// addKeyword adds a keyword; a spelling that folds to one already listed
// in the language returns that one (200) unchanged.
func (s *Server) addKeyword(w http.ResponseWriter, r *http.Request) {
	var req keywordReq
	if err := decode(r, &req); err != nil {
		problem(w, http.StatusBadRequest, "invalid body", err.Error())
		return
	}
	k, created, err := discovery.AddKeyword(r.Context(), s.DB, req.Term, req.Language, req.Group, req.Enabled == nil || *req.Enabled)
	if errors.Is(err, discovery.ErrInvalid) {
		problem(w, http.StatusBadRequest, "invalid keyword", err.Error())
		return
	}
	if err != nil {
		serverError(w, err)
		return
	}
	code := http.StatusOK
	if created {
		code = http.StatusCreated
	}
	writeJSON(w, code, map[string]any{"keyword": k, "created": created})
}

type keywordPatch struct {
	Term    *string `json:"term,omitempty"`
	Group   *string `json:"group,omitempty"`
	Enabled *bool   `json:"enabled,omitempty"`
}

// updateKeyword turns a keyword on or off, or corrects it.
func (s *Server) updateKeyword(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(chi.URLParam(r, "id"), 10, 64)
	if err != nil {
		problem(w, http.StatusBadRequest, "invalid keyword id", "id must be a number")
		return
	}
	var req keywordPatch
	if err := decode(r, &req); err != nil {
		problem(w, http.StatusBadRequest, "invalid body", err.Error())
		return
	}
	k, err := discovery.UpdateKeyword(r.Context(), s.DB, id, discovery.KeywordUpdate{Term: req.Term, Group: req.Group, Enabled: req.Enabled})
	switch {
	case errors.Is(err, discovery.ErrNotFound):
		problem(w, http.StatusNotFound, "unknown keyword", err.Error())
	case errors.Is(err, discovery.ErrInvalid):
		problem(w, http.StatusBadRequest, "invalid keyword", err.Error())
	case errors.Is(err, discovery.ErrDuplicate):
		problem(w, http.StatusConflict, "duplicate keyword", err.Error())
	case err != nil:
		serverError(w, err)
	default:
		writeJSON(w, http.StatusOK, k)
	}
}

// listFound lists the accounts discovery found and does not monitor (or
// added), with their state, entry check, Iraq score, evidence and sources
// (docs/tiktok/discovery-plan.md §3, §4, §11): ?state=dormant is the
// dormant list, ?state=not_iraqi&order=score the accounts closest to the
// threshold; ?source= a way found (with ?via=: the keyword's id for search,
// the monitored account's user id for part B), ?label= a label on its
// schedule (the caller's; any client's for an admin), ?min_score= and
// ?max_score=, ?since= and ?until= when first found. The latest found
// first, cursor-paged with ?after=. Usernames need pii:read.
func (s *Server) listFound(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	ctx := r.Context()
	c := clientFrom(ctx)
	f := discovery.Filter{State: q.Get("state"), How: q.Get("source"), Via: q.Get("via"), Label: q.Get("label"), After: q.Get("after"),
		Limit: limitParam(r)}
	if f.State != "" && !slices.Contains(discovery.States, f.State) {
		problem(w, http.StatusBadRequest, "invalid state", "state must be one of "+strings.Join(discovery.States, ", "))
		return
	}
	if f.How != "" && !slices.Contains(config.DiscoverySources, f.How) {
		problem(w, http.StatusBadRequest, "invalid source", "source must be one of "+strings.Join(config.DiscoverySources, ", "))
		return
	}
	if f.Via != "" && f.How == "" {
		problem(w, http.StatusBadRequest, "invalid via", "via needs a source")
		return
	}
	if f.Label != "" && !c.Has(ScopeAdmin) {
		f.LabelClient = &c.ID
	}
	switch q.Get("order") {
	case "", "found":
	case "score":
		f.ByScore = true
	default:
		problem(w, http.StatusBadRequest, "invalid order", "order must be found or score")
		return
	}
	for name, dst := range map[string]**float64{"min_score": &f.MinScore, "max_score": &f.MaxScore} {
		if v := q.Get(name); v != "" {
			n, err := strconv.ParseFloat(v, 64)
			if err != nil {
				problem(w, http.StatusBadRequest, "invalid "+name, name+" must be a number")
				return
			}
			*dst = &n
		}
	}
	var ok bool
	if f.Since, ok = timeParam(w, r, "since"); !ok {
		return
	}
	if f.Until, ok = timeParam(w, r, "until"); !ok {
		return
	}
	out, next, err := discovery.Search(ctx, s.ReadDB, f, c.Has(ScopePIIRead))
	if errors.Is(err, discovery.ErrBadCursor) {
		problem(w, http.StatusBadRequest, "invalid after", "after must be the next cursor of a previous page with the same order")
		return
	}
	if err != nil {
		serverError(w, err)
		return
	}
	counts, err := discovery.Counts(ctx, s.ReadDB)
	if err != nil {
		serverError(w, err)
		return
	}
	resp := map[string]any{"accounts": out, "counts": counts}
	if next != "" {
		resp["next"] = next
	}
	writeJSON(w, http.StatusOK, resp)
}

// removeFound takes a found account out of discovery for good: it is
// blocked, discovery stops monitoring it if it had added it, and no source
// adds it back (discovery-plan §5.5, §11). Its data stays.
func (s *Server) removeFound(w http.ResponseWriter, r *http.Request) {
	id, ok := pathInt(r, "id")
	if !ok {
		problem(w, http.StatusBadRequest, "invalid id", "id must be a found account's id")
		return
	}
	ctx := r.Context()
	dc, err := discovery.EnsureClient(ctx, s.DB, s.Cfg.TT.Discovery.Client)
	if err != nil {
		serverError(w, err)
		return
	}
	out, err := discovery.Remove(ctx, s.DB, dc, clientFrom(ctx).ID, id, s.now())
	if errors.Is(err, discovery.ErrNotFound) {
		problem(w, http.StatusNotFound, "unknown account", "discovery found no account with this id")
		return
	}
	if err != nil {
		serverError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

// discoveryStats is the review page's cost and capacity
// (discovery-plan §11, §12): accounts found and added per source and UTC
// day, discovery's reads and their data per day, the candidates by state,
// the admission queue with what draining it within a day takes, and the
// switches and the score's threshold. ?days= (1 to 31, default 7).
func (s *Server) discoveryStats(w http.ResponseWriter, r *http.Request) {
	days := 7
	if v := r.URL.Query().Get("days"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 31 {
			problem(w, http.StatusBadRequest, "invalid days", "days must be 1 to 31")
			return
		}
		days = n
	}
	ctx := r.Context()
	now := s.now().UTC()
	daily, err := discovery.Daily(ctx, s.ReadDB, now.AddDate(0, 0, 1-days), now)
	if err != nil {
		serverError(w, err)
		return
	}
	counts, err := discovery.Counts(ctx, s.ReadDB)
	if err != nil {
		serverError(w, err)
		return
	}
	queue, err := accounts.QueueStatus(ctx, s.ReadDB, s.Cfg, s.budget(ctx), now)
	if err != nil {
		serverError(w, err)
		return
	}
	d := s.Cfg.TT.Discovery
	sources := map[string]bool{}
	for _, src := range config.DiscoverySources {
		sources[src] = d.SourceOn(src)
	}
	writeJSON(w, http.StatusOK, map[string]any{"days": daily, "counts": counts, "admission": queue, "enabled": d.Enabled,
		"sources": sources, "max_new_per_day": d.MaxNewPerDay, "max_monitored": d.MaxMonitored, "score_pass": d.Score.Pass})
}

// listImports lists the caller's imports (every client's for an admin),
// the newest first; ?before= (RFC 3339) pages back.
func (s *Server) listImports(w http.ResponseWriter, r *http.Request) {
	before, ok := timeParam(w, r, "before")
	if !ok {
		return
	}
	c := clientFrom(r.Context())
	limit := limitParam(r)
	out, err := accounts.Batches(r.Context(), s.ReadDB, c.ID, c.Has(ScopeAdmin), before, limit)
	if err != nil {
		serverError(w, err)
		return
	}
	resp := map[string]any{"imports": out}
	if len(out) == limit {
		resp["next_before"] = out[len(out)-1].CreatedAt.Format(time.RFC3339Nano)
	}
	writeJSON(w, http.StatusOK, resp)
}
