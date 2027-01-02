// Command tksctl is the tks operations CLI. It grows with the service; M3
// gives it the contracts' lifecycle:
//
//	tksctl migrate up|down|status [--wait-db 1h]        migrate schema tt, seed the operation registry, create partitions
//	tksctl kafka apply                   create/grow tks's topics from configs/tt/topics.yaml
//	tksctl schemas apply|check           register the tt.v1 and common.v1 schemas (BACKWARD_TRANSITIVE) / dry run
//	tksctl fixtures add|scrub            scrub a real answer into a golden fixture (M4) / scrub old fixtures again
//	tksctl apikey create|revoke          make a tks-api client and print its key once / revoke a key (M6b)
//	tksctl accounts import               register a list of accounts for a client, with a report (M10a)
//	tksctl accounts retire-unfound       count the accounts TikTok never showed; --apply switches their checks off
//	tksctl discovery keywords seed|import|list   discovery keywords (seed: the Iraq list; M10a)
//	tksctl dlq replay                    send dead letters back: tasks to run again, set-aside records as they were (M9c)
//	tksctl content export [--since T]    send the content.* events of the tt.*.v1 records Kafka still holds (M15a)
//	tksctl backup run|list|restore       dump schema tt to the backup bucket / list the dumps / restore one into a new database (M16)
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/config"
	plog "github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/log"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/tt/ttstore"
)

func usage() {
	fmt.Fprintln(os.Stderr, `usage: tksctl [--config file] <command> [args]
commands:
  migrate up|down|status [--wait-db 1h]
  kafka apply [--partitions-cap N] [--replicas N]
  schemas apply | schemas check
  fixtures add --from <har|answer> --name <case> [--kind K] [--entry N] [--items N]
  fixtures scrub [--root testdata/tt]
  apikey create --name NAME [--scopes s1,s2] [--rate N]
  apikey revoke --prefix PREFIX
  accounts import FILE --client NAME [--label L]... [--dry-run] [--disable-missing [--confirm] [--force]]
  accounts import --report BATCH --client NAME [--problems]
  accounts important FILE [--off]                accounts on the schedule, one a line: always followed fully (counts only)
  accounts retire-unfound [--checks 3] [--min-age 72h] [--list FILE] [--apply]   (counts only without --apply)
  discovery keywords seed | discovery keywords import --file F | discovery keywords list [--language L] [--group G]
  discovery stored-mentions [--apply]           people named in posts stored while discovery was off
  dlq replay [--topic tks.task.dlq|tks.persist.dlq] [--reason R] [--max N] [--idle D]
  comments recheck [--min-comments 100] [--below 0.8] [--per-account 4] [--max 40] [--apply]   (counts only without --apply)
  report [--from "YYYY-MM-DD HH:MM"] [--to ...] [--hours 24] [--prometheus URL] [--check] [--json]   (Iraq time)
  stop --reason R | start
  shared-addresses status | on
  content export [--since 2026-11-07T00:00:00Z|24h] [--batch N] [--idle D]
  backup run | backup list | backup restore --target-database DB [--key KEY|latest]   [--bucket B] [--prefix P]`)
	os.Exit(2)
}

func main() {
	global := flag.NewFlagSet("tksctl", flag.ExitOnError)
	cfgPath := global.String("config", os.Getenv("TKS_CONFIG"), "config file")
	_ = global.Parse(os.Args[1:])
	args := global.Args()
	if len(args) < 1 {
		usage()
	}
	cfg, err := config.Load(*cfgPath)
	if err != nil {
		fail(err)
	}
	plog.Setup("tksctl", cfg.Log.Level, "text")
	cmd, rest := args[0], args[1:]
	limit := 30 * time.Minute
	waitDB := ttstore.StartRetryFor
	if cmd == "migrate" {
		// --wait-db: how long to keep retrying a database with no free
		// connection before failing (the migrate hook passes 1h).
		fs := flag.NewFlagSet("migrate", flag.ExitOnError)
		w := fs.Duration("wait-db", waitDB, "keep retrying a full database this long")
		if len(rest) > 0 && !strings.HasPrefix(rest[0], "-") {
			_ = fs.Parse(rest[1:])
		} else {
			_ = fs.Parse(rest)
		}
		waitDB = *w
		limit += waitDB
	}
	if cmd == "backup" || cmd == "content" {
		// A dump grows with the data (nothing is deleted, D8): the backup
		// job's activeDeadlineSeconds bounds it instead.
		limit = 24 * time.Hour
	}
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	sub := ""
	if len(rest) > 0 && !strings.HasPrefix(rest[0], "-") {
		sub, rest = rest[0], rest[1:]
	}
	var out any
	switch cmd + " " + sub {
	case "migrate up", "migrate down", "migrate status":
		out, err = migrate(ctx, cfg, sub, waitDB)
	case "kafka apply":
		out, err = kafkaApply(ctx, cfg, rest)
	case "schemas apply", "schemas check":
		out, err = schemasApply(ctx, cfg, sub == "check")
	case "fixtures add":
		out, err = fixturesAdd(rest)
	case "fixtures scrub":
		out, err = fixturesScrub(rest)
	case "apikey create":
		out, err = apikeyCreate(ctx, cfg, rest)
	case "apikey revoke":
		out, err = apikeyRevoke(ctx, cfg, rest)
	case "accounts import":
		out, err = accountsImport(ctx, cfg, rest)
	case "accounts important":
		out, err = accountsImportant(ctx, cfg, rest)
	case "accounts retire-unfound":
		out, err = accountsRetireUnfound(ctx, cfg, rest)
	case "discovery keywords":
		if len(rest) == 0 || strings.HasPrefix(rest[0], "-") {
			usage()
		}
		out, err = discoveryKeywords(ctx, cfg, rest[0], rest[1:])
	case "discovery stored-mentions":
		out, err = discoveryStoredMentions(ctx, cfg, rest)
	case "dlq replay":
		out, err = dlqReplay(ctx, cfg, rest)
	case "comments recheck":
		out, err = commentsRecheck(ctx, cfg, rest)
	case "report ":
		out, err = runReport(ctx, cfg, rest)
	case "stop ":
		out, err = runStop(ctx, cfg, rest)
	case "shared-addresses status", "shared-addresses on":
		out, err = runShared(ctx, cfg, args[1] == "on")
	case "start ":
		out, err = runStart(ctx, cfg)
	case "content export":
		out, err = contentExport(ctx, cfg, rest)
	case "backup run", "backup list", "backup restore":
		out, err = runBackup(ctx, cfg, sub, rest)
	default:
		usage()
	}
	if out != nil {
		printJSON(out)
	}
	if err != nil {
		fail(err)
	}
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "tksctl:", err)
	os.Exit(1)
}

func printJSON(v any) {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}
