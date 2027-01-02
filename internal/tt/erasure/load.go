package erasure

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/common/v1"
	ttv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/tt/v1"
)

// SourceOperation names the erasure in a republished record's provenance.
const SourceOperation = "erasure"

// The stored posts and comments an erasure sends again are rebuilt as the
// tt.*.v1 records the persister wrote them from, observed at the erasure,
// so content.Map gives the same contract records with the replacement in
// the subject's place and a higher version.

func observation(at time.Time) *commonv1.Observation {
	return &commonv1.Observation{ObservedAt: timestamppb.New(at), QueryName: SourceOperation,
		Platform: commonv1.Platform_PLATFORM_TIKTOK}
}

var unjson = protojson.UnmarshalOptions{DiscardUnknown: true}

func ranges(b []byte) ([]*ttv1.TextRange, error) {
	if len(b) == 0 {
		return nil, nil
	}
	var parts []json.RawMessage
	if err := json.Unmarshal(b, &parts); err != nil {
		return nil, err
	}
	out := make([]*ttv1.TextRange, 0, len(parts))
	for _, p := range parts {
		r := &ttv1.TextRange{}
		if err := unjson.Unmarshal(p, r); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, nil
}

func enumValue(m map[string]int32, prefix, name string) int32 {
	if name == "" {
		return 0
	}
	return m[prefix+upper(name)]
}

func upper(s string) string {
	b := []byte(s)
	for i, c := range b {
		if c >= 'a' && c <= 'z' {
			b[i] = c - 'a' + 'A'
		}
	}
	return string(b)
}

func str(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

func i64(p *int64) int64 {
	if p == nil {
		return 0
	}
	return *p
}

func i32(p *int32) int32 {
	if p == nil {
		return 0
	}
	return *p
}

// LoadPosts rebuilds the stored posts among ids.
func LoadPosts(ctx context.Context, db *pgxpool.Pool, ids []int64, at time.Time) ([]proto.Message, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	rows, err := db.Query(ctx, `SELECT p.created_at, p.post_id, p.user_id, p.kind, p.caption, p.text_ranges, p.hashtags,
			p.hashtag_ids, p.duration_ms, p.width, p.height, p.cover_media_id::text, p.music_id, p.is_pinned, p.is_ad,
			p.labels, p.category, p.playlist_id, p.comments_disabled, p.region, p.text_language, p.discovered_via,
			p.play_count, p.like_count, p.comment_count, p.share_count, p.save_count, p.repost_count, p.status,
			p.status_code, p.status_region, p.title
		FROM post_index i JOIN posts p ON p.created_at = i.created_at AND p.post_id = i.post_id
		WHERE i.post_id = ANY($1) ORDER BY p.post_id`, ids)
	if err != nil {
		return nil, fmt.Errorf("erasure: load posts: %w", err)
	}
	defer rows.Close()
	var out []proto.Message
	byID := map[int64]*ttv1.Post{}
	for rows.Next() {
		var (
			created                                         time.Time
			kind, via, status                               string
			caption, cover, playlist, region, lang, statReg *string
			title                                           *string
			tr, labels                                      []byte
			tags                                            []string
			tagIDs                                          []int64
			dur, music, statCode                            *int64
			width, height, category                         *int32
			pinned, ad, disabled                            *bool
			c                                               ttv1.PostCounts
		)
		p := &ttv1.Post{Obs: observation(at)}
		if err := rows.Scan(&created, &p.PostId, &p.UserId, &kind, &caption, &tr, &tags, &tagIDs, &dur, &width, &height,
			&cover, &music, &pinned, &ad, &labels, &category, &playlist, &disabled, &region, &lang, &via,
			&c.Plays, &c.Likes, &c.Comments, &c.Shares, &c.Saves, &c.Reposts, &status, &statCode, &statReg, &title); err != nil {
			return nil, err
		}
		p.CreatedAt = timestamppb.New(created)
		p.Kind = ttv1.PostKind(enumValue(ttv1.PostKind_value, "POST_KIND_", kind))
		p.Caption, p.CoverMediaId, p.PlaylistId = str(caption), str(cover), str(playlist)
		p.Region, p.TextLanguage, p.StatusRegion, p.Title = str(region), str(lang), str(statReg), str(title)
		if p.TextRanges, err = ranges(tr); err != nil {
			return nil, fmt.Errorf("erasure: post %d ranges: %w", p.PostId, err)
		}
		for i, t := range tags {
			h := &ttv1.Hashtag{Name: t}
			if i < len(tagIDs) {
				h.Id = tagIDs[i]
			}
			p.Hashtags = append(p.Hashtags, h)
		}
		p.DurationMs, p.Width, p.Height = i64(dur), i32(width), i32(height)
		p.MusicId, p.Pinned, p.Ad, p.Category, p.CommentsDisabled, p.StatusCode = music, pinned, ad, category, disabled, statCode
		if len(labels) > 0 {
			p.Labels = &ttv1.PostLabels{}
			if err := unjson.Unmarshal(labels, p.Labels); err != nil {
				return nil, fmt.Errorf("erasure: post %d labels: %w", p.PostId, err)
			}
		}
		p.DiscoveredVia = ttv1.DiscoveredVia(enumValue(ttv1.DiscoveredVia_value, "DISCOVERED_VIA_", via))
		p.Status = ttv1.PostStatus(enumValue(ttv1.PostStatus_value, "POST_STATUS_", status))
		p.Counts = &c
		byID[p.PostId] = p
		out = append(out, p)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(byID) == 0 {
		return nil, nil
	}
	// Photos, the video, and the subtitle tracks' languages.
	prow, err := db.Query(ctx, `SELECT post_id, media_id::text, coalesce(position, 0), coalesce(width, 0), coalesce(height, 0), kind
		FROM media WHERE post_id = ANY($1) AND (kind = 'photo' OR (kind = 'video' AND variant = 'sd')) ORDER BY post_id, position`, ids)
	if err != nil {
		return nil, fmt.Errorf("erasure: load photos: %w", err)
	}
	defer prow.Close()
	for prow.Next() {
		var id int64
		var kind string
		ph := &ttv1.Photo{}
		if err := prow.Scan(&id, &ph.MediaId, &ph.Position, &ph.Width, &ph.Height, &kind); err != nil {
			return nil, err
		}
		if p := byID[id]; p != nil && kind == "video" {
			p.VideoMediaId = ph.MediaId
		} else if p != nil {
			p.Photos = append(p.Photos, ph)
		}
	}
	if err := prow.Err(); err != nil {
		return nil, err
	}
	mrow, err := db.Query(ctx, `SELECT p.post_id, coalesce(m.title, ''), coalesce(m.author_name, '') FROM posts p JOIN music m ON m.music_id = p.music_id
		WHERE p.post_id = ANY($1) AND NOT m.original`, ids)
	if err != nil {
		return nil, fmt.Errorf("erasure: load sounds: %w", err)
	}
	defer mrow.Close()
	for mrow.Next() {
		var id int64
		var title, artist string
		if err := mrow.Scan(&id, &title, &artist); err != nil {
			return nil, err
		}
		if p := byID[id]; p != nil {
			p.SoundTitle, p.SoundArtist = title, artist
		}
	}
	if err := mrow.Err(); err != nil {
		return nil, err
	}
	srow, err := db.Query(ctx, `SELECT post_id, language, coalesce(language_id, ''), source, source_name, coalesce(version, ''),
			coalesce(format, ''), coalesce(size_bytes, 0)
		FROM post_subtitles WHERE post_id = ANY($1) ORDER BY post_id, language, source_name`, ids)
	if err != nil {
		return nil, fmt.Errorf("erasure: load subtitles: %w", err)
	}
	defer srow.Close()
	for srow.Next() {
		var id int64
		var source string
		si := &ttv1.SubtitleInfo{}
		if err := srow.Scan(&id, &si.Language, &si.LanguageId, &source, &si.SourceName, &si.Version, &si.Format, &si.SizeBytes); err != nil {
			return nil, err
		}
		si.Source = ttv1.SubtitleSource(enumValue(ttv1.SubtitleSource_value, "SUBTITLE_SOURCE_", source))
		if p := byID[id]; p != nil {
			p.Subtitles = append(p.Subtitles, si)
		}
	}
	return out, srow.Err()
}

// LoadComments rebuilds the stored comments among ids, with their authors
// as people holds them (an erased author is the stand-in alone).
func LoadComments(ctx context.Context, db *pgxpool.Pool, ids []int64, at time.Time) ([]proto.Message, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	rows, err := db.Query(ctx, `SELECT c.post_created_at, c.post_id, c.comment_id, c.user_id, c.parent_comment_id,
			c.reply_to_comment_id, c.depth, c.author_key, c.author_user_id, c.text, c.text_ranges, c.created_at, c.like_count,
			c.reply_count, c.liked_by_creator, c.pinned_by_creator, c.stick_position, c.image_media_ids::text[], c.labels,
			c.language, c.status, c.redacted, coalesce(c.top, false),
			pe.user_id, pe.sec_uid, pe.username, pe.nickname, pe.avatar_url, pe.verified, pe.predicted_age_group
		FROM comments c LEFT JOIN people pe ON pe.author_key = c.author_key
		WHERE c.comment_id = ANY($1) ORDER BY c.comment_id`, ids)
	if err != nil {
		return nil, fmt.Errorf("erasure: load comments: %w", err)
	}
	defer rows.Close()
	var out []proto.Message
	seen := map[int64]bool{}
	for rows.Next() {
		var (
			postCreated                                   time.Time
			created                                       *time.Time
			key                                           []byte
			authorID, peID                                *int64
			text, lang, peSec, peUser, peNick, peAv, peAg *string
			tr                                            []byte
			stick                                         *int32
			depth                                         int16
			status                                        string
			peVerified                                    *bool
		)
		c := &ttv1.Comment{Obs: observation(at)}
		if err := rows.Scan(&postCreated, &c.PostId, &c.CommentId, &c.UserId, &c.ParentCommentId, &c.ReplyToCommentId,
			&depth, &key, &authorID, &text, &tr, &created, &c.LikeCount, &c.ReplyCount, &c.LikedByCreator,
			&c.PinnedByCreator, &stick, &c.ImageMediaIds, &c.Labels, &lang, &status, &c.Redacted, &c.Top,
			&peID, &peSec, &peUser, &peNick, &peAv, &peVerified, &peAg); err != nil {
			return nil, err
		}
		if seen[c.CommentId] {
			continue // the same id in two partitions: the first stands
		}
		seen[c.CommentId] = true
		c.PostCreatedAt = timestamppb.New(postCreated)
		if created != nil {
			c.CreatedAt = timestamppb.New(*created)
		}
		c.Depth, c.Text, c.Language, c.StickPosition = int32(depth), str(text), str(lang), i32(stick)
		if c.TextRanges, err = ranges(tr); err != nil {
			return nil, fmt.Errorf("erasure: comment %d ranges: %w", c.CommentId, err)
		}
		c.Status = ttv1.CommentStatus(enumValue(ttv1.CommentStatus_value, "COMMENT_STATUS_", status))
		if len(key) > 0 || authorID != nil {
			a := &ttv1.Person{AuthorKey: key, UserId: authorID}
			if peID != nil && authorID == nil && !c.Redacted {
				a.UserId = peID
			}
			a.SecUid, a.Username, a.Nickname, a.AvatarUrl = str(peSec), str(peUser), str(peNick), str(peAv)
			a.Verified, a.PredictedAgeGroup = peVerified, str(peAg)
			c.Author = a
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// LoadFollows rebuilds the follow links that name a stand-in, as the
// monitored account or as the person, with the other side as people holds
// them.
func LoadFollows(ctx context.Context, db *pgxpool.Pool, standIn int64, at time.Time) ([]proto.Message, error) {
	rows, err := db.Query(ctx, `SELECT f.user_id, f.direction, f.person_user_id, f.author_key, f.person_private,
			f.person_videos, f.person_followers, f.person_following,
			pe.sec_uid, pe.username, pe.nickname, pe.avatar_url, pe.verified
		FROM follows f LEFT JOIN people pe ON pe.author_key = f.author_key AND f.person_user_id <> $1
		WHERE f.user_id = $1 OR f.person_user_id = $1 ORDER BY f.user_id, f.direction, f.person_user_id`, standIn)
	if err != nil {
		return nil, fmt.Errorf("erasure: load follows: %w", err)
	}
	defer rows.Close()
	var out []proto.Message
	for rows.Next() {
		var (
			dir                     string
			personID                int64
			key                     []byte
			sec, user, nick, avatar *string
			verified                *bool
		)
		f := &ttv1.Follow{Obs: observation(at)}
		if err := rows.Scan(&f.UserId, &dir, &personID, &key, &f.Private, &f.VideoCount, &f.FollowerCount, &f.FollowingCount,
			&sec, &user, &nick, &avatar, &verified); err != nil {
			return nil, err
		}
		f.Direction = ttv1.FollowDirection(enumValue(ttv1.FollowDirection_value, "FOLLOW_DIRECTION_", dir))
		f.Person = &ttv1.Person{AuthorKey: key, UserId: &personID, SecUid: str(sec), Username: str(user),
			Nickname: str(nick), AvatarUrl: str(avatar), Verified: verified}
		out = append(out, f)
	}
	return out, rows.Err()
}
