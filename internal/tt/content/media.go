package content

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	mediav1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/media/v1"
	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	ttv1 "github.com/abdullah95k/securebrand-microservices-tiktok/gen/go/securebrand/tt/v1"
	"github.com/abdullah95k/securebrand-microservices-tiktok/internal/platform/metrics"
)

// StoredFile is a media file tks-media-downloader stored, as the
// downloader and the ledger know it: the file's own ids, owner and
// object, from its task or its row in tt.media.
type StoredFile struct {
	// MediaID is tks's UUIDv5 (tt.media.media_id).
	MediaID string
	Kind    ttv1.MediaKind
	Variant string
	// The owner: the comment, else the post, else the sound, else the
	// account (UserID is also the file's account).
	UserID    int64
	PostID    *int64
	CommentID *int64
	MusicID   *int64
	Width     int32
	Height    int32
	// DurationMs is 0 when unknown.
	DurationMs int64
	// The object: SHA256 is the raw digest.
	Bucket, Key, ContentType string
	Size                     int64
	SHA256                   []byte
	StoredAt                 time.Time
	JobIDs                   []string
}

// Handoff is a MediaReady's settings (tt.content.media).
type Handoff struct {
	DeleteAfter       time.Duration
	RequiredConsumers []string
}

// MediaID returns tks's media UUID from the contract's media ID
// ("tt:media:<uuid>"); a bare UUID is returned as it is (tks's own topics).
func MediaID(id string) string {
	return strings.TrimPrefix(id, ID("media", ""))
}

// MediaReady maps a stored file to content.media.ready.v1 (key: the media
// ID). attempt is 1 for the first announcement and one more for each
// after a consumer's retryable failure; the event id is the same for the
// same announcement, so a redelivery is one event. delete_after is the
// stored time plus the setting, the same on every announcement: the hard
// deadline at which tks's sweeper deletes the file. Nil when
// the file has no owner or kind the contract knows.
func MediaReady(f StoredFile, attempt int32, h Handoff) *mediav1.MediaReady {
	t, role := mediaRole(f.Kind)
	owner, ownerKind := mediaOwner(f.UserID, f.PostID, f.CommentID, f.MusicID)
	if f.MediaID == "" || t == contentv1.MediaType_MEDIA_TYPE_UNSPECIFIED || owner == "" {
		return nil
	}
	id := ID("media", f.MediaID)
	sum := sha256.Sum256([]byte(id + "|ready|" + strconv.FormatInt(int64(attempt), 10)))
	m := &mediav1.MediaReady{
		EventId: hex.EncodeToString(sum[:]), Platform: Platform, MediaId: id,
		OwnerId: owner, OwnerKind: ownerKind, Type: t, Role: role, Variant: f.Variant,
		Object: &mediav1.StorageObject{Bucket: f.Bucket, Key: f.Key, SizeBytes: f.Size, Sha256: hex.EncodeToString(f.SHA256),
			ContentType: f.ContentType},
		StoredAt:          timestamppb.New(f.StoredAt),
		DeleteAfter:       timestamppb.New(f.StoredAt.Add(h.DeleteAfter)),
		RequiredConsumers: h.RequiredConsumers,
		Attempt:           attempt,
		Provenance: &contentv1.Provenance{Collector: Collector, CollectorVersion: collectorVersion, JobIds: f.JobIDs,
			Acquisition: contentv1.Acquisition_ACQUISITION_SCRAPED_LOGGED_OUT},
	}
	if f.UserID != 0 {
		m.AccountId = idOf("account", f.UserID)
	}
	if f.Width > 0 && f.Height > 0 {
		m.Width, m.Height = proto.Int32(f.Width), proto.Int32(f.Height)
	}
	if f.DurationMs > 0 {
		m.DurationMs = proto.Int64(f.DurationMs)
	}
	return m
}

// mediaOwner is a file's owner ID and kind: its comment, else its post,
// else its sound, else its account.
func mediaOwner(user int64, post, comment, music *int64) (string, string) {
	switch {
	case comment != nil && *comment != 0:
		return idOf("comment", *comment), "comment"
	case post != nil && *post != 0:
		return idOf("post", *post), "post"
	case music != nil && *music != 0:
		return idOf("audio", *music), "audio"
	case user != 0:
		return idOf("account", user), "account"
	}
	return "", ""
}

// MediaDeleted maps a file tks-media-downloader's sweeper removed to
// content.media.deleted.v1 (key: the media ID): acked when every required
// consumer acknowledged it, else expired (delete_after passed). The event
// id is the same for the same file's deletion, so a repeat is one event.
func MediaDeleted(mediaID string, acked bool, at time.Time) *mediav1.MediaDeleted {
	id := ID("media", mediaID)
	sum := sha256.Sum256([]byte(id + "|deleted"))
	reason := mediav1.DeleteReason_DELETE_REASON_EXPIRED
	if acked {
		reason = mediav1.DeleteReason_DELETE_REASON_PROCESSED
	}
	return &mediav1.MediaDeleted{EventId: hex.EncodeToString(sum[:]), MediaId: id, Reason: reason,
		DeletedAt: timestamppb.New(at), Platform: Platform}
}

// NeverStored says on content.media.deleted.v1 that a file a post or comment
// names was never stored and won't be (contract v1.24.0), decided at. The
// event id is the same for the same file, so a repeat is one event.
func NeverStored(mediaID string, at time.Time) *mediav1.MediaDeleted {
	id := ID("media", mediaID)
	sum := sha256.Sum256([]byte(id + "|never_stored"))
	return &mediav1.MediaDeleted{EventId: hex.EncodeToString(sum[:]), MediaId: id,
		Reason: mediav1.DeleteReason_DELETE_REASON_NEVER_STORED, DeletedAt: timestamppb.New(at), Platform: Platform}
}

// neverStored are the records for the files of events that go out which will
// never be stored (Event.Never), by file with when it was decided: not
// those stored before, when the post was young enough.
func (e *Emitter) neverStored(ctx context.Context, tx pgx.Tx, files map[string]time.Time) ([]*kgo.Record, error) {
	if len(files) == 0 {
		return nil, nil
	}
	rows, err := tx.Query(ctx, `SELECT media_id::text FROM media WHERE media_id = ANY($1::uuid[])
		AND status IN ('stored', 'ready', 'deleted', 'expired', 'given_up')`, slices.Collect(maps.Keys(files)))
	if err != nil {
		return nil, fmt.Errorf("content: files never stored: %w", err)
	}
	known, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("content: files never stored: %w", err)
	}
	for _, id := range known {
		delete(files, id)
	}
	var out []*kgo.Record
	for id, at := range files {
		m := NeverStored(id, at)
		if err := Check(m, e.Options); err != nil {
			metrics.ContentEvents.WithLabelValues(TopicMediaDeleted, "invalid").Inc()
			slog.Warn("content: event breaks the contract, not sent", "topic", TopicMediaDeleted, "id", m.MediaId, "err", err)
			continue
		}
		rec, err := Record(e.Producer, TopicMediaDeleted, m.MediaId, m)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	return out, nil
}
