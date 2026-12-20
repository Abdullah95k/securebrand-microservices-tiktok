-- +goose Up
-- Cross-platform hand-offs (owner D-027, 2026-12-20).
--
-- xplat_found: an account on another platform (Facebook, Instagram,
-- YouTube, X, Telegram, Threads, Snapchat, LinkedIn) named in a TikTok
-- account's bio or bio link (profile_link) or in a post's caption
-- (link_in_content). One row a target account: where it was first and last
-- seen, how often, and when it was last published on
-- discovery.candidate.v1 (internal/tt/xplat). A row is published again
-- when it is seen on a new TikTok account.
CREATE TABLE xplat_found (
    target_platform  text NOT NULL,
    ref              text NOT NULL,            -- the normalised handle, else the link's path
    handle           text,
    url              text NOT NULL,
    source           text NOT NULL CHECK (source IN ('profile_link', 'link_in_content')),
    user_id          bigint NOT NULL,          -- the TikTok account it was seen on (last)
    post_id          bigint,                   -- the caption's post (link_in_content)
    accounts         int NOT NULL DEFAULT 1,   -- distinct TikTok accounts it was seen on
    sightings        bigint NOT NULL DEFAULT 1,
    first_seen_at    timestamptz NOT NULL,
    last_seen_at     timestamptz NOT NULL,
    changed_at       timestamptz NOT NULL,     -- a new TikTok account named it
    published_at     timestamptz,
    PRIMARY KEY (target_platform, ref)
);
CREATE INDEX xplat_found_unpublished_idx ON xplat_found (changed_at)
    WHERE published_at IS NULL OR published_at < changed_at;

-- Which TikTok accounts named it, so a repeat on the same account is not a
-- new account.
CREATE TABLE xplat_seen_on (
    target_platform  text NOT NULL,
    ref              text NOT NULL,
    user_id          bigint NOT NULL,
    PRIMARY KEY (target_platform, ref, user_id)
);

-- Candidates other collectors found for TikTok (discovery.candidate.v1,
-- target_platform tt) arrive as the source 'handoff'; via is the finder
-- and the platform it was found on ("fbs:fb").
ALTER TABLE account_sources DROP CONSTRAINT account_sources_how_check;
ALTER TABLE account_sources ADD CONSTRAINT account_sources_how_check
    CHECK (how IN ('api', 'import', 'mention', 'reply', 'commenter', 'search', 'hashtag',
                   'sound', 'feed', 'related', 'following', 'follower', 'repost', 'handoff'));

-- +goose Down
DELETE FROM account_sources WHERE how = 'handoff';
ALTER TABLE account_sources DROP CONSTRAINT account_sources_how_check;
ALTER TABLE account_sources ADD CONSTRAINT account_sources_how_check
    CHECK (how IN ('api', 'import', 'mention', 'reply', 'commenter', 'search', 'hashtag',
                   'sound', 'feed', 'related', 'following', 'follower', 'repost'));
DROP TABLE xplat_seen_on;
DROP TABLE xplat_found;
