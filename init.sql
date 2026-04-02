CREATE TABLE IF NOT EXISTS likes (
    event_id    UUID PRIMARY KEY,
    post_id     VARCHAR(255) NOT NULL,
    liked_by    VARCHAR(255) NOT NULL,
    liked_to    VARCHAR(255) NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_likes_liked_to ON likes(liked_to);
CREATE INDEX IF NOT EXISTS idx_likes_post_id  ON likes(post_id);