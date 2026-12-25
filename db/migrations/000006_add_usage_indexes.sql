-- +goose Up

CREATE INDEX IF NOT EXISTS idx_listens_user_id ON listens(user_id);
CREATE INDEX IF NOT EXISTS idx_artist_tracks_track_id ON artist_tracks(track_id);
CREATE INDEX IF NOT EXISTS idx_artist_tracks_artist_id ON artist_tracks(artist_id);
CREATE INDEX IF NOT EXISTS idx_artist_releases_release_id ON artist_releases(release_id);
CREATE INDEX IF NOT EXISTS idx_sessions_expires_at ON sessions(expires_at);

-- +goose Down

DROP INDEX IF EXISTS idx_listens_user_id;
DROP INDEX IF EXISTS idx_artist_tracks_track_id;
DROP INDEX IF EXISTS idx_artist_tracks_artist_id;
DROP INDEX IF EXISTS idx_artist_releases_release_id;
DROP INDEX IF EXISTS idx_sessions_expires_at;
