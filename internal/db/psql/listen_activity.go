package psql

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/gabehf/koito/internal/db"
	"github.com/gabehf/koito/internal/logger"
	"github.com/gabehf/koito/internal/repository"
	"github.com/jackc/pgx/v5"
)

func (d *Psql) GetListenActivity(ctx context.Context, opts db.ListenActivityOpts) ([]db.ListenActivityItem, error) {
	l := logger.FromContext(ctx)
	if opts.Month != 0 && opts.Year == 0 {
		return nil, errors.New("year must be specified with month")
	}
	// Default to range = 12 if not set
	if opts.Range == 0 {
		opts.Range = db.DefaultRange
	}
	t1, t2 := db.ListenActivityOptsToTimes(opts)
	var listenActivity []db.ListenActivityItem
	if opts.AlbumID > 0 {
		l.Debug().Msgf("Fetching listen activity for %d %s(s) from %v to %v for release group %d",
			opts.Range, opts.Step, t1.Format("Jan 02, 2006 15:04:05 MST"), t2.Format("Jan 02, 2006 15:04:05 MST"), opts.AlbumID)
		rows, err := d.q.ListenActivityForRelease(ctx, repository.ListenActivityForReleaseParams{
			Column1:      opts.Timezone.String(),
			ListenedAt:   t1,
			ListenedAt_2: t2,
			ReleaseID:    opts.AlbumID,
		})
		if err != nil {
			return nil, fmt.Errorf("GetListenActivity: ListenActivityForRelease: %w", err)
		}
		listenActivity = make([]db.ListenActivityItem, len(rows))
		for i, row := range rows {
			t := db.ListenActivityItem{
				Start:   row.Day.Time,
				Listens: row.ListenCount,
			}
			listenActivity[i] = t
		}
		l.Debug().Msgf("Database responded with %d steps", len(rows))
	} else if opts.ArtistID > 0 {
		l.Debug().Msgf("Fetching listen activity for %d %s(s) from %v to %v for artist %d",
			opts.Range, opts.Step, t1.Format("Jan 02, 2006 15:04:05 MST"), t2.Format("Jan 02, 2006 15:04:05 MST"), opts.ArtistID)
		rows, err := d.q.ListenActivityForArtist(ctx, repository.ListenActivityForArtistParams{
			Column1:      opts.Timezone.String(),
			ListenedAt:   t1,
			ListenedAt_2: t2,
			ArtistID:     opts.ArtistID,
		})
		if err != nil {
			return nil, fmt.Errorf("GetListenActivity: ListenActivityForArtist: %w", err)
		}
		listenActivity = make([]db.ListenActivityItem, len(rows))
		for i, row := range rows {
			t := db.ListenActivityItem{
				Start:   row.Day.Time,
				Listens: row.ListenCount,
			}
			listenActivity[i] = t
		}
		l.Debug().Msgf("Database responded with %d steps", len(rows))
	} else if opts.TrackID > 0 {
		l.Debug().Msgf("Fetching listen activity for %d %s(s) from %v to %v for track %d",
			opts.Range, opts.Step, t1.Format("Jan 02, 2006 15:04:05 MST"), t2.Format("Jan 02, 2006 15:04:05 MST"), opts.TrackID)
		rows, err := d.q.ListenActivityForTrack(ctx, repository.ListenActivityForTrackParams{
			Column1:      opts.Timezone.String(),
			ListenedAt:   t1,
			ListenedAt_2: t2,
			ID:           opts.TrackID,
		})
		if err != nil {
			return nil, fmt.Errorf("GetListenActivity: ListenActivityForTrack: %w", err)
		}
		listenActivity = make([]db.ListenActivityItem, len(rows))
		for i, row := range rows {
			t := db.ListenActivityItem{
				Start:   row.Day.Time,
				Listens: row.ListenCount,
			}
			listenActivity[i] = t
		}
		l.Debug().Msgf("Database responded with %d steps", len(rows))
	} else {
		l.Debug().Msgf("Fetching listen activity for %d %s(s) from %v to %v",
			opts.Range, opts.Step, t1.Format("Jan 02, 2006 15:04:05 MST"), t2.Format("Jan 02, 2006 15:04:05 MST"))
		rows, err := d.q.ListenActivity(ctx, repository.ListenActivityParams{
			Column1:      opts.Timezone.String(),
			ListenedAt:   t1,
			ListenedAt_2: t2,
		})
		if err != nil {
			return nil, fmt.Errorf("GetListenActivity: ListenActivity: %w", err)
		}
		listenActivity = make([]db.ListenActivityItem, len(rows))
		for i, row := range rows {
			t := db.ListenActivityItem{
				Start:   row.Day.Time,
				Listens: row.ListenCount,
			}
			listenActivity[i] = t
		}
		l.Debug().Msgf("Database responded with %d steps", len(rows))
	}

	return listenActivity, nil
}

func (d *Psql) queryListenHourBuckets(ctx context.Context, opts db.ListenActivityOpts, cutoff time.Time) ([]int64, error) {
	var query string
	var args []any

	switch {
	case opts.ArtistID > 0:
		query = `
			SELECT DISTINCT floor(EXTRACT(EPOCH FROM l.listened_at) / 3600)::bigint AS hour_bucket
			FROM listens l
			JOIN artist_tracks at2 ON l.track_id = at2.track_id
			WHERE l.listened_at <= $1 AND at2.artist_id = $2
			ORDER BY hour_bucket DESC`
		args = []any{cutoff, opts.ArtistID}
	case opts.AlbumID > 0:
		query = `
			SELECT DISTINCT floor(EXTRACT(EPOCH FROM l.listened_at) / 3600)::bigint AS hour_bucket
			FROM listens l
			JOIN tracks t ON l.track_id = t.id
			WHERE l.listened_at <= $1 AND t.release_id = $2
			ORDER BY hour_bucket DESC`
		args = []any{cutoff, opts.AlbumID}
	case opts.TrackID > 0:
		query = `
			SELECT DISTINCT floor(EXTRACT(EPOCH FROM listened_at) / 3600)::bigint AS hour_bucket
			FROM listens
			WHERE listened_at <= $1 AND track_id = $2
			ORDER BY hour_bucket DESC`
		args = []any{cutoff, opts.TrackID}
	default:
		query = `
			SELECT DISTINCT floor(EXTRACT(EPOCH FROM listened_at) / 3600)::bigint AS hour_bucket
			FROM listens
			WHERE listened_at <= $1
			ORDER BY hour_bucket DESC`
		args = []any{cutoff}
	}

	rows, err := d.conn.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	buckets := []int64{}
	for rows.Next() {
		var hourUnix int64
		if err := rows.Scan(&hourUnix); err != nil {
			return nil, err
		}
		buckets = append(buckets, hourUnix)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return buckets, nil
}

func listenDaysFromHourBuckets(buckets []int64, loc *time.Location) []time.Time {
	daySet := make(map[time.Time]struct{}, len(buckets))
	for _, hourUnix := range buckets {
		t := time.Unix(hourUnix*3600, 0).In(loc)
		day := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, loc)
		daySet[day] = struct{}{}
	}

	days := make([]time.Time, 0, len(daySet))
	for day := range daySet {
		days = append(days, day)
	}
	sort.Slice(days, func(i, j int) bool {
		return days[i].After(days[j])
	})
	return days
}

func (d *Psql) GetListenStreak(ctx context.Context, opts db.ListenActivityOpts) (int, error) {
	loc := opts.Timezone
	if loc == nil {
		loc = time.UTC
	}

	now := time.Now().In(loc)
	endOfToday := time.Date(now.Year(), now.Month(), now.Day(), 23, 59, 59, 999999999, loc)

	buckets, err := d.queryListenHourBuckets(ctx, opts, endOfToday)
	if err != nil {
		return 0, fmt.Errorf("GetListenStreak: %w", err)
	}
	days := listenDaysFromHourBuckets(buckets, loc)
	if len(days) == 0 {
		return 0, nil
	}

	today := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, loc)
	yesterday := today.AddDate(0, 0, -1)
	if days[0].Before(yesterday) {
		return 0, nil
	}

	streak := 0
	expected := days[0]
	for _, day := range days {
		if !day.Equal(expected) {
			break
		}
		streak++
		expected = expected.AddDate(0, 0, -1)
	}
	return streak, nil
}

func (d *Psql) GetActiveDays(ctx context.Context, tz *time.Location) (int, error) {
	now := time.Now()
	eod := time.Date(now.Year(), now.Month(), now.Day()+1, 0, 0, 0, 0, tz)

	var count int
	err := d.conn.QueryRow(ctx, `
		SELECT COUNT(DISTINCT floor(EXTRACT(EPOCH FROM listened_at) / 86400)::bigint)
		FROM listens
		WHERE listened_at <= $1`, eod).Scan(&count)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return 0, fmt.Errorf("GetActiveDays: %w", err)
	}
	return count, nil
}

func (d *Psql) GetLongestListenStreak(ctx context.Context, opts db.ListenActivityOpts) (int, error) {
	loc := opts.Timezone
	if loc == nil {
		loc = time.UTC
	}

	now := time.Now().In(loc)
	endOfToday := time.Date(now.Year(), now.Month(), now.Day(), 23, 59, 59, 999999999, loc)

	buckets, err := d.queryListenHourBuckets(ctx, opts, endOfToday)
	if err != nil {
		return 0, fmt.Errorf("GetLongestListenStreak: %w", err)
	}
	days := listenDaysFromHourBuckets(buckets, loc)

	longest := 0
	current := 0
	for i, day := range days {
		if i == 0 {
			current = 1
			continue
		}
		if days[i-1].AddDate(0, 0, -1).Equal(day) {
			current++
		} else {
			if current > longest {
				longest = current
			}
			current = 1
		}
	}
	if current > longest {
		longest = current
	}
	return longest, nil
}
