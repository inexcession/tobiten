package postgres

import (
	"context"
	"math"
	"testing"

	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/testdb"
)

func TestCatalogueRepository_UnknownRangeBandCapacityMatchesDomain(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := testdb.New(t)

	samples := make([]float64, 0, 3011)
	samples = append(samples, -1, 0, 0.0005, 0.0014, 0.0019, 0.0024, 0.29, 0.5, 0.9999, 1.0, 1.5)
	for m := 1; m <= 1000; m++ {
		exact := float64(m) / 1000.0
		samples = append(samples, math.Nextafter(exact, 0), exact, math.Nextafter(exact, 1))
	}

	rows, err := db.Query(ctx,
		`SELECT agg.min_ch_pos, `+unknownRangeBandCapacitySQL+` AS band_capacity FROM unnest($1::double precision[]) AS agg(min_ch_pos)`,
		samples,
	)
	if err != nil {
		t.Fatalf("query unknownRangeBandCapacitySQL: %v", err)
	}
	defer rows.Close()

	checked := 0
	for rows.Next() {
		var (
			pos    float64
			sqlCap int
		)
		if err := rows.Scan(&pos, &sqlCap); err != nil {
			t.Fatalf("scan band_capacity: %v", err)
		}
		goCap := domain.UnknownRangeBandCapacity(&pos)
		if sqlCap != goCap {
			t.Fatalf("band capacity mismatch at %.17g: SQL=%d Go=%d", pos, sqlCap, goCap)
		}
		checked++
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows err: %v", err)
	}
	if checked != len(samples) {
		t.Fatalf("checked %d rows, want %d", checked, len(samples))
	}
}
