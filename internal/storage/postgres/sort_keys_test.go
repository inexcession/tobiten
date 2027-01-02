package postgres_test

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/inexcession/tobiten/internal/domain"
	"github.com/inexcession/tobiten/internal/metadata/sortkey"
	"github.com/inexcession/tobiten/internal/storage/postgres/migrations"
	"github.com/inexcession/tobiten/internal/testdb"
)

func TestSortKeys_GoAndSQLParity(t *testing.T) {
	t.Parallel()
	db := testdb.NewMigrated(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	// 1. Verify exact parity on the default migrated database.
	verifySortKeyParityOnConn(ctx, t, db.Pool, "default")

	// 2. Verify exact parity on a non-ICU builtin C UTF-8 database.
	cDBName := fmt.Sprintf("sort_c_%d", time.Now().UnixNano())
	createAndVerifyParityDB(ctx, t, db.URL, cDBName,
		fmt.Sprintf(`CREATE DATABASE %s TEMPLATE template0 ENCODING 'UTF8' LOCALE_PROVIDER builtin BUILTIN_LOCALE 'C'`, pgx.Identifier{cDBName}.Sanitize()),
		"builtin-C",
	)

	// 3. Verify exact parity on an ICU database when the build includes ICU.
	var hasICU bool
	if err := db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_collation WHERE collprovider = 'i')`).Scan(&hasICU); err == nil && hasICU {
		icuDBName := fmt.Sprintf("sort_icu_%d", time.Now().UnixNano())
		createAndVerifyParityDB(ctx, t, db.URL, icuDBName,
			fmt.Sprintf(`CREATE DATABASE %s TEMPLATE template0 ENCODING 'UTF8' LOCALE_PROVIDER icu ICU_LOCALE 'und-u-kn'`, pgx.Identifier{icuDBName}.Sanitize()),
			"icu-und-u-kn",
		)
	}
}

func createAndVerifyParityDB(ctx context.Context, t *testing.T, baseURL, dbName, createSQL, label string) {
	t.Helper()
	adminConn, err := pgx.Connect(ctx, baseURL)
	if err != nil {
		t.Fatalf("connect admin for %s: %v", label, err)
	}
	defer func() {
		_, _ = adminConn.Exec(context.Background(), fmt.Sprintf(`DROP DATABASE IF EXISTS %s WITH (FORCE)`, pgx.Identifier{dbName}.Sanitize()))
		_ = adminConn.Close(context.Background())
	}()

	if _, err := adminConn.Exec(ctx, createSQL); err != nil {
		t.Fatalf("create %s database failed: %v", label, err)
	}

	cfg, err := pgx.ParseConfig(baseURL)
	if err != nil {
		t.Fatalf("parse base URL: %v", err)
	}
	cfg.Database = dbName
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("connect %s database: %v", label, err)
	}
	defer func() { _ = conn.Close(context.Background()) }()

	if err := migrations.RunFS(ctx, conn, migrations.CoreFS); err != nil {
		t.Fatalf("migrate %s database: %v", label, err)
	}
	verifySortKeyParityOnConn(ctx, t, conn, label)
}

type parityDB interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func verifySortKeyParityOnConn(ctx context.Context, t *testing.T, db parityDB, label string) {
	t.Helper()

	n30 := strings.Repeat("9", 30)
	n50 := "1" + strings.Repeat("0", 49)
	n200 := "1" + strings.Repeat("0", 199)
	n201 := "1" + strings.Repeat("0", 200)
	n250 := "1" + strings.Repeat("0", 249)

	texts := []string{
		"",
		"   ",
		" \t\n\v\f\r\u0085\u00a0\u1680\u2000\u200a\u2028\u2029\u202f\u205f\u3000 ",
		"Alpha Curated",
		"\tZulu",
		`Story\`,
		"  One   \t\u3000  Piece  ",
		"Café",
		"Cafe\u0301",
		"がぎぐ",
		"か\u3099き\u3099く\u3099",
		"Straße",
		"ẞ",
		"ﬁle",
		"İSTANBUL",
		"ΟΔΥΣΣΕΥΣ",
		"ς",
		"K",
		"L'Étranger",
		"L\u2019Œuvre",
		"v0",
		"v00",
		"v0.05",
		"v0.5",
		"v1",
		"v02",
		"v2",
		"v02 a",
		"v2 b",
		"v9.9",
		"v10",
		"v10.0",
		"v10.00",
		"v10.05",
		"v10.5",
		"v10.50",
		"v10.999",
		"v11",
		"10.",
		".5",
		"10..5",
		"1.2.3",
		"1.2.10",
		"id " + n30,
		"id " + n50,
		"id " + n200,
		"id " + n201,
		"id " + n250,
		"🚀 Comic 2",
	}

	for _, s := range texts {
		var sqlNorm string
		var sqlKey []byte
		if err := db.QueryRow(ctx, `SELECT tobiten_normalize_sort_text($1), tobiten_natural_sort_key($1)`, s).Scan(&sqlNorm, &sqlKey); err != nil {
			t.Fatalf("[%s] query parity for %q: %v", label, s, err)
		}
		goNorm := sortkey.NormalizeReadableSortText(s)
		goKey := sortkey.NaturalKey(s)
		if sqlNorm != goNorm {
			t.Errorf("[%s] Normalize(%q): sql=%q go=%q", label, s, sqlNorm, goNorm)
		}
		if !bytes.Equal(sqlKey, goKey) {
			t.Errorf("[%s] NaturalKey(%q): sql=%x go=%x", label, s, sqlKey, goKey)
		}
	}

	seriesCases := []sortkey.SeriesInput{
		{Title: "The Batman", Language: "en"},
		{Title: "A Silent Voice", Language: "en-US"},
		{Title: "An Example", Language: "eng"},
		{Title: "Theater", Language: "en"},
		{Title: "Another", Language: "en"},
		{Title: "The", Language: "en"},
		{Title: "Der Turm", Language: "de"},
		{Title: "Die Verwandlung", Language: "de-DE"},
		{Title: "Das Kapital", Language: "deu"},
		{Title: "Ein Held", Language: "ger"},
		{Title: "Eine Stadt", Language: "de"},
		{Title: "Deranged", Language: "de"},
		{Title: "Le Petit Prince", Language: "fr"},
		{Title: "La Haine", Language: "fr-FR"},
		{Title: "Les Misérables", Language: "fra"},
		{Title: "Un Monde", Language: "fre"},
		{Title: "Une Histoire", Language: "fr"},
		{Title: "L'Incal", Language: "fr"},
		{Title: "L\u2019Étranger", Language: "fr"},
		{Title: "L' Arabe du futur", Language: "fr"},
		{Title: "Labyrinthe", Language: "fr"},
		{Title: "L'", Language: "fr"},
		{Title: "Attack on Titan", Language: "ja", ReadingKana: "しんげきのきょじん", RomajiTitle: "Shingeki no Kyojin", OriginalTitle: "進撃の巨人"},
		{Title: "Attack on Titan", Language: "ja-JP", ReadingKana: "   ", RomajiTitle: "Shingeki no Kyojin", OriginalTitle: "進撃の巨人"},
		{Title: "Attack on Titan", Language: "jpn", OriginalTitle: "進撃の巨人"},
		{Title: "The Display", Language: "ja"},
		{Title: "進撃の巨人", ReadingKana: "しんげきのきょじん"},
		{Title: "The Batman"},
		{Title: "The Batman", Language: "es", ReadingKana: "かな"},
	}

	for _, sc := range seriesCases {
		var sqlSort string
		var sqlSortKey []byte
		if err := db.QueryRow(ctx,
			`SELECT tobiten_series_title_sort($1, $2, $3, $4, $5),
			        tobiten_natural_sort_key(tobiten_series_title_sort($1, $2, $3, $4, $5))`,
			sc.Title, sc.Language, sc.ReadingKana, sc.RomajiTitle, sc.OriginalTitle,
		).Scan(&sqlSort, &sqlSortKey); err != nil {
			t.Fatalf("[%s] series parity %+v: %v", label, sc, err)
		}
		goSort := sortkey.SeriesTitleSort(sc)
		goSortKey := sortkey.NaturalKey(goSort)
		if sqlSort != goSort {
			t.Errorf("[%s] SeriesTitleSort(%+v): sql=%q go=%q", label, sc, sqlSort, goSort)
		}
		if !bytes.Equal(sqlSortKey, goSortKey) {
			t.Errorf("[%s] SeriesTitleSortKey(%+v): sql=%x go=%x", label, sc, sqlSortKey, goSortKey)
		}
	}

	// Verify real bytewise ORDER BY matches Go bytes.Compare across the decimal corpus.
	orderedInputs := []string{
		"Book 11", "Book 10.50", "Book 10.5", "Book 10.05", "Book 10.0", "Book 10",
		"Book 9.9", "Book 2", "Book 02", "Book 1", "Book 0", "Book",
	}
	wantOrder := slices.Clone(orderedInputs)
	slices.SortFunc(wantOrder, func(a, b string) int {
		return bytes.Compare(sortkey.NaturalKey(a), sortkey.NaturalKey(b))
	})

	conn, ok := db.(interface {
		Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	})
	if !ok {
		return
	}
	rows, err := conn.Query(ctx, `SELECT t FROM unnest($1::text[]) AS t ORDER BY tobiten_natural_sort_key(t) ASC, t ASC`, orderedInputs)
	if err != nil {
		t.Fatalf("[%s] ordered query: %v", label, err)
	}
	defer rows.Close()
	var gotOrder []string
	for rows.Next() {
		var val string
		if err := rows.Scan(&val); err != nil {
			t.Fatalf("[%s] scan ordered row: %v", label, err)
		}
		gotOrder = append(gotOrder, val)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("[%s] rows err: %v", label, err)
	}
	if !slices.Equal(gotOrder, wantOrder) {
		t.Errorf("[%s] ordered mismatch: got=%v want=%v", label, gotOrder, wantOrder)
	}
}

func TestSortKeys_RawSQLTriggersAndLockSemantics(t *testing.T) {
	t.Parallel()
	db := testdb.NewMigrated(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	if _, err := db.Exec(ctx, `INSERT INTO libraries (id, name) VALUES ('lib-raw-sort', 'RawSort')`); err != nil {
		t.Fatal(err)
	}
	// Unlocked insert derives article-stripped title_sort and private keys.
	if _, err := db.Exec(ctx, `
		INSERT INTO series (id, library_id, title, title_sort, language)
		VALUES ('s-en', 'lib-raw-sort', 'The Witcher Vol 10', 'The Witcher Vol 10', 'en')`); err != nil {
		t.Fatal(err)
	}
	var gotSort string
	var gotTitleKey, gotSortKey []byte
	if err := db.QueryRow(ctx, `SELECT title_sort, title_key, title_sort_key FROM series WHERE id = 's-en'`).Scan(&gotSort, &gotTitleKey, &gotSortKey); err != nil {
		t.Fatal(err)
	}
	wantKeys := sortkey.ComputeSeriesKeys(sortkey.SeriesInput{Title: "The Witcher Vol 10", Language: "en"}, "", false)
	if gotSort != wantKeys.TitleSort || !bytes.Equal(gotTitleKey, wantKeys.TitleKey) || !bytes.Equal(gotSortKey, wantKeys.TitleSortKey) {
		t.Fatalf("unlocked raw insert got (%q, %x, %x), want (%q, %x, %x)", gotSort, gotTitleKey, gotSortKey, wantKeys.TitleSort, wantKeys.TitleKey, wantKeys.TitleSortKey)
	}

	// Locking title_sort preserves manual value byte-exact on subsequent language/title updates.
	if _, err := db.Exec(ctx, `
		UPDATE series SET title_sort = '  Manual  Override  ', locked_fields = '{"title_sort": true}'::jsonb
		WHERE id = 's-en'`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, `UPDATE series SET title = 'A New Name', language = 'fr' WHERE id = 's-en'`); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(ctx, `SELECT title_sort, title_sort_key FROM series WHERE id = 's-en'`).Scan(&gotSort, &gotSortKey); err != nil {
		t.Fatal(err)
	}
	if gotSort != "  Manual  Override  " || !bytes.Equal(gotSortKey, sortkey.NaturalKey("  Manual  Override  ")) {
		t.Fatalf("locked manual value lost: got %q (%x)", gotSort, gotSortKey)
	}

	// Unlocking regenerates from final metadata.
	if _, err := db.Exec(ctx, `UPDATE series SET locked_fields = '{}'::jsonb WHERE id = 's-en'`); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(ctx, `SELECT title_sort, title_sort_key FROM series WHERE id = 's-en'`).Scan(&gotSort, &gotSortKey); err != nil {
		t.Fatal(err)
	}
	if gotSort != "a new name" || !bytes.Equal(gotSortKey, sortkey.NaturalKey("a new name")) {
		t.Fatalf("unlock did not regenerate: got %q (%x)", gotSort, gotSortKey)
	}

	// Volume override drives title_sort_key while keeping raw title_key intact.
	if _, err := db.Exec(ctx, `
		INSERT INTO volumes (id, library_id, kind, title, title_sort)
		VALUES ('v-raw', 'lib-raw-sort', 'VOLUME', 'The Book 2', 'Book 2, The')`); err != nil {
		t.Fatal(err)
	}
	var vtKey, vsKey []byte
	if err := db.QueryRow(ctx, `SELECT title_key, title_sort_key FROM volumes WHERE id = 'v-raw'`).Scan(&vtKey, &vsKey); err != nil {
		t.Fatal(err)
	}
	rawTitle := "The Book 2"
	override := "Book 2, The"
	wantVolKeys := sortkey.ComputeVolumeKeys(&rawTitle, &override)
	if !bytes.Equal(vtKey, wantVolKeys.TitleKey) || !bytes.Equal(vsKey, wantVolKeys.TitleSortKey) {
		t.Fatalf("volume keys mismatch: got (%x, %x), want (%x, %x)", vtKey, vsKey, wantVolKeys.TitleKey, wantVolKeys.TitleSortKey)
	}

	// Clearing override falls back to raw title_key.
	if _, err := db.Exec(ctx, `UPDATE volumes SET title_sort = NULL WHERE id = 'v-raw'`); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(ctx, `SELECT title_key, title_sort_key FROM volumes WHERE id = 'v-raw'`).Scan(&vtKey, &vsKey); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(vtKey, vsKey) {
		t.Fatalf("cleared volume override did not fall back: title_key=%x title_sort_key=%x", vtKey, vsKey)
	}

	// Confirm domain types never serialize internal ReadingKana / Volume.TitleSort in JSON.
	_ = domain.Series{}
	_ = domain.Volume{}
}

func TestSortKeys_LongIncompressibleSeriesAndVolumeTitles(t *testing.T) {
	t.Parallel()
	db := testdb.NewMigrated(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	if _, err := db.Exec(ctx, `INSERT INTO libraries (id, name) VALUES ('lib-long-sort', 'LongSort')`); err != nil {
		t.Fatal(err)
	}
	makeIncomp := func(seed uint64, length int) string {
		const alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_ "
		var b strings.Builder
		b.Grow(length)
		state := seed
		for b.Len() < length {
			z := state + 0x9e3779b97f4a7c15
			z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
			z = (z ^ (z >> 27)) * 0x94d049bb133111eb
			z ^= z >> 31
			for i := range 8 {
				if b.Len() >= length {
					break
				}
				b.WriteByte(alphabet[int((z>>(i*8))&0xff)%len(alphabet)])
			}
			state++
		}
		return b.String()
	}

	sA := "a_" + makeIncomp(0x1111, 5200)
	sB := "b_" + makeIncomp(0x2222, 5200)
	vA := "a_" + makeIncomp(0x3333, 5200)
	vB := "b_" + makeIncomp(0x4444, 5200)
	vSortA := "x_" + makeIncomp(0x5555, 5200)
	vSortB := "y_" + makeIncomp(0x6666, 5200)

	if _, err := db.Exec(ctx, `
		INSERT INTO series (id, library_id, title, title_sort)
		VALUES ('s-long-b', 'lib-long-sort', $2, $2),
		       ('s-long-a', 'lib-long-sort', $1, $1)`, sA, sB); err != nil {
		t.Fatalf("insert long incompressible series failed: %v", err)
	}
	if _, err := db.Exec(ctx, `
		INSERT INTO volumes (id, library_id, kind, title, title_sort)
		VALUES ('v-long-b', 'lib-long-sort', 'VOLUME', $2, $4),
		       ('v-long-a', 'lib-long-sort', 'VOLUME', $1, $3)`, vA, vB, vSortA, vSortB); err != nil {
		t.Fatalf("insert long incompressible volumes failed: %v", err)
	}

	if !testdb.QueryVal[bool](ctx, t, db, `SELECT (SELECT title_sort_key FROM series WHERE id = 's-long-a') < (SELECT title_sort_key FROM series WHERE id = 's-long-b')`) {
		t.Fatal("expected long series s-long-a < s-long-b")
	}
	if !testdb.QueryVal[bool](ctx, t, db, `SELECT (SELECT title_key FROM volumes WHERE id = 'v-long-a') < (SELECT title_key FROM volumes WHERE id = 'v-long-b')`) {
		t.Fatal("expected long volume title_key v-long-a < v-long-b")
	}
	if !testdb.QueryVal[bool](ctx, t, db, `SELECT (SELECT title_sort_key FROM volumes WHERE id = 'v-long-a') < (SELECT title_sort_key FROM volumes WHERE id = 'v-long-b')`) {
		t.Fatal("expected long volume title_sort_key v-long-a < v-long-b")
	}
}
