package container_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"reflect"
	"testing"

	"github.com/inexcession/tobiten/internal/container"
	"github.com/inexcession/tobiten/internal/container/rar"
	"github.com/inexcession/tobiten/internal/container/sevenzip"
)

// Compile-time check that both backends satisfy the shared SequentialVisitor contract.
var (
	_ container.SequentialVisitor = rar.VisitSolid
	_ container.SequentialVisitor = sevenzip.VisitSolid
)

func TestFormatRegistrySolidPairValidation(t *testing.T) {
	noopSniff := func([]byte) bool { return false }
	noopOpen := func(io.ReaderAt, int64) (container.ContainerReader, error) { return nil, container.ErrUnknownFormat }
	noopList := func(context.Context, io.ReaderAt, int64) ([]container.Entry, error) { return nil, nil }
	noopVisit := func(context.Context, io.ReaderAt, int64, int64, container.MemberVisitor) error { return nil }

	for _, tc := range []struct {
		name    string
		format  container.Format
		wantErr bool
	}{
		{"neither", container.Format{Name: "a", Sniff: noopSniff, Open: noopOpen}, false},
		{"both", container.Format{Name: "b", Sniff: noopSniff, Open: noopOpen, ListSolid: noopList, VisitSolid: noopVisit}, false},
		{"list-only", container.Format{Name: "c", Sniff: noopSniff, Open: noopOpen, ListSolid: noopList}, true},
		{"visit-only", container.Format{Name: "d", Sniff: noopSniff, Open: noopOpen, VisitSolid: noopVisit}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reg := container.NewFormatRegistry()
			err := reg.Register(tc.format)
			if tc.wantErr && err == nil {
				t.Fatalf("Register(%s) = nil, want error", tc.name)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("Register(%s) = %v, want nil", tc.name, err)
			}
		})
	}

	for _, f := range []container.Format{rar.Format(), sevenzip.Format()} {
		if f.ListSolid == nil || f.VisitSolid == nil {
			t.Fatalf("format %q missing ListSolid/VisitSolid pair", f.Name)
		}
	}
}

func TestListSolidMatchesVisitSolidOrdinals(t *testing.T) {
	for _, tc := range []struct {
		name string
		f    container.Format
		file string
	}{
		{"cbr-solid", rar.Format(), "rar/testdata/solid-control.cbr"},
		{"cbr-solid-dups", rar.Format(), "rar/testdata/solid-duplicates.cbr"},
		{"cbr-empty-only", rar.Format(), "rar/testdata/empty-only.cbr"},
		{"cb7-solid-deflate", sevenzip.Format(), "sevenzip/testdata/solid-deflate.cb7"},
		{"cb7-solid-dups", sevenzip.Format(), "sevenzip/testdata/solid-dups.cb7"},
		{"cb7-solid-zstd", sevenzip.Format(), "sevenzip/testdata/solid-zstd.cb7"},
		{"cb7-empty-only", sevenzip.Format(), "sevenzip/testdata/empty-only.cb7"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := loadFixture(t, tc.file)
			listed, err := tc.f.ListSolid(context.Background(), bytes.NewReader(data), int64(len(data)))
			if err != nil {
				t.Fatalf("ListSolid: %v", err)
			}
			var total int64
			for _, e := range listed {
				total += e.Size
			}
			var visited []container.Entry
			err = tc.f.VisitSolid(context.Background(), bytes.NewReader(data), int64(len(data)), total, func(e container.Entry, r io.Reader) error {
				visited = append(visited, e)
				_, err := io.Copy(io.Discard, r)
				return err
			})
			if err != nil {
				t.Fatalf("VisitSolid: %v", err)
			}
			if !reflect.DeepEqual(listed, visited) {
				t.Fatalf("ListSolid entries =\n%+v\nwant VisitSolid entries\n%+v", listed, visited)
			}
		})
	}
}

type solidBackend struct {
	name      string
	visit     container.SequentialVisitor
	solidFile string
	emptyFile string
	dupFile   string
	wantSolid []visitedMember
	wantDup   []visitedMember
}

type visitedMember struct {
	index int
	name  string
	isDir bool
	data  string
}

func solidBackends() []solidBackend {
	return []solidBackend{
		{
			name:      "cbr",
			visit:     rar.VisitSolid,
			solidFile: "rar/testdata/solid-control.cbr",
			emptyFile: "rar/testdata/empty-only.cbr",
			dupFile:   "rar/testdata/solid-duplicates.cbr",
			wantSolid: []visitedMember{
				{index: 0, name: ".hidden/skip.txt", data: "hidden-hidden-hidden-hidden-hidden-hidden-hidden"},
				{index: 1, name: "empty"},
				{index: 2, name: "1.png", data: "page1-page1-page1-page1-page1-page1-page1-page1"},
				{index: 3, name: "notes.txt", data: "notes-notes-notes-notes-notes-notes-notes-notes"},
				{index: 4, name: "2.png", data: "page2-page2-page2-page2-page2-page2-page2-page2"},
				{index: 5, name: ".hidden", isDir: true},
				{index: 6, name: "empty-dir", isDir: true},
			},
			wantDup: []visitedMember{
				{index: 0, name: "a.png", data: "first-duplicate-payload-first-duplicate-payload-first-duplicate"},
				{index: 1, name: "a.png", data: "second-duplicate-payload-second-duplicate-payload-second-dup"},
			},
		},
		{
			name:      "cb7",
			visit:     sevenzip.VisitSolid,
			solidFile: "sevenzip/testdata/solid-deflate.cb7",
			emptyFile: "sevenzip/testdata/empty-only.cb7",
			dupFile:   "sevenzip/testdata/solid-dups.cb7",
			wantSolid: []visitedMember{
				{index: 0, name: "1.png", data: "page"},
				{index: 1, name: "notes.txt", data: "non-page"},
			},
			wantDup: []visitedMember{
				{index: 0, name: ".hidden/", isDir: true},
				{index: 1, name: "empty-dir/", isDir: true},
				{index: 2, name: "empty"},
				{index: 3, name: ".hidden/skip.png", data: "hidden-data"},
				{index: 4, name: "ComicInfo.xml", data: "<comic>solid</comic>"},
				{index: 5, name: "dup.png", data: "first-dup-body"},
				{index: 6, name: "dup.png", data: "second-dup-body!"},
				{index: 7, name: "notes.txt", data: "solid-notes"},
			},
		},
	}
}

func totalPayloadBytes(members []visitedMember) int64 {
	var total int64
	for _, m := range members {
		total += int64(len(m.data))
	}
	return total
}

func loadFixture(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func collectVisited(ctx context.Context, visit container.SequentialVisitor, data []byte, maxBytes int64) ([]visitedMember, error) {
	var got []visitedMember
	err := visit(ctx, bytes.NewReader(data), int64(len(data)), maxBytes, func(e container.Entry, r io.Reader) error {
		b, readErr := io.ReadAll(r)
		if readErr != nil {
			return readErr
		}
		got = append(got, visitedMember{
			index: e.Index,
			name:  string(e.NameBytes),
			isDir: e.IsDir,
			data:  string(b),
		})
		return nil
	})
	return got, err
}

func TestSolidConformanceByteExactAndDuplicates(t *testing.T) {
	for _, b := range solidBackends() {
		t.Run(b.name, func(t *testing.T) {
			solid := loadFixture(t, b.solidFile)
			total := totalPayloadBytes(b.wantSolid)
			got, err := collectVisited(context.Background(), b.visit, solid, total)
			if err != nil {
				t.Fatalf("VisitSolid(solid, exact budget) = %v", err)
			}
			if !reflect.DeepEqual(got, b.wantSolid) {
				t.Fatalf("solid members =\n%+v\nwant\n%+v", got, b.wantSolid)
			}

			dups := loadFixture(t, b.dupFile)
			gotDups, err := collectVisited(context.Background(), b.visit, dups, totalPayloadBytes(b.wantDup))
			if err != nil {
				t.Fatalf("VisitSolid(dups) = %v", err)
			}
			if !reflect.DeepEqual(gotDups, b.wantDup) {
				t.Fatalf("duplicate members =\n%+v\nwant\n%+v", gotDups, b.wantDup)
			}
		})
	}
}

func TestSolidConformanceLimitsAndEmptyBudget(t *testing.T) {
	for _, b := range solidBackends() {
		t.Run(b.name, func(t *testing.T) {
			solid := loadFixture(t, b.solidFile)
			total := totalPayloadBytes(b.wantSolid)

			for _, tc := range []struct {
				name     string
				data     []byte
				maxBytes int64
				wantErr  error
			}{
				{"one-short", solid, total - 1, container.ErrExtractionLimit},
				{"zero-on-non-empty", solid, 0, container.ErrExtractionLimit},
				{"negative-limit", solid, -1, container.ErrExtractionLimit},
				{"zero-on-empty-only", loadFixture(t, b.emptyFile), 0, nil},
			} {
				t.Run(tc.name, func(t *testing.T) {
					called := false
					err := b.visit(context.Background(), bytes.NewReader(tc.data), int64(len(tc.data)), tc.maxBytes, func(_ container.Entry, _ io.Reader) error {
						called = true
						return nil
					})
					if tc.wantErr != nil {
						if !errors.Is(err, tc.wantErr) {
							t.Fatalf("err = %v, want %v", err, tc.wantErr)
						}
						if called {
							t.Fatal("visitor invoked despite preflight failure")
						}
						return
					}
					if err != nil {
						t.Fatalf("unexpected err = %v", err)
					}
					if !called {
						t.Fatal("expected empty-only archive members to be visited")
					}
				})
			}
		})
	}
}

func TestSolidConformanceCancellationAndErrors(t *testing.T) {
	for _, b := range solidBackends() {
		t.Run(b.name, func(t *testing.T) {
			solid := loadFixture(t, b.solidFile)
			total := totalPayloadBytes(b.wantSolid)

			t.Run("pre-canceled", func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				err := b.visit(ctx, bytes.NewReader(solid), int64(len(solid)), total, func(container.Entry, io.Reader) error {
					t.Fatal("visitor called on canceled context")
					return nil
				})
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("err = %v, want context.Canceled", err)
				}
			})

			t.Run("callback-error-identity", func(t *testing.T) {
				sentinel := errors.New("writer aborted")
				calls := 0
				err := b.visit(context.Background(), bytes.NewReader(solid), int64(len(solid)), total, func(container.Entry, io.Reader) error {
					calls++
					return sentinel
				})
				if !errors.Is(err, sentinel) {
					t.Fatalf("err = %v, want %v", err, sentinel)
				}
				if calls != 1 {
					t.Fatalf("callback called %d times, want 1", calls)
				}
			})

			t.Run("truncated-tail", func(t *testing.T) {
				truncated := solid[:len(solid)-1]
				_, err := collectVisited(context.Background(), b.visit, truncated, total)
				if !errors.Is(err, container.ErrCorrupt) {
					t.Fatalf("err = %v, want ErrCorrupt", err)
				}
			})

			t.Run("retained-reader-invalidated", func(t *testing.T) {
				var retained io.Reader
				err := b.visit(context.Background(), bytes.NewReader(solid), int64(len(solid)), total, func(e container.Entry, r io.Reader) error {
					if retained == nil && !e.IsDir && e.Size > 0 {
						retained = r
					}
					_, _ = io.Copy(io.Discard, r)
					return nil
				})
				if err != nil {
					t.Fatalf("VisitSolid = %v", err)
				}
				if retained == nil {
					t.Fatal("no positive payload captured")
				}
				buf := make([]byte, 1)
				if n, err := retained.Read(buf); err == nil || n != 0 {
					t.Fatalf("retained.Read = (%d, %v), want (0, non-nil error)", n, err)
				}
			})

			t.Run("invalid-args", func(t *testing.T) {
				noop := func(container.Entry, io.Reader) error { return nil }
				if err := b.visit(nil, bytes.NewReader(solid), int64(len(solid)), total, noop); err == nil {
					t.Error("expected error for nil context")
				}
				if err := b.visit(context.Background(), nil, int64(len(solid)), total, noop); !errors.Is(err, container.ErrCorrupt) {
					t.Errorf("nil source err = %v, want ErrCorrupt", err)
				}
				if err := b.visit(context.Background(), bytes.NewReader(solid), -1, total, noop); !errors.Is(err, container.ErrCorrupt) {
					t.Errorf("negative size err = %v, want ErrCorrupt", err)
				}
				if err := b.visit(context.Background(), bytes.NewReader(solid), int64(len(solid)), total, nil); err == nil {
					t.Error("expected error for nil visitor")
				}
			})
		})
	}
}
