package scanner

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func loadScannerPDFFixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "..", "container", "pdf", "testdata", name))
	if err != nil {
		t.Fatalf("read pdf fixture %s: %v", name, err)
	}
	return data
}

func buildScannerSyntheticPDF(pageCount int, marker string) []byte {
	objs := make([]string, 0, 2+pageCount+1)
	kids := make([]string, pageCount)
	for i := range pageCount {
		kids[i] = fmt.Sprintf("%d 0 R", i+3)
	}
	objs = append(objs,
		"<< /Type /Catalog /Pages 2 0 R >>",
		fmt.Sprintf("<< /Type /Pages /Kids [%s] /Count %d >>", strings.Join(kids, " "), pageCount),
	)
	for range pageCount {
		objs = append(objs, "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 120 160] /Resources << >> >>")
	}
	// Optional unreferenced info/comment object to produce distinct file content/digests.
	if marker != "" {
		objs = append(objs, fmt.Sprintf("<< /Title (%s) >>", marker))
	}

	var b bytes.Buffer
	b.WriteString("%PDF-1.4\n")
	offsets := make([]int, 1, len(objs)+1)
	for i, obj := range objs {
		offsets = append(offsets, b.Len())
		fmt.Fprintf(&b, "%d 0 obj\n%s\nendobj\n", i+1, obj)
	}
	startXref := b.Len()
	fmt.Fprintf(&b, "xref\n0 %d\n0000000000 65535 f \n", len(offsets))
	for _, off := range offsets[1:] {
		fmt.Fprintf(&b, "%010d 00000 n \n", off)
	}
	fmt.Fprintf(&b, "trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n", len(offsets), startXref)
	return b.Bytes()
}
