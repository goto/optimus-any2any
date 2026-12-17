package io_test

import (
	"encoding/csv"
	"io"
	"strings"
	"testing"

	xio "github.com/goto/optimus-any2any/internal/ext/io"
)

// The reader must end with a bare io.EOF: bufio and encoding/csv compare with ==.
func TestNormalizeLineEndingReader_CSVParses(t *testing.T) {
	cases := map[string]string{
		"small, LF":  "a,b\n1,2\n",
		"CRLF":       "a,b\r\n1,2\r\n",
		"CR only":    "a,b\r1,2\r",
		"no trailer": "a,b\n1,2",
		"large":      "a,b\n" + strings.Repeat("1,2\n", 10000),
	}
	for name, in := range cases {
		t.Run(name, func(t *testing.T) {
			r := csv.NewReader(xio.NewNormalizeLineEndingReader(strings.NewReader(in)))
			rows := 0
			for {
				_, err := r.Read()
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatalf("csv read failed: %v", err)
				}
				rows++
			}
			if want := strings.Count(strings.ReplaceAll(strings.ReplaceAll(in, "\r\n", "\n"), "\r", "\n"), "\n"); name != "no trailer" && rows != want {
				t.Fatalf("rows = %d, want %d", rows, want)
			}
		})
	}
}
