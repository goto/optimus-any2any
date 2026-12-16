package fileconverter_test

import (
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"

	"github.com/goto/optimus-any2any/internal/ext/fileconverter"
	"github.com/goto/optimus-any2any/internal/ext/helper"
	xio "github.com/goto/optimus-any2any/internal/ext/io"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type ossLikeReadSeeker struct {
	data []byte
	pos  int
}

func (r *ossLikeReadSeeker) Read(p []byte) (int, error) {
	if r.pos >= len(r.data) {
		return 0, io.EOF
	}
	n := copy(p, r.data[r.pos:])
	r.pos += n
	if r.pos >= len(r.data) {
		return n, io.EOF
	}
	return n, nil
}

func (r *ossLikeReadSeeker) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
		r.pos = int(offset)
	case io.SeekCurrent:
		r.pos += int(offset)
	case io.SeekEnd:
		r.pos = len(r.data) + int(offset)
	}
	return int64(r.pos), nil
}

func TestCSV2JSONWithNormalizeLineEndingReader(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	tests := []struct {
		name      string
		content   string
		delimiter rune
		skipRows  int
		expected  []map[string]any
	}{
		{
			name:      "TSV with LF and trailing newline",
			content:   "id\tname\n1\talice\n2\tbob\n",
			delimiter: '\t',
			expected: []map[string]any{
				{"id": "1", "name": "alice"},
				{"id": "2", "name": "bob"},
			},
		},
		{
			name:      "TSV with CRLF and no trailing newline",
			content:   "id\tname\r\n1\talice\r\n2\tbob",
			delimiter: '\t',
			expected: []map[string]any{
				{"id": "1", "name": "alice"},
				{"id": "2", "name": "bob"},
			},
		},
		{
			name:      "CSV with bare CR line endings",
			content:   "id,name\r1,alice\r2,bob\r",
			delimiter: ',',
			expected: []map[string]any{
				{"id": "1", "name": "alice"},
				{"id": "2", "name": "bob"},
			},
		},
		{
			name:      "TSV with skipRows",
			content:   "metadata_line\nid\tname\n1\talice\n",
			delimiter: '\t',
			skipRows:  1,
			expected: []map[string]any{
				{"id": "1", "name": "alice"},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name+" (strings.Reader)", func(t *testing.T) {
			r := xio.NewNormalizeLineEndingReader(strings.NewReader(tc.content))
			dst, err := fileconverter.CSV2JSON(logger, r, false, tc.skipRows, tc.delimiter)
			require.NoError(t, err)
			defer func() {
				dst.Close()
				os.Remove(dst.Name())
			}()

			var got []map[string]any
			for rec, err := range helper.NewRecordReader(logger, dst).ReadRecord() {
				require.NoError(t, err)
				m := make(map[string]any)
				for k, v := range rec.AllFromFront() {
					m[k] = v
				}
				got = append(got, m)
			}
			assert.Equal(t, tc.expected, got)
		})

		t.Run(tc.name+" (oss.ReadOnlyFile-style EOF with data)", func(t *testing.T) {
			r := xio.NewNormalizeLineEndingReader(&ossLikeReadSeeker{data: []byte(tc.content)})
			dst, err := fileconverter.CSV2JSON(logger, r, false, tc.skipRows, tc.delimiter)
			require.NoError(t, err)
			defer func() {
				dst.Close()
				os.Remove(dst.Name())
			}()

			var got []map[string]any
			for rec, err := range helper.NewRecordReader(logger, dst).ReadRecord() {
				require.NoError(t, err)
				m := make(map[string]any)
				for k, v := range rec.AllFromFront() {
					m[k] = v
				}
				got = append(got, m)
			}
			assert.Equal(t, tc.expected, got)
		})
	}
}

func readConvertedRecords(t *testing.T, logger *slog.Logger, r io.ReadSeeker, skipRows int, delimiter rune, opts ...fileconverter.CSV2JSONOption) []map[string]any {
	t.Helper()
	dst, err := fileconverter.CSV2JSON(logger, r, false, skipRows, delimiter, opts...)
	require.NoError(t, err)
	defer func() {
		dst.Close()
		os.Remove(dst.Name())
	}()

	var got []map[string]any
	for rec, err := range helper.NewRecordReader(logger, dst).ReadRecord() {
		require.NoError(t, err)
		m := make(map[string]any)
		for k, v := range rec.AllFromFront() {
			m[k] = v
		}
		got = append(got, m)
	}
	return got
}

func TestCSV2JSONWithLazyQuotes(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	t.Run("TSV with bare quote fails when LazyQuotes is false", func(t *testing.T) {
		content := "id\tname\n1\tacme/product-item \"XL\n2\tbob\n"
		r := xio.NewNormalizeLineEndingReader(strings.NewReader(content))
		dst, err := fileconverter.CSV2JSON(logger, r, false, 0, '\t', fileconverter.WithCSVLazyQuotes(false))
		require.Error(t, err)
		assert.Nil(t, dst)
	})

	t.Run("TSV with bare quote succeeds when LazyQuotes is true", func(t *testing.T) {
		content := "id\tname\n1\tacme/product-item \"XL\n2\tbob\n"
		r := xio.NewNormalizeLineEndingReader(&ossLikeReadSeeker{data: []byte(content)})
		got := readConvertedRecords(t, logger, r, 0, '\t', fileconverter.WithCSVLazyQuotes(true))
		assert.Equal(t, []map[string]any{
			{"id": "1", "name": `acme/product-item "XL`},
			{"id": "2", "name": "bob"},
		}, got)
	})

	t.Run("CSV with bare quote succeeds when LazyQuotes is true", func(t *testing.T) {
		content := "id,name\n1,item \"A\n2,item B\n"
		r := xio.NewNormalizeLineEndingReader(strings.NewReader(content))
		got := readConvertedRecords(t, logger, r, 0, ',', fileconverter.WithCSVLazyQuotes(true))
		assert.Equal(t, []map[string]any{
			{"id": "1", "name": `item "A`},
			{"id": "2", "name": "item B"},
		}, got)
	})

	t.Run("TSV with surrounding quotes and inner bare quote succeeds when LazyQuotes is true", func(t *testing.T) {
		content := "id\tname\n1\t\"acme/product \"XL\"\n2\t\"bob\tsmith\"\n"
		r := xio.NewNormalizeLineEndingReader(strings.NewReader(content))
		got := readConvertedRecords(t, logger, r, 0, '\t', fileconverter.WithCSVLazyQuotes(true))
		assert.Equal(t, []map[string]any{
			{"id": "1", "name": `acme/product "XL`},
			{"id": "2", "name": "bob\tsmith"},
		}, got)
	})
}
