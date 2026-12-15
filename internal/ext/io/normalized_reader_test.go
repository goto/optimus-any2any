package io_test

import (
	"bytes"
	stderrors "errors"
	"io"
	"strings"
	"testing"

	xio "github.com/goto/optimus-any2any/internal/ext/io"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// eofWithDataReader simulates readers like oss.ReadOnlyFile / http.Response.Body
// that return (n > 0, io.EOF) on the final Read call.
type eofWithDataReader struct {
	data []byte
	pos  int
}

func (r *eofWithDataReader) Read(p []byte) (int, error) {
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

func (r *eofWithDataReader) Seek(offset int64, whence int) (int64, error) {
	var abs int64
	switch whence {
	case io.SeekStart:
		abs = offset
	case io.SeekCurrent:
		abs = int64(r.pos) + offset
	case io.SeekEnd:
		abs = int64(len(r.data)) + offset
	default:
		return 0, stderrors.New("invalid whence")
	}
	r.pos = int(abs)
	return abs, nil
}

type failingReader struct {
	err error
}

func (r *failingReader) Read(p []byte) (int, error) {
	if len(p) > 0 {
		p[0] = '\r'
		return 1, r.err
	}
	return 0, r.err
}

func TestNormalizeLineEndingReader(t *testing.T) {
	t.Run("normalizes CR and returns exact io.EOF sentinel", func(t *testing.T) {
		r := xio.NewNormalizeLineEndingReader(strings.NewReader("a\rb\r\nc\n"))

		buf := make([]byte, 64)
		n, err := r.Read(buf)
		require.NoError(t, err)
		assert.Equal(t, "a\nb\n\nc\n", string(buf[:n]))

		n, err = r.Read(buf)
		assert.Equal(t, 0, n)
		assert.True(t, err == io.EOF, "expected exact io.EOF sentinel, got %T (%v)", err, err)
	})

	t.Run("preserves final bytes and returns exact io.EOF when underlying reader returns (n, io.EOF)", func(t *testing.T) {
		src := &eofWithDataReader{data: []byte("col1\tcol2\rval1\tval2\r")}
		r := xio.NewNormalizeLineEndingReader(src)

		buf := make([]byte, 64)
		n, err := r.Read(buf)
		assert.True(t, err == io.EOF, "expected exact io.EOF sentinel, got %T (%v)", err, err)
		assert.Equal(t, "col1\tcol2\nval1\tval2\n", string(buf[:n]))
	})

	t.Run("supports Seek and re-reading", func(t *testing.T) {
		r := xio.NewNormalizeLineEndingReader(bytes.NewReader([]byte("x\ry")))

		all, err := io.ReadAll(r)
		require.NoError(t, err)
		assert.Equal(t, "x\ny", string(all))

		pos, err := r.Seek(0, io.SeekStart)
		require.NoError(t, err)
		assert.Equal(t, int64(0), pos)

		all, err = io.ReadAll(r)
		require.NoError(t, err)
		assert.Equal(t, "x\ny", string(all))
	})

	t.Run("wraps non-EOF errors while normalizing read bytes", func(t *testing.T) {
		boom := stderrors.New("network failure")
		r := xio.NewNormalizeLineEndingReader(&failingReader{err: boom})

		buf := make([]byte, 8)
		n, err := r.Read(buf)
		assert.Equal(t, 1, n)
		assert.Equal(t, byte('\n'), buf[0])
		assert.ErrorIs(t, err, boom)
	})
}
