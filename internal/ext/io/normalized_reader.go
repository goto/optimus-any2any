package io

import (
	"io"

	"github.com/pkg/errors"
)

type NormalizeLineEndingReader struct {
	io.Reader
}

func NewNormalizeLineEndingReader(r io.Reader) *NormalizeLineEndingReader {
	return &NormalizeLineEndingReader{Reader: r}
}

func (n *NormalizeLineEndingReader) Read(p []byte) (int, error) {
	nRead, err := n.Reader.Read(p)
	for i := 0; i < nRead; i++ {
		if p[i] == '\r' {
			p[i] = '\n'
		}
	}
	if err != nil {
		if errors.Is(err, io.EOF) {
			return nRead, io.EOF
		}
		return nRead, errors.WithStack(err)
	}
	return nRead, nil
}

func (n *NormalizeLineEndingReader) Seek(offset int64, whence int) (int64, error) {
	if seeker, ok := n.Reader.(io.Seeker); ok {
		return seeker.Seek(offset, whence)
	}
	return 0, nil
}
