package fileconverter_test

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"testing"

	"github.com/goto/optimus-any2any/internal/ext/fileconverter"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/xuri/excelize/v2"
)

func readLines(t *testing.T, r io.Reader) []map[string]string {
	t.Helper()
	var out []map[string]string
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		m := map[string]string{}
		require.NoError(t, json.Unmarshal(sc.Bytes(), &m))
		out = append(out, m)
	}
	return out
}

func TestXLSX2JSON(t *testing.T) {
	// report-style sheet: title row, header on row 2, vertically merged first column, ragged rows
	f := excelize.NewFile()
	sh := "Report"
	f.SetSheetName("Sheet1", sh)
	f.SetCellValue(sh, "A1", "title row")
	for i, h := range []string{"Tenor", "Month", "", "mob0"} {
		c, _ := excelize.CoordinatesToCellName(i+1, 2)
		f.SetCellValue(sh, c, h)
	}
	f.SetCellValue(sh, "A3", "90days")
	f.SetCellValue(sh, "B3", "2025-03")
	f.SetCellValue(sh, "C3", 4303.7)
	f.SetCellValue(sh, "D3", 0.5)
	f.SetCellValue(sh, "B4", "2025-04") // ragged: no C/D
	require.NoError(t, f.MergeCell(sh, "A3", "A4"))
	f.NewSheet("Other")
	f.SetCellValue("Other", "A1", "x")
	f.SetCellValue("Other", "A2", "y")
	var buf bytes.Buffer
	require.NoError(t, f.Write(&buf))
	l := slog.New(slog.NewTextHandler(io.Discard, nil))

	t.Run("named sheet, skip rows, merged fill, blank header, ragged row", func(t *testing.T) {
		dst, err := fileconverter.XLSX2JSON(l, bytes.NewReader(buf.Bytes()), sh, 1)
		require.NoError(t, err)
		got := readLines(t, dst)
		assert.Equal(t, []map[string]string{
			{"Tenor": "90days", "Month": "2025-03", "C": "4303.7", "mob0": "0.5"},
			{"Tenor": "90days", "Month": "2025-04", "C": "", "mob0": ""},
		}, got)
	})
	t.Run("header row narrower than data rows keeps data columns", func(t *testing.T) {
		g := excelize.NewFile()
		g.SetCellValue("Sheet1", "A1", "only")
		g.SetCellValue("Sheet1", "A2", "x")
		g.SetCellValue("Sheet1", "C2", "z")
		var b bytes.Buffer
		require.NoError(t, g.Write(&b))
		dst, err := fileconverter.XLSX2JSON(l, bytes.NewReader(b.Bytes()), "", 0)
		require.NoError(t, err)
		assert.Equal(t, []map[string]string{{"only": "x", "B": "", "C": "z"}}, readLines(t, dst))
	})
	t.Run("default is first sheet", func(t *testing.T) {
		dst, err := fileconverter.XLSX2JSON(l, bytes.NewReader(buf.Bytes()), "", 1)
		require.NoError(t, err)
		assert.Len(t, readLines(t, dst), 2)
	})
	t.Run("unknown sheet errors", func(t *testing.T) {
		_, err := fileconverter.XLSX2JSON(l, bytes.NewReader(buf.Bytes()), "nope", 0)
		assert.Error(t, err)
	})
	t.Run("not an xlsx errors", func(t *testing.T) {
		_, err := fileconverter.XLSX2JSON(l, bytes.NewReader([]byte("a,b\n1,2\n")), "", 0)
		assert.Error(t, err)
	})
	t.Run("skip beyond end yields no records", func(t *testing.T) {
		dst, err := fileconverter.XLSX2JSON(l, bytes.NewReader(buf.Bytes()), sh, 50)
		require.NoError(t, err)
		assert.Empty(t, readLines(t, dst))
	})
}
