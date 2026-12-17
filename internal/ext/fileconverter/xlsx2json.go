package fileconverter

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"

	"github.com/goto/optimus-any2any/internal/ext/model"
	"github.com/pkg/errors"
	"github.com/xuri/excelize/v2"
)

// XLSX2JSON converts one sheet of an xlsx file into JSON lines.
// sheet "" selects the first sheet. The first row after skipRows is the header;
// blank header cells are named by their column letter and the header is as wide
// as the widest row. Cell values are read raw
// (no number formatting) and merged cells are filled with their top-left value.
func XLSX2JSON(l *slog.Logger, src io.Reader, sheet string, skipRows int) (*os.File, error) {
	f, err := excelize.OpenReader(src)
	if err != nil {
		l.Error(fmt.Sprintf("failed to open xlsx: %v", err))
		return nil, errors.WithStack(err)
	}
	defer f.Close()

	if sheet == "" {
		sheet = f.GetSheetName(0)
	}
	opts := excelize.Options{RawCellValue: true}
	rows, err := f.GetRows(sheet, opts)
	if err != nil {
		l.Error(fmt.Sprintf("failed to read sheet %q: %v", sheet, err))
		return nil, errors.WithStack(err)
	}

	// fill merged cells: GetRows leaves everything but the top-left cell empty
	merged, err := f.GetMergeCells(sheet)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	for _, m := range merged {
		x1, y1, _ := excelize.CellNameToCoordinates(m.GetStartAxis())
		x2, y2, _ := excelize.CellNameToCoordinates(m.GetEndAxis())
		for y := y1; y <= y2; y++ {
			for len(rows) < y {
				rows = append(rows, nil)
			}
			for x := x1; x <= x2; x++ {
				for len(rows[y-1]) < x {
					rows[y-1] = append(rows[y-1], "")
				}
				rows[y-1][x-1] = m.GetCellValue()
			}
		}
	}

	dst, err := os.CreateTemp(os.TempDir(), "json-*")
	if err != nil {
		return nil, errors.WithStack(err)
	}
	l.Debug(fmt.Sprintf("converting xlsx to json to tmp file: %s", dst.Name()))

	if skipRows < len(rows) {
		rows = rows[skipRows:]
	} else {
		rows = nil
	}
	if len(rows) > 0 {
		// GetRows trims trailing blanks, so size the header to the widest row
		width := 0
		for _, row := range rows {
			width = max(width, len(row))
		}
		headers := make([]string, width)
		for i := range headers {
			h := ""
			if i < len(rows[0]) {
				h = rows[0][i]
			}
			headers[i] = h
			if h == "" {
				headers[i], _ = excelize.ColumnNumberToName(i + 1)
			}
		}
		for _, row := range rows[1:] {
			rec := model.NewRecord()
			for i, h := range headers {
				v := ""
				if i < len(row) {
					v = row[i]
				}
				rec.Set(h, v)
			}
			raw, err := json.Marshal(rec)
			if err != nil {
				l.Error(fmt.Sprintf("failed to marshal json: %v", err))
				continue
			}
			if _, err := dst.Write(append(raw, '\n')); err != nil {
				return nil, errors.WithStack(err)
			}
		}
	}
	dst.Sync()
	if _, err := dst.Seek(0, io.SeekStart); err != nil {
		return nil, errors.WithStack(err)
	}
	return dst, nil
}
