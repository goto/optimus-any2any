package gmail

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"io"
	"path/filepath"

	"github.com/goto/optimus-any2any/internal/component/common"
	"github.com/goto/optimus-any2any/internal/ext/fileconverter"
	"github.com/goto/optimus-any2any/internal/ext/helper"
	xio "github.com/goto/optimus-any2any/internal/ext/io"
	"github.com/goto/optimus-any2any/pkg/flow"
	"github.com/pkg/errors"
	"google.golang.org/api/gmail/v1"
)

// GmailSource is a source that reads data from Gmail.
type GmailSource struct {
	common.Source
	service *gmail.Service

	filterRules string

	filenameColumn string
	csvDelimiter   rune
	xlsxSheet      string
	xlsxSkipRows   int
}

var _ flow.Source = (*GmailSource)(nil)

func NewSource(commonSource common.Source,
	tokenJSON string,
	filterRules, filenameColumn string,
	csvDelimiter rune,
	xlsxSheet string, xlsxSkipRows int,
	opts ...common.Option) (*GmailSource, error) {

	// create gmail service
	srv, err := NewServiceFromToken(commonSource.Context(), []byte(tokenJSON))
	if err != nil {
		return nil, errors.WithStack(err)
	}

	// create source
	gs := &GmailSource{
		Source:         commonSource,
		service:        srv,
		filterRules:    filterRules,
		filenameColumn: filenameColumn,
		csvDelimiter:   csvDelimiter,
		xlsxSheet:      xlsxSheet,
		xlsxSkipRows:   xlsxSkipRows,
	}

	// add clean func
	commonSource.AddCleanFunc(func() error {
		gs.Logger().Debug("close gmail service")
		return nil
	})
	commonSource.RegisterProcess(gs.process)

	return gs, nil
}

// process reads data from Gmail.
func (gs *GmailSource) process() error {
	var resp *gmail.ListMessagesResponse
	var err error
	user := "me"

	// get messages
	err = gs.DryRunable(func() error {
		resp, err = gs.service.Users.Messages.List(user).Q(gs.filterRules).Do()
		if err != nil {
			gs.Logger().Error(fmt.Sprintf("failed to list messages %s", err.Error()))
			return errors.WithStack(err)
		}
		return nil
	}, func() error {
		// if dry run, create empty response
		resp = &gmail.ListMessagesResponse{}
		return nil
	})
	if err != nil {
		return errors.WithStack(err)
	}

	// check if there are any messages
	if len(resp.Messages) == 0 {
		gs.Logger().Info("no messages found")
		return nil
	}

	// process messages
	for _, m := range resp.Messages {
		msg, err := gs.service.Users.Messages.Get(user, m.Id).Do()
		if err != nil {
			gs.Logger().Error(fmt.Sprintf("failed to get message %s", err.Error()))
			return errors.WithStack(err)
		}
		gs.Logger().Info(fmt.Sprintf("fetched message %s", msg.Id))

		// extract data
		for _, p := range msg.Payload.Parts {
			if p.Filename == "" {
				gs.Logger().Debug("no attachment found")
				continue
			}
			// get attachment
			gs.Logger().Info(fmt.Sprintf("found attachment %s", p.Filename))
			attachment, err := gs.service.Users.Messages.Attachments.Get(user, msg.Id, p.Body.AttachmentId).Do()
			if err != nil {
				gs.Logger().Error(fmt.Sprintf("failed to get attachment %s", err.Error()))
				return errors.WithStack(err)
			}
			// decode attachment
			data, err := base64.URLEncoding.DecodeString(attachment.Data)
			if err != nil {
				gs.Logger().Error(fmt.Sprintf("failed to decode attachment %s", err.Error()))
				return errors.WithStack(err)
			}

			// convert to json
			// TODO: refactor this
			var r io.ReadSeeker = xio.NewNormalizeLineEndingReader(bytes.NewReader(data))
			switch filepath.Ext(p.Filename) {
			case ".json":
				// skip
				gs.Logger().Debug(fmt.Sprintf("file format is json: %s", p.Filename))
			case ".csv":
				dst, err := fileconverter.CSV2JSON(gs.Logger(), r, false, 0, gs.csvDelimiter)
				if err != nil {
					gs.Logger().Error(fmt.Sprintf("failed to convert csv to json: %s", err.Error()))
					return errors.WithStack(err)
				}
				r = dst
			case ".tsv":
				dst, err := fileconverter.CSV2JSON(gs.Logger(), r, false, 0, rune('\t'))
				if err != nil {
					gs.Logger().Error(fmt.Sprintf("failed to convert tsv to json: %s", err.Error()))
					return errors.WithStack(err)
				}
				r = dst
			case ".xlsx":
				dst, err := fileconverter.XLSX2JSON(gs.Logger(), bytes.NewReader(data), gs.xlsxSheet, gs.xlsxSkipRows)
				if err != nil {
					gs.Logger().Error(fmt.Sprintf("failed to convert xlsx to json: %s", err.Error()))
					return errors.WithStack(err)
				}
				r = dst
			default:
				gs.Logger().Warn(fmt.Sprintf("unsupported file format: %s, use default (json)", filepath.Ext(p.Filename)))
				// skip
			}

			// send records
			recordReader := helper.NewRecordReader(gs.Logger(), r)
			for record, err := range recordReader.ReadRecord() {
				if err != nil {
					gs.Logger().Error(fmt.Sprintf("failed to read record %s", err.Error()))
					return errors.WithStack(err)
				}
				// add metadata filename
				record.Set(gs.filenameColumn, p.Filename)
				// send to channel
				gs.SendRecord(record)
			}
		}
	}
	return nil
}
