package backup

import (
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/superfly/ltx"
)

// LTXInfo is the header metadata of an LTX file. Files are written with
// HeaderFlagNoChecksum, so no database checksums are recorded.
type LTXInfo struct {
	PageSize, Commit uint32
	MinTXID, MaxTXID uint64
	Timestamp        time.Time
	WALOffset        int64
	WALSize          int64
	WALSalt1         uint32
	WALSalt2         uint32
	// PostApplyChecksum is the trailer's checksum of the database after
	// the file is applied; zero when the file tracks none. Only ApplyLTX
	// sets it.
	PostApplyChecksum ltx.Checksum
}

func infoFromHeader(h ltx.Header) LTXInfo {
	return LTXInfo{
		PageSize:  h.PageSize,
		Commit:    h.Commit,
		MinTXID:   uint64(h.MinTXID),
		MaxTXID:   uint64(h.MaxTXID),
		Timestamp: time.UnixMilli(h.Timestamp).UTC(),
		WALOffset: h.WALOffset,
		WALSize:   h.WALSize,
		WALSalt1:  h.WALSalt1,
		WALSalt2:  h.WALSalt2,
	}
}

// EncodeLTX writes an LTX file. pages must yield pages in ascending order;
// the SQLite lock page is skipped.
func EncodeLTX(w io.Writer, info LTXInfo, pages func(yield func(pgno uint32, data []byte) error) error) error {
	enc, err := ltx.NewEncoder(w)
	if err != nil {
		return err
	}
	err = enc.EncodeHeader(ltx.Header{
		Version:   ltx.Version,
		Flags:     ltx.HeaderFlagNoChecksum,
		PageSize:  info.PageSize,
		Commit:    info.Commit,
		MinTXID:   ltx.TXID(info.MinTXID),
		MaxTXID:   ltx.TXID(info.MaxTXID),
		Timestamp: info.Timestamp.UnixMilli(),
		WALOffset: info.WALOffset,
		WALSize:   info.WALSize,
		WALSalt1:  info.WALSalt1,
		WALSalt2:  info.WALSalt2,
	})
	if err != nil {
		return fmt.Errorf("encode ltx header: %w", err)
	}

	lock := ltx.LockPgno(info.PageSize)
	err = pages(func(pgno uint32, data []byte) error {
		if pgno == lock {
			return nil
		}
		return enc.EncodePage(ltx.PageHeader{Pgno: pgno}, data)
	})
	if err != nil {
		return fmt.Errorf("encode ltx pages: %w", err)
	}
	if err := enc.Close(); err != nil {
		return fmt.Errorf("close ltx encoder: %w", err)
	}
	return nil
}

// ApplyLTX writes each page of an LTX file into dst at its offset and
// truncates dst to the file's commit size.
func ApplyLTX(dst *os.File, r io.Reader) (LTXInfo, error) {
	dec := ltx.NewDecoder(r)
	dec.SetRetainPageIndex(false)
	if err := dec.DecodeHeader(); err != nil {
		return LTXInfo{}, fmt.Errorf("decode ltx header: %w", err)
	}
	hdr := dec.Header()
	buf := make([]byte, hdr.PageSize)
	for {
		var ph ltx.PageHeader
		if err := dec.DecodePage(&ph, buf); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return LTXInfo{}, fmt.Errorf("decode ltx page: %w", err)
		}
		if _, err := dst.WriteAt(buf, int64(ph.Pgno-1)*int64(hdr.PageSize)); err != nil {
			return LTXInfo{}, err
		}
	}
	if err := dec.Close(); err != nil {
		return LTXInfo{}, fmt.Errorf("verify ltx: %w", err)
	}
	if err := dst.Truncate(int64(hdr.Commit) * int64(hdr.PageSize)); err != nil {
		return LTXInfo{}, err
	}
	info := infoFromHeader(hdr)
	info.PostApplyChecksum = dec.Trailer().PostApplyChecksum
	return info, nil
}

// ReadLTXInfo decodes only the header of an LTX file.
func ReadLTXInfo(r io.Reader) (LTXInfo, error) {
	hdr, _, err := ltx.DecodeHeader(r)
	if err != nil {
		return LTXInfo{}, fmt.Errorf("decode ltx header: %w", err)
	}
	return infoFromHeader(hdr), nil
}
