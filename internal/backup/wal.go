package backup

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"sync/atomic"

	"github.com/superfly/ltx"
)

const (
	walHeaderSize      = 32
	walFrameHeaderSize = 24
	walMagicBase       = 0x377f0682
	walVersion         = 3007000
	sqliteHeaderSize   = 100
)

// ErrWALTruncated means the WAL has the same salts as the position being
// resumed from, but is shorter than that position.
var ErrWALTruncated = errors.New("backup: WAL is shorter than the shipped position")

// WALPos identifies a point in a WAL file. Offset is the byte just past the
// last shipped commit frame; the zero value means nothing was shipped from
// this WAL.
type WALPos struct {
	Salt1, Salt2   uint32
	Cksum1, Cksum2 uint32
	Offset         int64
}

// WALBatch holds the pages of the commits read from a WAL.
type WALBatch struct {
	PageSize uint32
	// Reset means the WAL header's salts differ from the position read from,
	// so the batch was read from the first frame. A reset batch with Commit
	// 0 still carries the reset: the caller must not store End and then lose
	// the reset signal.
	Reset bool
	// Frames maps each page in the batch to the WAL offset of the frame
	// holding its latest committed content. ReadPages reads the pages.
	Frames map[uint32]int64
	// Commit is the database size in pages after the last commit in the
	// batch, or 0 when the batch has no commit.
	Commit     uint32
	Start, End WALPos
}

type walHeader struct {
	bigEndian      bool
	pageSize       uint32
	salt1, salt2   uint32
	cksum1, cksum2 uint32
}

// walChecksum is SQLite's cumulative WAL checksum over b (a multiple of 8
// bytes).
func walChecksum(bigEndian bool, b []byte, s0, s1 uint32) (uint32, uint32) {
	order := binary.ByteOrder(binary.LittleEndian)
	if bigEndian {
		order = binary.BigEndian
	}
	for i := 0; i+8 <= len(b); i += 8 {
		s0 += order.Uint32(b[i:]) + s1
		s1 += order.Uint32(b[i+4:]) + s0
	}
	return s0, s1
}

// parseWALHeader returns ok=false when the header is not a valid WAL header.
func parseWALHeader(b []byte) (h walHeader, ok bool) {
	if len(b) < walHeaderSize {
		return h, false
	}
	magic := binary.BigEndian.Uint32(b[0:])
	if magic&^1 != walMagicBase {
		return h, false
	}
	if binary.BigEndian.Uint32(b[4:]) != walVersion {
		return h, false
	}
	h.bigEndian = magic&1 == 1
	ps := binary.BigEndian.Uint32(b[8:])
	if ps == 1 {
		ps = 65536
	}
	if ps < 512 || ps > 65536 || ps&(ps-1) != 0 {
		return h, false
	}
	h.pageSize = ps
	h.salt1 = binary.BigEndian.Uint32(b[16:])
	h.salt2 = binary.BigEndian.Uint32(b[20:])
	h.cksum1 = binary.BigEndian.Uint32(b[24:])
	h.cksum2 = binary.BigEndian.Uint32(b[28:])
	c1, c2 := walChecksum(h.bigEndian, b[:24], 0, 0)
	if c1 != h.cksum1 || c2 != h.cksum2 {
		return h, false
	}
	return h, true
}

func (h walHeader) pos() WALPos {
	return WALPos{Salt1: h.salt1, Salt2: h.salt2, Cksum1: h.cksum1, Cksum2: h.cksum2, Offset: walHeaderSize}
}

// walFrame is a validated frame. page is only valid during the visit call.
type walFrame struct {
	offset int64 // offset of the frame header
	pgno   uint32
	commit uint32
	page   []byte
	cksum1 uint32
	cksum2 uint32
}

// scanFrames reads frames from r, which is positioned at offset off, and
// calls visit for each valid frame until the first invalid or incomplete
// frame, or until a frame would end after limit (when limit > 0).
func scanFrames(r io.Reader, h walHeader, off int64, c1, c2 uint32, limit int64, visit func(walFrame) error) error {
	buf := make([]byte, walFrameHeaderSize+int(h.pageSize))
	for {
		end := off + int64(len(buf))
		if limit > 0 && end > limit {
			return nil
		}
		if _, err := io.ReadFull(r, buf); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return nil
			}
			return err
		}
		pgno := binary.BigEndian.Uint32(buf[0:])
		if pgno == 0 ||
			binary.BigEndian.Uint32(buf[8:]) != h.salt1 ||
			binary.BigEndian.Uint32(buf[12:]) != h.salt2 {
			return nil
		}
		n1, n2 := walChecksum(h.bigEndian, buf[:8], c1, c2)
		n1, n2 = walChecksum(h.bigEndian, buf[walFrameHeaderSize:], n1, n2)
		if n1 != binary.BigEndian.Uint32(buf[16:]) || n2 != binary.BigEndian.Uint32(buf[20:]) {
			return nil
		}
		c1, c2 = n1, n2
		f := walFrame{
			offset: off,
			pgno:   pgno,
			commit: binary.BigEndian.Uint32(buf[4:]),
			page:   buf[walFrameHeaderSize:],
			cksum1: c1,
			cksum2: c2,
		}
		if err := visit(f); err != nil {
			return err
		}
		off = end
	}
}

// walReads counts readWALHeader calls, for tests.
var walReads atomic.Int64

// readWALHeader opens path and returns the file, its size and its header.
// ok=false means there is no usable WAL (missing, empty or invalid header).
func readWALHeader(path string) (f *os.File, size int64, h walHeader, ok bool, err error) {
	walReads.Add(1)
	f, err = os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, 0, h, false, nil
	}
	if err != nil {
		return nil, 0, h, false, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, 0, h, false, err
	}
	var hb [walHeaderSize]byte
	if _, err := io.ReadFull(io.NewSectionReader(f, 0, st.Size()), hb[:]); err != nil {
		f.Close()
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return nil, 0, h, false, nil
		}
		return nil, 0, h, false, err
	}
	h, ok = parseWALHeader(hb[:])
	if !ok {
		f.Close()
		return nil, 0, h, false, nil
	}
	return f, st.Size(), h, true, nil
}

// ReadWAL reads the frames committed after from, up to the last valid commit
// frame. Frames of an unfinished transaction are not included.
func ReadWAL(path string, from WALPos) (WALBatch, error) {
	batch := WALBatch{Frames: map[uint32]int64{}, Start: from, End: from}
	f, size, h, ok, err := readWALHeader(path)
	if err != nil {
		return batch, err
	}
	if !ok {
		return batch, nil
	}
	defer f.Close()
	batch.PageSize = h.pageSize

	sameSalts := from.Salt1 == h.salt1 && from.Salt2 == h.salt2
	var off int64
	var c1, c2 uint32
	switch {
	case from == (WALPos{}):
		batch.Start = h.pos()
		off, c1, c2 = walHeaderSize, h.cksum1, h.cksum2
	case !sameSalts:
		batch.Reset = true
		batch.Start = h.pos()
		off, c1, c2 = walHeaderSize, h.cksum1, h.cksum2
	default:
		if size < from.Offset {
			return batch, ErrWALTruncated
		}
		off, c1, c2 = from.Offset, from.Cksum1, from.Cksum2
	}
	batch.End = batch.Start

	frameSize := int64(walFrameHeaderSize) + int64(h.pageSize)
	if size-off < frameSize {
		return batch, nil
	}
	pending := map[uint32]int64{}
	// maxPg bounds the highest page in batch.Frames, so pruning costs
	// nothing unless a commit shrinks the database.
	var maxPg uint32
	r := bufio.NewReaderSize(io.NewSectionReader(f, off, size-off), int(min(1<<20, size-off)))
	err = scanFrames(r, h, off, c1, c2, 0, func(fr walFrame) error {
		pending[fr.pgno] = fr.offset
		if fr.commit == 0 {
			return nil
		}
		for pg, off := range pending {
			batch.Frames[pg] = off
			maxPg = max(maxPg, pg)
		}
		clear(pending)
		// A commit that shrinks the database leaves pages past its end,
		// from earlier commits or spilled by the same transaction.
		if maxPg > fr.commit {
			for pg := range batch.Frames {
				if pg > fr.commit {
					delete(batch.Frames, pg)
				}
			}
			maxPg = fr.commit
		}
		batch.Commit = fr.commit
		batch.End = WALPos{
			Salt1: h.salt1, Salt2: h.salt2,
			Cksum1: fr.cksum1, Cksum2: fr.cksum2,
			Offset: fr.offset + walFrameHeaderSize + int64(h.pageSize),
		}
		return nil
	})
	return batch, err
}

// ReadPages calls fn with the pages of b in ascending page order, read from
// the WAL at path. data is only valid during the call. It fails if the WAL
// header no longer has b.End's salts after the read, as a WAL restart
// rewrites the header before overwriting any frame.
func ReadPages(path string, b WALBatch, fn func(pgno uint32, data []byte) error) error {
	if len(b.Frames) == 0 {
		return nil
	}
	f, _, h, ok, err := readWALHeader(path)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("backup: WAL %s has no valid header", path)
	}
	defer f.Close()
	if h.salt1 != b.End.Salt1 || h.salt2 != b.End.Salt2 || h.pageSize != b.PageSize {
		return errors.New("backup: WAL changed since it was read")
	}
	pgnos := make([]uint32, 0, len(b.Frames))
	for pg := range b.Frames {
		pgnos = append(pgnos, pg)
	}
	slices.Sort(pgnos)
	buf := make([]byte, b.PageSize)
	for _, pg := range pgnos {
		if _, err := f.ReadAt(buf, b.Frames[pg]+walFrameHeaderSize); err != nil {
			return fmt.Errorf("backup: read WAL page %d: %w", pg, err)
		}
		if err := fn(pg, buf); err != nil {
			return err
		}
	}
	var hb [walHeaderSize]byte
	if _, err := f.ReadAt(hb[:], 0); err != nil {
		return err
	}
	if h2, ok := parseWALHeader(hb[:]); !ok || h2.salt1 != h.salt1 || h2.salt2 != h.salt2 {
		return errors.New("backup: WAL restarted while its pages were read")
	}
	return nil
}

// lockPgno returns the SQLite lock page, the page containing byte offset
// 2^30. It is never written and is skipped, like EncodeLTX does.
func lockPgno(pageSize uint32) uint32 { return ltx.LockPgno(pageSize) }

// readSnapshotAs is ReadSnapshot that also fails unless the snapshot has
// pageSize-byte pages and commit pages.
func readSnapshotAs(dbPath, walPath string, upTo WALPos, pageSize, commit uint32, fn func(pgno uint32, data []byte) error) error {
	ps, c, err := ReadSnapshot(dbPath, walPath, upTo, fn)
	if err != nil {
		return err
	}
	if ps != pageSize || c != commit {
		return fmt.Errorf("backup: snapshot is %d pages of %d bytes, expected %d of %d", c, ps, commit, pageSize)
	}
	return nil
}

// ReadSnapshot calls fn for pages 1..commit of the database as of upTo, in
// ascending order, skipping the lock page. A page comes from the latest WAL frame at or before upTo,
// otherwise from the database file. With a zero upTo only the database file
// is read.
//
// The caller must guarantee that no checkpoint copies frames after upTo into
// the database file during or before the read; the replicator, the only
// checkpointer, does.
func ReadSnapshot(dbPath, walPath string, upTo WALPos, fn func(pgno uint32, data []byte) error) (pageSize, commit uint32, err error) {
	db, err := os.Open(dbPath)
	if err != nil {
		return 0, 0, err
	}
	defer db.Close()
	st, err := db.Stat()
	if err != nil {
		return 0, 0, err
	}
	dbSize := st.Size()

	var dbPageSize, dbPages uint32
	if dbSize >= sqliteHeaderSize {
		var hb [sqliteHeaderSize]byte
		if _, err := db.ReadAt(hb[:], 0); err != nil {
			return 0, 0, err
		}
		dbPageSize = uint32(binary.BigEndian.Uint16(hb[16:]))
		if dbPageSize == 1 {
			dbPageSize = 65536
		}
		dbPages = binary.BigEndian.Uint32(hb[28:])
		if dbPages == 0 && dbPageSize != 0 {
			dbPages = uint32(dbSize / int64(dbPageSize))
		}
	}

	frames := map[uint32]int64{}
	var wal *os.File
	pageSize, commit = dbPageSize, dbPages
	if upTo != (WALPos{}) {
		f, size, h, ok, err := readWALHeader(walPath)
		if err != nil {
			return 0, 0, err
		}
		if !ok {
			return 0, 0, fmt.Errorf("backup: WAL %s has no valid header", walPath)
		}
		defer f.Close()
		wal = f
		if h.salt1 != upTo.Salt1 || h.salt2 != upTo.Salt2 {
			return 0, 0, errors.New("backup: WAL salts differ from the snapshot position")
		}
		if size < upTo.Offset {
			return 0, 0, ErrWALTruncated
		}
		if dbPageSize != 0 && dbPageSize != h.pageSize {
			return 0, 0, fmt.Errorf("backup: page size %d in database, %d in WAL", dbPageSize, h.pageSize)
		}
		pageSize = h.pageSize

		var lastCksum1, lastCksum2 uint32 = h.cksum1, h.cksum2
		lastOff := int64(walHeaderSize)
		r := bufio.NewReaderSize(io.NewSectionReader(f, walHeaderSize, upTo.Offset-walHeaderSize), 1<<20)
		err = scanFrames(r, h, walHeaderSize, h.cksum1, h.cksum2, upTo.Offset, func(fr walFrame) error {
			frames[fr.pgno] = fr.offset
			if fr.commit != 0 {
				commit = fr.commit
				lastCksum1, lastCksum2 = fr.cksum1, fr.cksum2
				lastOff = fr.offset + walFrameHeaderSize + int64(h.pageSize)
			}
			return nil
		})
		if err != nil {
			return 0, 0, err
		}
		if lastOff != upTo.Offset || lastCksum1 != upTo.Cksum1 || lastCksum2 != upTo.Cksum2 {
			return 0, 0, errors.New("backup: WAL does not match the snapshot position")
		}
	}
	if pageSize == 0 {
		return 0, 0, errors.New("backup: database has no page size")
	}

	buf := make([]byte, pageSize)
	lock := lockPgno(pageSize)
	for pgno := uint32(1); pgno <= commit; pgno++ {
		if pgno == lock {
			continue
		}
		if off, ok := frames[pgno]; ok {
			if _, err := wal.ReadAt(buf, off+walFrameHeaderSize); err != nil {
				return 0, 0, fmt.Errorf("backup: read WAL page %d: %w", pgno, err)
			}
		} else {
			off := int64(pgno-1) * int64(pageSize)
			if off+int64(pageSize) > dbSize {
				return 0, 0, fmt.Errorf("backup: page %d is in neither the database file nor the WAL", pgno)
			}
			if _, err := db.ReadAt(buf, off); err != nil {
				return 0, 0, fmt.Errorf("backup: read database page %d: %w", pgno, err)
			}
		}
		if err := fn(pgno, buf); err != nil {
			return 0, 0, err
		}
	}
	return pageSize, commit, nil
}
