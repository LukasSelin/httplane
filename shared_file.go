package httplane

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"time"
)

// The file behind WithSharedQuota, version 1. All integers are little-endian and
// all times are wall-clock nanoseconds since 1970.
//
// A header of 64 bytes:
//
//	 0  "httplane"
//	 8  uint32  version. These 12 bytes stay the same in every version.
//	12  uint32  CRC-32 (IEEE) of the header with this field zero
//	16  uint64  generation, a new random number each time the file is rewritten
//	24  int64   horizon: how long the longest limit of any client looks back, in ns
//	32  int64   since: every request sent after this is in the file
//	40  int64   when the cooldown was set
//	48  int64   when the cooldown ends
//	56  zero
//
// Then one record of 16 bytes for each request, oldest first, and never more than
// maxSharedRecords:
//
//	 0  int64   when it was sent
//	 8  uint32  its quota cost
//	12  uint32  its priority in the low byte, and above it the high 24 bits of the
//	            CRC-32 of the 12 bytes before it followed by the priority byte
//
// A client that admits requests appends their records. Only when there is no room
// left is the file replaced by one with at most keepSharedRecords, so what is
// written for a request stays constant on average.
const (
	sharedMagic      = "httplane"
	sharedVersion    = 1
	sharedHeaderSize = 64
	sharedRecordSize = 16

	maxSharedRecords  = 16384
	keepSharedRecords = maxSharedRecords / 2
)

var (
	errSharedForeign = errors.New("not a quota file, so it is left alone")
	errSharedVersion = errors.New("quota file has an unknown version, so it is left alone")
	errSharedDamaged = errors.New("quota file is damaged, so what others sent before now may be missing from it")
	errSharedLost    = errors.New("quota file has disappeared, so what others sent before now may be missing from the new one")
)

type sharedHeader struct {
	generation  uint64
	horizon     int64
	since       int64
	cooldownSet int64
	cooldownEnd int64
}

// sharedRecord is one request, or several that compactRecords has merged.
type sharedRecord struct {
	at       int64
	cost     uint32
	priority Priority
}

func (h sharedHeader) encode() []byte {
	b := make([]byte, sharedHeaderSize)
	copy(b, sharedMagic)
	binary.LittleEndian.PutUint32(b[8:], sharedVersion)
	binary.LittleEndian.PutUint64(b[16:], h.generation)
	binary.LittleEndian.PutUint64(b[24:], uint64(h.horizon))
	binary.LittleEndian.PutUint64(b[32:], uint64(h.since))
	binary.LittleEndian.PutUint64(b[40:], uint64(h.cooldownSet))
	binary.LittleEndian.PutUint64(b[48:], uint64(h.cooldownEnd))
	binary.LittleEndian.PutUint32(b[12:], crc32.ChecksumIEEE(b))
	return b
}

// decodeSharedHeader reads the start of a file, which may be shorter than a header.
func decodeSharedHeader(b []byte) (sharedHeader, error) {
	blank := true // As a power cut can leave it.
	for _, c := range b {
		blank = blank && c == 0
	}
	if blank {
		return sharedHeader{}, errSharedDamaged
	}
	if n := min(len(b), len(sharedMagic)); string(b[:n]) != sharedMagic[:n] {
		return sharedHeader{}, errSharedForeign
	}
	if len(b) < sharedHeaderSize {
		return sharedHeader{}, errSharedDamaged
	}
	if v := binary.LittleEndian.Uint32(b[8:]); v != sharedVersion {
		return sharedHeader{}, fmt.Errorf("%w: version %d, want %d", errSharedVersion, v, sharedVersion)
	}
	h := sharedHeader{
		generation:  binary.LittleEndian.Uint64(b[16:]),
		horizon:     int64(binary.LittleEndian.Uint64(b[24:])),
		since:       int64(binary.LittleEndian.Uint64(b[32:])),
		cooldownSet: int64(binary.LittleEndian.Uint64(b[40:])),
		cooldownEnd: int64(binary.LittleEndian.Uint64(b[48:])),
	}
	if string(h.encode()) != string(b[:sharedHeaderSize]) {
		return sharedHeader{}, errSharedDamaged
	}
	return h, nil
}

func encodeSharedRecords(b []byte, records []sharedRecord) []byte {
	for _, r := range records {
		var e [sharedRecordSize]byte
		binary.LittleEndian.PutUint64(e[0:], uint64(r.at))
		binary.LittleEndian.PutUint32(e[8:], r.cost)
		e[12] = byte(r.priority)
		sum := crc32.ChecksumIEEE(e[:13])
		binary.LittleEndian.PutUint32(e[12:], sum&^0xff|uint32(r.priority))
		b = append(b, e[:]...)
	}
	return b
}

// decodeSharedRecords appends the records in b to records. It leaves out those
// with a wrong checksum and reports false if there were any.
func decodeSharedRecords(records []sharedRecord, b []byte) ([]sharedRecord, bool) {
	intact := true
	for ; len(b) >= sharedRecordSize; b = b[sharedRecordSize:] {
		tail := binary.LittleEndian.Uint32(b[12:])
		if crc32.ChecksumIEEE(b[:13])&^0xff != tail&^0xff {
			intact = false
			continue
		}
		records = append(records, sharedRecord{
			at:       int64(binary.LittleEndian.Uint64(b)),
			cost:     binary.LittleEndian.Uint32(b[8:]),
			priority: Priority(tail),
		})
	}
	return records, intact
}

// compactRecords returns the records, which must be in order, without those
// older than horizon. If more than keepSharedRecords are left it merges requests
// of one priority that were sent close together, and more coarsely the older they
// are: those within a 1024th of their age, or if that is too many a 512th, and so
// on. A merged record has the time of the latest request in it, so what is in it
// counts for slightly too long and never too short.
func compactRecords(records []sharedRecord, now, horizon int64) []sharedRecord {
	first := sort.Search(len(records), func(i int) bool { return now-records[i].at < horizon })
	records = records[first:]
	if len(records) <= keepSharedRecords {
		return append([]sharedRecord(nil), records...)
	}
	for share := int64(1024); ; share /= 2 {
		// The last round merges all of one priority, and there are few of those.
		if merged := mergeRecords(records, now, share); len(merged) <= keepSharedRecords || share == 0 {
			return merged
		}
	}
}

func mergeRecords(records []sharedRecord, now, share int64) []sharedRecord {
	merged := make([]sharedRecord, 0, keepSharedRecords)
	var open [int(^Priority(0)) + 1]int // One more than the index in merged, by priority.
	for i := len(records) - 1; i >= 0; i-- {
		r := records[i]
		if at := open[r.priority]; at > 0 {
			group := &merged[at-1]
			near := share == 0 || group.at-r.at <= (now-group.at)/share
			if sum := uint64(group.cost) + uint64(r.cost); near && sum <= maxSharedCost {
				group.cost = uint32(sum)
				continue
			}
		}
		merged = append(merged, r)
		open[r.priority] = len(merged)
	}
	for i, j := 0, len(merged)-1; i < j; i, j = i+1, j-1 {
		merged[i], merged[j] = merged[j], merged[i]
	}
	return merged
}

// maxSharedCost is the most that one record can hold.
const maxSharedCost = 1<<31 - 1

// createShared creates the file, readable and writable for whoever may write to
// its folder: two containers often run as different users, and a file only the
// first can write would keep the second from sharing. In a folder with the sticky
// bit, such as /tmp, being able to write there does not mean being able to replace
// the files of others, so there the file gets the usual permissions.
func createShared(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o666)
	if err != nil {
		return nil, err
	}
	if dir, err := os.Stat(filepath.Dir(path)); err == nil && dir.Mode()&fs.ModeSticky == 0 {
		// Best effort. If it fails and matters, the other client reports it.
		_ = f.Chmod(0o600 | dir.Mode().Perm()&0o066)
	}
	return f, nil
}

// replaceShared writes a new file and puts it in the place of path in one step,
// so a process that dies halfway leaves the old one whole.
func (q *sharedQuota) replaceShared(content []byte) error {
	temporary := q.path + ".tmp"
	// One left behind by a process that died may belong to another user.
	if err := os.Remove(temporary); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	f, err := createShared(temporary)
	if err != nil {
		return err
	}
	err = q.writeAt(f, content, 0)
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	// On Windows a virus scanner can hold on to a new file for a moment.
	for try := 0; err == nil; try++ {
		if err = os.Rename(temporary, q.path); err == nil {
			return nil
		}
		if try < 5 {
			time.Sleep(time.Duration(try+1) * time.Millisecond)
			err = nil
		}
	}
	_ = os.Remove(temporary)
	return err
}

func readSharedAt(f *os.File, b []byte, offset int64) (int, error) {
	n, err := f.ReadAt(b, offset)
	if errors.Is(err, io.EOF) {
		err = nil
	}
	return n, err
}

func writeSharedAt(f *os.File, b []byte, offset int64) error {
	_, err := f.WriteAt(b, offset)
	return err
}
