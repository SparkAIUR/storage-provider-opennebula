package driver

import (
	"bufio"
	"errors"
	"io"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"sync"
	"time"
)

// Accept the bare diagnostic or the Ceph timestamp, thread ID and priority
// envelope. A substring in another diagnostic must never silence that line.
var fuseGroupEIOPattern = regexp.MustCompile(`^([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}[.][0-9]+[+-][0-9]{4} [0-9a-fA-F]+ -1 )?get_fuse_groups: getgroups failed: \(5\) I/O error\r?\n?$`)

type fuseGroupSample struct {
	line    string
	metrics *DriverMetrics
}

// Only representatives use this queue. A full queue cannot discard unrelated
// stderr or stall another client's group diagnostics.
var fuseSampleQueue = sync.OnceValue(func() chan<- fuseGroupSample {
	q := make(chan fuseGroupSample, 64)
	go func() {
		for sample := range q {
			sample.writeTo(os.Stderr)
		}
	}()
	return q
})

func (s fuseGroupSample) writeTo(dst io.Writer) {
	if n, err := io.WriteString(dst, s.line); err != nil || n != len(s.line) {
		s.metrics.fuseGroupEIO.WithLabelValues("dropped").Inc()
		return
	}
	s.metrics.fuseGroupEIO.WithLabelValues("sampled").Inc()
}

func (m *DriverMetrics) sampleFuseStderr(src io.Reader, dst io.Writer, samples chan<- fuseGroupSample, now func() time.Time) {
	reader := bufio.NewReader(src)
	var next time.Time
	continuation := false
	for {
		line, err := reader.ReadSlice('\n')
		// Stream oversize lines unchanged, including a tail that happens
		// to look exactly like a group lookup diagnostic.
		if !continuation && (err == nil || err == io.EOF) && fuseGroupEIOPattern.Match(line) {
			if t := now(); t.Before(next) {
				m.fuseGroupEIO.WithLabelValues("suppressed").Inc()
			} else {
				select {
				case samples <- fuseGroupSample{string(line), m}:
					next = t.Add(5 * time.Minute)
				default:
					m.fuseGroupEIO.WithLabelValues("dropped").Inc()
				}
			}
		} else if len(line) > 0 {
			if n, writeErr := dst.Write(line); writeErr != nil || n != len(line) {
				m.RecordCephFSSubvolume("fuse_stderr", "write_failed")
			}
		}
		continuation = errors.Is(err, bufio.ErrBufferFull)
		if err != nil && !continuation {
			if err != io.EOF {
				m.RecordCephFSSubvolume("fuse_stderr", "read_failed")
			}
			return
		}
	}
}

// Give exec an actual file descriptor so Cmd.Wait never waits on the logging
// sink. A short drain deadline after exit handles inherited descriptors.
func (m *DriverMetrics) startFuseClient(cmd *exec.Cmd) (func(), error) {
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	enabled, _ := strconv.ParseBool(os.Getenv("ONE_CSI_CEPHFS_SAMPLE_GROUP_EIO"))
	if !enabled || m == nil {
		return func() {}, cmd.Start()
	}
	reader, writer, err := os.Pipe()
	if err != nil {
		m.RecordCephFSSubvolume("fuse_stderr", "pipe_failed")
		return func() {}, cmd.Start()
	}
	cmd.Stderr = writer
	err = cmd.Start()
	_ = writer.Close()
	if err != nil {
		_ = reader.Close()
		return nil, err
	}
	go func() {
		defer func() { _ = reader.Close() }()
		m.sampleFuseStderr(reader, os.Stderr, fuseSampleQueue(), time.Now)
	}()
	return func() { _ = reader.SetReadDeadline(time.Now().Add(time.Second)) }, nil
}
