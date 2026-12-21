package driver

import (
	"bytes"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/stretchr/testify/require"
)

const groupDiagnostic = "get_fuse_groups: getgroups failed: (5) I/O error\n"

func groupCounters(t *testing.T, m *DriverMetrics) map[string]float64 {
	t.Helper()
	families, err := m.registry.Gather()
	require.NoError(t, err)
	counts := map[string]float64{}
	for _, family := range families {
		if family.GetName() == "opennebula_csi_cephfs_fuse_group_eio_total" {
			for _, metric := range family.Metric {
				require.Len(t, metric.Label, 1)
				counts[metric.Label[0].GetValue()] = metric.GetCounter().GetValue()
			}
		}
	}
	return counts
}

func TestFuseStderrSampling(t *testing.T) {
	m := NewDriverMetrics("test", "test")
	samples := make(chan fuseGroupSample, 4)
	var stderr bytes.Buffer
	first := "2026-12-21T22:56:21.857+0000 7fa4f846db38 -1 " + groupDiagnostic
	unrelated := "permission denied\n" + strings.Repeat("x", 8192) + groupDiagnostic + "prefix " + groupDiagnostic +
		"get_fuse_groups: getgroups failed: (5) I/O error on another mount\n" +
		"get_fuse_groups: getgroups failed: (13) Permission denied\nlast partial"
	start := time.Now()
	times := []time.Time{start, start.Add(5*time.Minute - time.Nanosecond), start.Add(5 * time.Minute), start}
	clock := func() time.Time { now := times[0]; times = times[1:]; return now }
	m.sampleFuseStderr(iotest.OneByteReader(strings.NewReader(first+groupDiagnostic+groupDiagnostic+unrelated)), &stderr, samples, clock)
	require.Equal(t, unrelated, stderr.String())
	m.sampleFuseStderr(strings.NewReader(first), &stderr, samples, clock)
	require.Empty(t, times)
	require.Len(t, samples, 3)
	var retained bytes.Buffer
	for range 3 {
		(<-samples).writeTo(&retained)
	}
	require.Equal(t, first+groupDiagnostic+first, retained.String())
	require.Equal(t, map[string]float64{"sampled": 3, "suppressed": 1}, groupCounters(t, m))
}

func TestFuseStderrSaturationPreservesOtherErrors(t *testing.T) {
	m := NewDriverMetrics("test", "test")
	var stderr bytes.Buffer
	q := make(chan fuseGroupSample, 1)
	q <- fuseGroupSample{groupDiagnostic, m}
	m.sampleFuseStderr(strings.NewReader(strings.Repeat(groupDiagnostic, 500)+"unrelated EIO\n"), &stderr, q, time.Now)
	require.Equal(t, "unrelated EIO\n", stderr.String())
	// A sink write failure is counted separately from intentional suppression.
	r, w := io.Pipe()
	require.NoError(t, r.Close())
	(<-q).writeTo(w)
	require.NoError(t, w.Close())
	require.Equal(t, map[string]float64{"dropped": 501}, groupCounters(t, m))
}

func TestFuseClientSamplingOptInPreservesExit(t *testing.T) {
	for _, flag := range []string{"", "false", "invalid", "true"} {
		t.Run(flag, func(t *testing.T) {
			t.Setenv("ONE_CSI_CEPHFS_SAMPLE_GROUP_EIO", flag)
			m := NewDriverMetrics("test", "test")
			cmd := exec.Command("sh", "-c", `printf '%s%s' "$1" "$1" >&2; exit 17`, "sh", groupDiagnostic)
			finish, err := m.startFuseClient(cmd)
			require.NoError(t, err)
			err = cmd.Wait()
			finish()
			require.Error(t, err)
			require.Equal(t, 17, cmd.ProcessState.ExitCode())
			require.Same(t, os.Stdout, cmd.Stdout)
			if flag != "true" {
				require.Same(t, os.Stderr, cmd.Stderr)
				require.Empty(t, groupCounters(t, m))
			} else {
				require.Eventually(t, func() bool { counts := groupCounters(t, m); return counts["sampled"] == 1 && counts["suppressed"] == 1 }, time.Second, 10*time.Millisecond)
			}
		})
	}
}
