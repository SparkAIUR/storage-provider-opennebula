package opennebula

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OpenNebula/one/src/oca/go/src/goca"
	"github.com/stretchr/testify/require"
)

const persistentSystemDiskFacts = `<PERSISTENT>YES</PERSISTENT><CLONE>NO</CLONE><LN_TARGET>SYSTEM</LN_TARGET><TM_MAD>fs_lvm_ssh</TM_MAD><TM_MAD_SYSTEM>fs_lvm_ssh</TM_MAD_SYSTEM>`

// Stock Ceph with a Ceph system datastore uses LN_TARGET=NONE in oned.conf.
const persistentNoneDiskFacts = `<PERSISTENT>YES</PERSISTENT><CLONE>NO</CLONE><LN_TARGET>NONE</LN_TARGET><TM_MAD>ceph</TM_MAD><TM_MAD_SYSTEM>ceph</TM_MAD_SYSTEM><DISK_TYPE>RBD</DISK_TYPE>`

type growthProtocolState struct {
	completedReads, postWriteImageReads                       atomic.Int32
	resizeCalls, metadataWrites, otherMutations, versionCalls atomic.Int32
	sizeMB, marker                                            atomic.Int64
	vmInfoReads                                               atomic.Int32
}

type growthFixtureConfig struct {
	diskFacts, imagePersistent, extraDisk string
	initialMB                             int64
	versionReply                          func() (bool, string, int)
	pendingReads                          int32
	beforeObservation                     func(string)
	secondOwner                           func() bool
	rewriteCensus                         func(string) string
	// postResize rewrites the VM observed after the resize was dispatched.
	postResize func(string) string
	// fromVMInfoRead rewrites one.vm.info replies from that read onward.
	fromVMInfoRead      int32
	rewriteVMInfo       func(string) string
	alterImage          func(string) string
	alterPostWriteImage func(string) string
}

func growthCompatibilityFixture(t *testing.T, version string, restoring bool, options ...func(*growthFixtureConfig)) (*PersistentDiskVolumeProvider, *growthProtocolState) {
	t.Helper()
	cfg := growthFixtureConfig{diskFacts: persistentSystemDiskFacts, imagePersistent: "1", initialMB: 128, pendingReads: 1, versionReply: func() (bool, string, int) { return true, version, 0 }}
	for _, apply := range options {
		apply(&cfg)
	}
	st := &growthProtocolState{}
	st.sizeMB.Store(cfg.initialMB)
	st.marker.Store(128 * sizeConversion)
	if restoring {
		st.marker.Store(256 * sizeConversion)
	}
	image := func() string {
		persistenceXML := ""
		if cfg.imagePersistent != "" {
			persistenceXML = "<PERSISTENT>" + cfg.imagePersistent + "</PERSISTENT>"
		}
		runningVMs, owners := 1, "<ID>11</ID>"
		if cfg.secondOwner != nil && cfg.secondOwner() {
			runningVMs, owners = 2, owners+"<ID>12</ID>"
		}
		return fmt.Sprintf(`<IMAGE><ID>7</ID><NAME>volume-test</NAME><STATE>8</STATE><SIZE>128</SIZE><RUNNING_VMS>%d</RUNNING_VMS><CLONING_OPS>0</CLONING_OPS><VMS>%s</VMS>%s<UID>9</UID><GID>10</GID><TEMPLATE><CSI_REQUESTED_SIZE_BYTES>%d</CSI_REQUESTED_SIZE_BYTES><PROTECTED>YES</PROTECTED></TEMPLATE></IMAGE>`, runningVMs, owners, persistenceXML, st.marker.Load())
	}
	vmXML := func() string {
		markers := ""
		if st.resizeCalls.Load() > 0 && st.completedReads.Load() <= cfg.pendingReads {
			markers = "<RESIZE>YES</RESIZE><SIZE_PREV>128</SIZE_PREV>"
		}
		observed := fmt.Sprintf(`<VM><ID>11</ID><NAME>node-test</NAME><STATE>3</STATE><LCM_STATE>3</LCM_STATE><TEMPLATE><DISK><IMAGE_ID>7</IMAGE_ID><DISK_ID>2</DISK_ID><TARGET>vdb</TARGET><SIZE>%d</SIZE><ORIGINAL_SIZE>128</ORIGINAL_SIZE>%s%s</DISK>%s</TEMPLATE></VM>`, st.sizeMB.Load(), cfg.diskFacts, markers, cfg.extraDisk)
		if cfg.postResize != nil && st.resizeCalls.Load() > 0 {
			observed = cfg.postResize(observed)
		}
		return observed
	}
	p := lifecycleFixture(t, func(method string) (bool, string, int) {
		if cfg.beforeObservation != nil {
			cfg.beforeObservation(method)
		}
		switch method {
		case "one.imagepool.info":
			return true, "<IMAGE_POOL>" + image() + "</IMAGE_POOL>", 0
		case "one.image.info":
			reply := image()
			if cfg.alterImage != nil {
				reply = cfg.alterImage(reply)
			}
			if st.metadataWrites.Load() > 0 {
				st.postWriteImageReads.Add(1)
				if cfg.alterPostWriteImage != nil {
					reply = cfg.alterPostWriteImage(reply)
				}
			}
			return true, reply, 0
		case "one.vmpool.info", "one.vmpool.infoextended":
			owners := vmXML()
			if method == "one.vmpool.infoextended" && cfg.rewriteCensus != nil {
				owners = cfg.rewriteCensus(owners)
			}
			if cfg.secondOwner != nil && cfg.secondOwner() {
				owners += `<VM><ID>12</ID><NAME>second-node</NAME><STATE>3</STATE><LCM_STATE>3</LCM_STATE><TEMPLATE><DISK><IMAGE_ID>7</IMAGE_ID><DISK_ID>3</DISK_ID><TARGET>vdc</TARGET><SIZE>128</SIZE><READONLY>YES</READONLY></DISK></TEMPLATE></VM>`
			}
			return true, "<VM_POOL>" + owners + "</VM_POOL>", 0
		case "one.vm.info":
			if st.resizeCalls.Load() > 0 {
				st.completedReads.Add(1)
			}
			if cfg.rewriteVMInfo != nil && st.vmInfoReads.Add(1) >= cfg.fromVMInfoRead {
				return true, cfg.rewriteVMInfo(vmXML()), 0
			}
			return true, vmXML(), 0
		case "one.system.version":
			st.versionCalls.Add(1)
			return cfg.versionReply()
		case "one.vm.diskresize":
			st.resizeCalls.Add(1)
			return true, "11", 0
		case "one.image.update":
			if st.resizeCalls.Load() > 0 {
				require.Greater(t, st.completedReads.Load(), cfg.pendingReads, "metadata only after completed provider readback")
			}
			st.metadataWrites.Add(1)
			return true, "7", 0
		default:
			st.otherMutations.Add(1)
			return false, "unexpected operation", 0x800
		}
	}, func(method string, raw []byte) {
		if method != "one.vm.diskresize" && method != "one.image.update" {
			return
		}
		var call struct {
			Params []struct {
				Value struct {
					Text string `xml:"string"`
					Int  int    `xml:"int"`
					I4   int    `xml:"i4"`
					I8   int    `xml:"i8"`
				} `xml:"value"`
			} `xml:"params>param"`
		}
		require.NoError(t, xml.Unmarshal(raw, &call))
		require.Len(t, call.Params, 4)
		number := func(i int) int {
			value := call.Params[i].Value
			return value.Int + value.I4 + value.I8
		}
		if method == "one.vm.diskresize" {
			require.Equal(t, 11, number(1))
			require.Equal(t, 2, number(2))
			size, err := strconv.ParseInt(call.Params[3].Value.Text, 10, 64)
			require.NoError(t, err)
			require.EqualValues(t, 256, size)
			st.sizeMB.Store(size)
			return
		}
		require.Equal(t, 7, number(1))
		require.Equal(t, 1, number(3))
		key, quoted, found := strings.Cut(strings.TrimSpace(call.Params[2].Value.Text), "=")
		require.True(t, found)
		require.Equal(t, requestedSizeTag, strings.TrimSpace(key))
		value, err := strconv.Unquote(strings.TrimSpace(quoted))
		require.NoError(t, err)
		capacity, err := strconv.ParseInt(value, 10, 64)
		require.NoError(t, err)
		require.Equal(t, st.sizeMB.Load()*sizeConversion, capacity)
		st.marker.Store(capacity)
	})
	return p, st
}

func TestProviderGrowthCompatibility740RejectsBeforeMutation(t *testing.T) {
	for _, restoring := range []bool{false, true} {
		t.Run(fmt.Sprintf("restoration=%t", restoring), func(t *testing.T) {
			p, st := growthCompatibilityFixture(t, "7.4.0", restoring)
			beforeMarker := st.marker.Load()
			var err error
			if restoring {
				err = p.RestoreVolumeCapacity(context.Background(), "volume-test", 11, 7)
			} else {
				_, err = p.ExpandVolume(context.Background(), "volume-test", 256*sizeConversion, false)
			}
			t.Logf("resize=%d metadataWrites=%d otherMutations=%d error=%v", st.resizeCalls.Load(), st.metadataWrites.Load(), st.otherMutations.Load(), err)
			require.Zero(t, st.resizeCalls.Load(), "reject before diskresize")
			require.Zero(t, st.metadataWrites.Load(), "reject before image metadata changes")
			require.Zero(t, st.otherMutations.Load(), "no attach/detach/allocate/update mutations")
			require.Equal(t, beforeMarker, st.marker.Load(), "durable capacity retained")
			require.EqualValues(t, 128, st.sizeMB.Load(), "attachment remains unchanged")
			require.Error(t, err, "7.4.0 cannot preserve persistent SYSTEM-target size through detach/reattach")
		})
	}
}

func TestProviderGrowthCompatibilityVersions(t *testing.T) {
	for _, tc := range []struct {
		version string
		allowed bool
	}{
		{"7.4.0", false}, {"7.4.1", true}, {"7.4.10", true}, {"7.4.1-1", true}, {"7.4.2-1", true}, {"7.4.2-2", true}, {"7.4.10-12", true},
		{"7.4.0-1", false}, {"7.4.2-0", false}, {"7.4.2-01", false}, {"7.4.2-", false}, {"7.4.2-1-2", false}, {" 7.4.2-1", false}, {"7.4.2-1 ", false}, {"7.4.2-1\n", false}, {"7.4.2-1rc1", false}, {"7.4.2-1+vendor", false}, {"7.4.2-18446744073709551616", false},
		{"7.4.01", false}, {"7.4.02", false}, {"7.4.2-ee", false}, {"7.4.2+vendor", false}, {"7.4.2 (EE)", false}, {"OpenNebula 7.4.2", false}, {" 7.4.2", false}, {"7.4.2 ", false}, {"7.4.2\n", false}, {"7.4.2.0", false}, {"7.4.00", false}, {"7.4", false}, {"7.5.1", false}, {"8.0.1", false}, {"7.3.99", false}, {"7.4.1-rc.1", false}, {"7.4.1+vendor", false}, {"OpenNebula 7.4.1", false}, {"7.4.1 (vendor)", false}, {" 7.4.1", false}, {"7.4.1\n", false}, {"7.4.-1", false}, {"7.4.18446744073709551616", false}, {"", false},
	} {
		t.Run(tc.version, func(t *testing.T) {
			p, st := growthCompatibilityFixture(t, tc.version, false)
			size, err := p.ExpandVolume(context.Background(), "volume-test", 256*sizeConversion, false)
			require.EqualValues(t, 1, st.versionCalls.Load())
			if tc.allowed {
				require.NoError(t, err)
				require.EqualValues(t, 256*sizeConversion, size)
				require.EqualValues(t, 1, st.resizeCalls.Load())
				require.EqualValues(t, 1, st.metadataWrites.Load())
				require.GreaterOrEqual(t, st.completedReads.Load(), int32(2))
			} else {
				require.Error(t, err)
				require.True(t, IsDatastoreConfigError(err))
				require.Zero(t, st.resizeCalls.Load())
				require.Zero(t, st.metadataWrites.Load())
			}
			require.Zero(t, st.otherMutations.Load())
		})
	}
}

// OpenNebula 7.4.2 keeps the 7.4.1 detach-time persistent image size update, so
// affected SYSTEM/SELF growth and restoration are admitted there exactly as on
// 7.4.1. Each attempt still reads a fresh version, waits for completed provider
// metadata and persists the verified capacity only after readback.
func TestProviderGrowthCompatibility742AdmitsAffectedTargets(t *testing.T) {
	const pendingReads int32 = 2
	for _, target := range []string{"SYSTEM", "SELF", "NONE"} {
		for _, restoring := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/restoration=%t", target, restoring), func(t *testing.T) {
				p, st := growthCompatibilityFixture(t, "7.4.2", restoring, func(c *growthFixtureConfig) {
					c.pendingReads = pendingReads
					c.diskFacts = strings.ReplaceAll(persistentSystemDiskFacts, "<LN_TARGET>SYSTEM</LN_TARGET>", "<LN_TARGET>"+target+"</LN_TARGET>")
					if target == "NONE" {
						c.diskFacts = persistentNoneDiskFacts
					}
				})
				ctx := context.Background()
				if restoring {
					require.NoError(t, p.RestoreVolumeCapacity(ctx, "volume-test", 11, 7))
				} else {
					size, err := p.ExpandVolume(ctx, "volume-test", 256*sizeConversion, false)
					require.NoError(t, err)
					require.EqualValues(t, 256*sizeConversion, size)
				}
				require.EqualValues(t, 1, st.versionCalls.Load(), "one fresh version read per growth attempt")
				require.EqualValues(t, 1, st.resizeCalls.Load())
				require.Greater(t, st.completedReads.Load(), pendingReads, "direct VM read after RESIZE and SIZE_PREV clear")
				require.EqualValues(t, 256, st.sizeMB.Load())
				require.EqualValues(t, 1, st.metadataWrites.Load())
				require.EqualValues(t, 256*sizeConversion, st.marker.Load())
				require.Positive(t, st.postWriteImageReads.Load(), "image readback after recording verified capacity")
				require.Zero(t, st.otherMutations.Load())
			})
		}
	}
}

func TestProviderGrowthCompatibility742RevisionAnd740Revision(t *testing.T) {
	for _, target := range []string{"SYSTEM", "SELF", "NONE"} {
		for _, restoring := range []bool{false, true} {
			t.Run(fmt.Sprintf("7.4.2-1/%s/restoration=%t", target, restoring), func(t *testing.T) {
				p, st := growthCompatibilityFixture(t, "7.4.2-1", restoring, func(c *growthFixtureConfig) {
					c.diskFacts = strings.ReplaceAll(persistentSystemDiskFacts, "<LN_TARGET>SYSTEM</LN_TARGET>", "<LN_TARGET>"+target+"</LN_TARGET>")
					if target == "NONE" {
						c.diskFacts = persistentNoneDiskFacts
					}
				})
				ctx := context.Background()
				if restoring {
					require.NoError(t, p.RestoreVolumeCapacity(ctx, "volume-test", 11, 7))
				} else {
					size, err := p.ExpandVolume(ctx, "volume-test", 256*sizeConversion, false)
					require.NoError(t, err)
					require.EqualValues(t, 256*sizeConversion, size)
				}
				require.EqualValues(t, 1, st.versionCalls.Load())
				require.EqualValues(t, 1, st.resizeCalls.Load())
				require.EqualValues(t, 1, st.metadataWrites.Load())
			})
		}
	}

	t.Run("7.4.0-1/NONE allowed", func(t *testing.T) {
		p, st := growthCompatibilityFixture(t, "7.4.0-1", false, func(c *growthFixtureConfig) {
			c.diskFacts = persistentNoneDiskFacts
		})
		size, err := p.ExpandVolume(context.Background(), "volume-test", 256*sizeConversion, false)
		require.NoError(t, err)
		require.EqualValues(t, 256*sizeConversion, size)
		require.EqualValues(t, 1, st.resizeCalls.Load())
	})

	t.Run("7.4.0-1/SYSTEM rejected", func(t *testing.T) {
		p, st := growthCompatibilityFixture(t, "7.4.0-1", false)
		_, err := p.ExpandVolume(context.Background(), "volume-test", 256*sizeConversion, false)
		require.Error(t, err)
		require.True(t, IsDatastoreConfigError(err))
		require.Zero(t, st.resizeCalls.Load())
		require.Zero(t, st.metadataWrites.Load())
	})
}

func TestProviderGrowthCompatibility742RejectsUnverifiedImageReadback(t *testing.T) {
	const verifiedMarker = "<CSI_REQUESTED_SIZE_BYTES>268435456</CSI_REQUESTED_SIZE_BYTES>"
	for _, tc := range []struct {
		name, field, replacement string
	}{
		{"wrong image ID", "<ID>7</ID>", "<ID>8</ID>"},
		{"wrong handle", "<NAME>volume-test</NAME>", "<NAME>another-volume</NAME>"},
		{"repeated size", "<SIZE>128</SIZE>", "<SIZE>999</SIZE><SIZE>128</SIZE>"},
		{"unknown persistence", "<PERSISTENT>1</PERSISTENT>", ""},
		{"nonpersistent image", "<PERSISTENT>1</PERSISTENT>", "<PERSISTENT>0</PERSISTENT>"},
		{"missing marker", verifiedMarker, ""},
		{"duplicate marker", verifiedMarker, verifiedMarker + verifiedMarker},
		{"stale marker", verifiedMarker, "<CSI_REQUESTED_SIZE_BYTES>134217728</CSI_REQUESTED_SIZE_BYTES>"},
	} {
		for _, restoring := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/restoration=%t", tc.name, restoring), func(t *testing.T) {
				p, st := growthCompatibilityFixture(t, "7.4.2", restoring, func(c *growthFixtureConfig) {
					c.alterPostWriteImage = func(reply string) string {
						return strings.Replace(reply, tc.field, tc.replacement, 1)
					}
				})
				ctx := context.Background()
				var err error
				if restoring {
					err = p.RestoreVolumeCapacity(ctx, "volume-test", 11, 7)
				} else {
					_, err = p.ExpandVolume(ctx, "volume-test", 268_435_456, false)
				}
				require.Error(t, err, "an unverified image readback must fail the operation")
				require.EqualValues(t, 1, st.resizeCalls.Load())
				require.EqualValues(t, 1, st.metadataWrites.Load())
				require.Positive(t, st.postWriteImageReads.Load())
				require.Zero(t, st.otherMutations.Load())
			})
		}
	}
}

// A 7.4.2 reply does not relax any other growth precondition.
func TestProviderGrowthCompatibility742KeepsIdentityDenials(t *testing.T) {
	cases := map[string]func(*growthFixtureConfig){
		"nonpersistent image":       func(c *growthFixtureConfig) { c.imagePersistent = "0" },
		"unknown image persistence": func(c *growthFixtureConfig) { c.imagePersistent = "" },
		"unknown transfer target": func(c *growthFixtureConfig) {
			c.diskFacts = strings.ReplaceAll(persistentSystemDiskFacts, "<LN_TARGET>SYSTEM</LN_TARGET>", "<LN_TARGET>OTHER</LN_TARGET>")
		},
		"cloned disk": func(c *growthFixtureConfig) {
			c.diskFacts = strings.ReplaceAll(persistentSystemDiskFacts, "<CLONE>NO</CLONE>", "<CLONE>YES</CLONE>")
		},
	}
	for name, modify := range cases {
		t.Run(name, func(t *testing.T) {
			p, st := growthCompatibilityFixture(t, "7.4.2", false, modify)
			_, err := p.ExpandVolume(context.Background(), "volume-test", 256*sizeConversion, false)
			require.Error(t, err)
			require.True(t, IsDatastoreConfigError(err), "denial stays an actionable prerequisite: %v", err)
			require.Zero(t, st.resizeCalls.Load())
			require.Zero(t, st.metadataWrites.Load())
			require.Zero(t, st.otherMutations.Load())
			require.EqualValues(t, 128, st.sizeMB.Load())
			require.EqualValues(t, 128*sizeConversion, st.marker.Load())
		})
	}
}

func TestProviderGrowthCompatibilityUsesSelectedDiskForAdmission(t *testing.T) {
	provider, state := growthCompatibilityFixture(t, "7.4.1", false, func(config *growthFixtureConfig) {
		vmReads := 0
		config.beforeObservation = func(method string) {
			if method == "one.vm.info" {
				vmReads++
			}
			config.extraDisk = ""
			if method == "one.vm.info" && vmReads == 2 {
				config.extraDisk = `<DISK><TYPE>SWAP</TYPE><SIZE>1024</SIZE><DISK_ID>3</DISK_ID><TARGET>vdc</TARGET></DISK>`
			}
		}
	})
	size, err := provider.ExpandVolume(context.Background(), "volume-test", 268_435_456, false)
	require.NoError(t, err)
	require.EqualValues(t, 268_435_456, size)
	require.EqualValues(t, 1, state.versionCalls.Load())
	require.EqualValues(t, 1, state.resizeCalls.Load())
	require.EqualValues(t, 1, state.metadataWrites.Load())
	require.Zero(t, state.otherMutations.Load())
}

func TestProviderGrowthCompletionIgnoresUnrelatedBlankImageReference(t *testing.T) {
	provider, state := growthCompatibilityFixture(t, "7.4.1", false, func(config *growthFixtureConfig) {
		config.beforeObservation = func(method string) {
			if method == "one.vm.diskresize" {
				config.extraDisk = `<DISK><IMAGE_ID></IMAGE_ID><DISK_ID>3</DISK_ID></DISK>`
			}
		}
	})
	size, err := provider.ExpandVolume(context.Background(), "volume-test", 268_435_456, false)
	require.NoError(t, err)
	require.EqualValues(t, 268_435_456, size)
	require.EqualValues(t, 1, state.resizeCalls.Load())
	require.EqualValues(t, 1, state.metadataWrites.Load())
	require.Zero(t, state.otherMutations.Load())
}

func TestProviderGrowthAndRestorationIgnoreUnrelatedBlankImageReference(t *testing.T) {
	for _, restore := range []bool{false, true} {
		t.Run(fmt.Sprintf("restore=%t", restore), func(t *testing.T) {
			p, st := growthCompatibilityFixture(t, "7.4.1", restore, func(c *growthFixtureConfig) {
				c.extraDisk = `<DISK><IMAGE_ID></IMAGE_ID><DISK_ID>3</DISK_ID></DISK>`
			})
			ctx := context.Background()
			if restore {
				require.NoError(t, p.RestoreVolumeCapacity(ctx, "volume-test", 11, 7))
			} else {
				size, err := p.ExpandVolume(ctx, "volume-test", 268_435_456, false)
				require.NoError(t, err)
				require.EqualValues(t, 268_435_456, size)
				require.EqualValues(t, 1, st.metadataWrites.Load())
			}
			require.EqualValues(t, 1, st.resizeCalls.Load())
			require.EqualValues(t, 256, st.sizeMB.Load())
			require.Zero(t, st.otherMutations.Load())
		})
	}
}

func TestProviderGrowthAndRestorationPersistCompletedSelectedDiskCapacity(t *testing.T) {
	for _, restore := range []bool{false, true} {
		t.Run(fmt.Sprintf("restore=%t", restore), func(t *testing.T) {
			p, st := growthCompatibilityFixture(t, "7.4.1", restore, func(c *growthFixtureConfig) {
				c.pendingReads = 3
				c.extraDisk = `<DISK><IMAGE_ID>8</IMAGE_ID><DISK_ID>3</DISK_ID><SIZE>256</SIZE></DISK>`
			})
			ctx := context.Background()
			if restore {
				require.NoError(t, p.RestoreVolumeCapacity(ctx, "volume-test", 11, 7))
			} else {
				size, err := p.ExpandVolume(ctx, "volume-test", 268_435_456, false)
				require.NoError(t, err)
				require.EqualValues(t, 268_435_456, size)
			}
			require.EqualValues(t, 1, st.resizeCalls.Load())
			require.Greater(t, st.completedReads.Load(), int32(3))
			require.EqualValues(t, 256, st.sizeMB.Load())
			require.EqualValues(t, 1, st.metadataWrites.Load())
			require.EqualValues(t, 268_435_456, st.marker.Load())
			require.Zero(t, st.otherMutations.Load())
		})
	}
}

func TestProviderRestorationRejectsNonblankMalformedImageReference(t *testing.T) {
	p, st := growthCompatibilityFixture(t, "7.4.1", true, func(c *growthFixtureConfig) {
		c.extraDisk = `<DISK><IMAGE_ID>invalid</IMAGE_ID><DISK_ID>3</DISK_ID></DISK>`
	})
	err := p.RestoreVolumeCapacity(context.Background(), "volume-test", 11, 7)
	require.ErrorContains(t, err, "malformed VM disk image identity")
	require.Zero(t, st.resizeCalls.Load())
	require.Zero(t, st.metadataWrites.Load())
	require.Zero(t, st.otherMutations.Load())
}

func TestProviderGrowthCompatibilityUnknownIdentity(t *testing.T) {
	for _, tc := range []struct{ name, facts, persistence string }{
		{"missing disk persistence", strings.ReplaceAll(persistentSystemDiskFacts, "<PERSISTENT>YES</PERSISTENT>", ""), "1"},
		{"nonpersistent disk", strings.ReplaceAll(persistentSystemDiskFacts, "<PERSISTENT>YES</PERSISTENT>", "<PERSISTENT>NO</PERSISTENT>"), "1"},
		{"missing clone mode", strings.ReplaceAll(persistentSystemDiskFacts, "<CLONE>NO</CLONE>", ""), "1"},
		{"contradictory clone mode", strings.ReplaceAll(persistentSystemDiskFacts, "<CLONE>NO</CLONE>", "<CLONE>YES</CLONE><CLONE_TARGET>NONE</CLONE_TARGET>"), "1"},
		{"missing effective target", strings.ReplaceAll(persistentSystemDiskFacts, "<LN_TARGET>SYSTEM</LN_TARGET>", ""), "1"},
		{"unknown effective target", strings.ReplaceAll(persistentSystemDiskFacts, "SYSTEM", "UNKNOWN"), "1"},
		{"missing transfer driver", strings.ReplaceAll(persistentSystemDiskFacts, "<TM_MAD>fs_lvm_ssh</TM_MAD>", ""), "1"},
		{"explicit cloned ephemeral class unqualified", `<CLONE>YES</CLONE><SAVE>NO</SAVE><CLONE_TARGET>SYSTEM</CLONE_TARGET><TM_MAD>ssh</TM_MAD>`, "0"},
		{"missing image persistence", persistentSystemDiskFacts, ""}, {"nonpersistent image", persistentSystemDiskFacts, "0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, st := growthCompatibilityFixture(t, "7.4.1", false, func(c *growthFixtureConfig) { c.diskFacts = tc.facts; c.imagePersistent = tc.persistence })
			_, err := p.ExpandVolume(context.Background(), "volume-test", 256*sizeConversion, false)
			require.Error(t, err)
			require.True(t, IsDatastoreConfigError(err))
			require.Zero(t, st.resizeCalls.Load())
			require.Zero(t, st.metadataWrites.Load())
			require.Zero(t, st.otherMutations.Load())
		})
	}
}

func TestProviderGrowthCompatibilityUnaffectedAndIdempotent(t *testing.T) {
	t.Run("persistent NONE target retains 740 support", func(t *testing.T) {
		p, st := growthCompatibilityFixture(t, "7.4.0", false, func(c *growthFixtureConfig) {
			c.diskFacts = persistentNoneDiskFacts
		})
		size, err := p.ExpandVolume(context.Background(), "volume-test", 256*sizeConversion, false)
		require.NoError(t, err)
		require.EqualValues(t, 256*sizeConversion, size)
		require.EqualValues(t, 1, st.resizeCalls.Load())
	})
	for _, restore := range []bool{false, true} {
		t.Run(fmt.Sprintf("already satisfied restore=%t", restore), func(t *testing.T) {
			p, st := growthCompatibilityFixture(t, "7.4.0", restore, func(c *growthFixtureConfig) { c.initialMB = 256 })
			if restore {
				require.NoError(t, p.RestoreVolumeCapacity(context.Background(), "volume-test", 11, 7))
			} else {
				_, err := p.ExpandVolume(context.Background(), "volume-test", 256*sizeConversion, false)
				require.NoError(t, err)
			}
			require.Zero(t, st.resizeCalls.Load())
			require.Zero(t, st.versionCalls.Load())
			require.Zero(t, st.otherMutations.Load())
		})
	}
	t.Run("basic Probe unchanged", func(t *testing.T) {
		p, st := growthCompatibilityFixture(t, "7.4.0", false)
		client := &OpenNebulaClient{Client: p.ctrl.Client.(*goca.Client)}
		require.NoError(t, client.Probe(context.Background()))
		require.EqualValues(t, 1, st.versionCalls.Load())
		require.Zero(t, st.resizeCalls.Load())
	})
}

func TestProviderGrowthCompatibilityFreshVersionAndFailures(t *testing.T) {
	t.Run("fresh version each real growth", func(t *testing.T) {
		calls := 0
		p, st := growthCompatibilityFixture(t, "", false, func(c *growthFixtureConfig) {
			c.versionReply = func() (bool, string, int) {
				calls++
				if calls == 1 {
					return true, "7.4.0", 0
				}
				return true, "7.4.1", 0
			}
		})
		_, err := p.ExpandVolume(context.Background(), "volume-test", 256*sizeConversion, false)
		require.Error(t, err)
		require.Zero(t, st.resizeCalls.Load())
		_, err = p.ExpandVolume(context.Background(), "volume-test", 256*sizeConversion, false)
		require.NoError(t, err)
		require.EqualValues(t, 2, st.versionCalls.Load())
		require.EqualValues(t, 1, st.resizeCalls.Load())
	})
	for _, restoring := range []bool{false, true} {
		for _, mode := range []string{"fault", "cancel"} {
			t.Run(fmt.Sprintf("%s/restoration=%t", mode, restoring), func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				p, st := growthCompatibilityFixture(t, "", restoring, func(c *growthFixtureConfig) {
					c.versionReply = func() (bool, string, int) {
						if mode == "cancel" {
							cancel()
							return true, "7.4.1", 0
						}
						return false, "authorization failed", 0x200
					}
				})
				beforeMarker := st.marker.Load()
				var err error
				if restoring {
					err = p.RestoreVolumeCapacity(ctx, "volume-test", 11, 7)
				} else {
					_, err = p.ExpandVolume(ctx, "volume-test", 256*sizeConversion, false)
				}
				require.Error(t, err)
				if mode == "cancel" {
					require.True(t, errors.Is(err, context.Canceled))
				}
				require.Zero(t, st.resizeCalls.Load())
				require.Zero(t, st.metadataWrites.Load())
				require.Zero(t, st.otherMutations.Load())
				require.EqualValues(t, beforeMarker, st.marker.Load())
				require.EqualValues(t, 1, st.versionCalls.Load())
			})
		}
	}
	t.Run("stalled completion cannot persist capacity", func(t *testing.T) {
		p, st := growthCompatibilityFixture(t, "7.4.1", false, func(c *growthFixtureConfig) { c.pendingReads = 100000 })
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		_, err := p.ExpandVolume(ctx, "volume-test", 256*sizeConversion, false)
		require.Error(t, err)
		require.EqualValues(t, 1, st.resizeCalls.Load())
		require.Zero(t, st.metadataWrites.Load())
		require.EqualValues(t, 128*sizeConversion, st.marker.Load())
	})
}

// SYSTEM/SELF rows exercise explicit effective-target precedence, rather than
// claiming they are both stock fs_lvm_ssh defaults. NONE rows use stock Ceph.
func TestProviderGrowthCompatibilityEffectiveTargets(t *testing.T) {
	for _, tc := range []struct {
		target, version string
		allowed         bool
	}{
		{"SYSTEM", "7.4.0", false}, {"SELF", "7.4.0", false}, {"NONE", "7.4.0", true}, {"SYSTEM", "7.4.1", true}, {"SELF", "7.4.1", true}, {"NONE", "7.4.1", true},
	} {
		t.Run(tc.target+"/"+tc.version, func(t *testing.T) {
			p, st := growthCompatibilityFixture(t, tc.version, false, func(c *growthFixtureConfig) {
				c.diskFacts = strings.ReplaceAll(persistentSystemDiskFacts, "<LN_TARGET>SYSTEM</LN_TARGET>", "<LN_TARGET>"+tc.target+"</LN_TARGET>") + "<CLONE_TARGET>NONE</CLONE_TARGET>"
				if tc.target == "NONE" {
					c.diskFacts = persistentNoneDiskFacts + "<CLONE_TARGET>SYSTEM</CLONE_TARGET>"
				}
			})
			_, err := p.ExpandVolume(context.Background(), "volume-test", 256*sizeConversion, false)
			if tc.allowed {
				require.NoError(t, err)
				require.EqualValues(t, 1, st.resizeCalls.Load())
			} else {
				require.Error(t, err)
				require.Zero(t, st.resizeCalls.Load())
				require.Zero(t, st.metadataWrites.Load())
			}
		})
	}
}

func TestProviderGrowthCompatibilityObservationContextErrors(t *testing.T) {
	for _, restoring := range []bool{false, true} {
		for _, method := range []string{"one.vm.info", "one.image.info"} {
			for _, mode := range []string{"cancel", "deadline"} {
				t.Run(fmt.Sprintf("%s/%s/restoration=%t", method, mode, restoring), func(t *testing.T) {
					ctx, cancel := context.WithCancel(context.Background())
					expected := context.Canceled
					if mode == "deadline" {
						cancel()
						ctx, cancel = context.WithTimeout(context.Background(), time.Second)
						expected = context.DeadlineExceeded
					}
					defer cancel()
					selectedRead := int32(2)
					if restoring && method == "one.vm.info" {
						selectedRead = 4
					}
					var reads, laterObservations atomic.Int32
					var interrupted atomic.Bool
					p, st := growthCompatibilityFixture(t, "7.4.0", restoring, func(c *growthFixtureConfig) {
						c.diskFacts = persistentNoneDiskFacts
						c.beforeObservation = func(observed string) {
							if interrupted.Load() {
								laterObservations.Add(1)
							}
							if observed != method || reads.Add(1) != selectedRead {
								return
							}
							interrupted.Store(true)
							if mode == "cancel" {
								cancel()
							}
							<-ctx.Done()
						}
					})
					beforeMarker := st.marker.Load()
					var err error
					if restoring {
						err = p.RestoreVolumeCapacity(ctx, "volume-test", 11, 7)
					} else {
						_, err = p.ExpandVolume(ctx, "volume-test", 256*sizeConversion, false)
					}
					require.True(t, interrupted.Load(), "must reach the fresh compatibility observation")
					require.ErrorIs(t, err, expected)
					require.False(t, IsDatastoreConfigError(err))
					require.Zero(t, laterObservations.Load())
					require.Zero(t, st.versionCalls.Load())
					require.Zero(t, st.resizeCalls.Load())
					require.Zero(t, st.metadataWrites.Load())
					require.Zero(t, st.otherMutations.Load())
					require.Equal(t, beforeMarker, st.marker.Load())
					require.EqualValues(t, 128, st.sizeMB.Load())
				})
			}
		}
	}
}

func TestProviderGrowthCompletionRejectsContradictoryReadback(t *testing.T) {
	for name, rewrite := range map[string]func(string) string{
		"different VM": func(vm string) string {
			return strings.Replace(vm, "<ID>11</ID>", "<ID>12</ID>", 1)
		},
		"repeated VM identity": func(vm string) string {
			return strings.Replace(vm, "<ID>11</ID>", "<ID>12</ID><ID>11</ID>", 1)
		},
		"duplicate slot": func(vm string) string {
			return strings.Replace(vm, "</TEMPLATE>", "<DISK><IMAGE_ID>9</IMAGE_ID><DISK_ID>2</DISK_ID><TARGET>vdc</TARGET><SIZE>256</SIZE></DISK></TEMPLATE>", 1)
		},
		"image attached twice": func(vm string) string {
			return strings.Replace(vm, "</TEMPLATE>", "<DISK><IMAGE_ID>7</IMAGE_ID><DISK_ID>3</DISK_ID><TARGET>vdc</TARGET><SIZE>256</SIZE></DISK></TEMPLATE>", 1)
		},
	} {
		t.Run(name, func(t *testing.T) {
			p, st := growthCompatibilityFixture(t, "7.4.1", false, func(cfg *growthFixtureConfig) {
				cfg.postResize = rewrite
			})
			before := st.marker.Load()
			size, err := p.ExpandVolume(context.Background(), "volume-test", 256*sizeConversion, false)
			require.Error(t, err)
			require.Zero(t, size)
			require.EqualValues(t, 1, st.resizeCalls.Load(), "the resize was dispatched")
			require.Zero(t, st.metadataWrites.Load(), "no CSI_REQUESTED_SIZE_BYTES update from a contradictory readback")
			require.Equal(t, before, st.marker.Load())
			require.Zero(t, st.otherMutations.Load())
		})
	}
}

func TestProviderGrowthDispatchRequiresUniqueSlotAndImage(t *testing.T) {
	// The first completion read is clean; the dispatch admission read then
	// shows ambiguous attachment evidence, so no resize is dispatched.
	for name, rewrite := range map[string]func(string) string{
		"duplicate slot": func(vm string) string {
			return strings.Replace(vm, "</TEMPLATE>", "<DISK><IMAGE_ID>9</IMAGE_ID><DISK_ID>2</DISK_ID><TARGET>vdc</TARGET><SIZE>256</SIZE></DISK></TEMPLATE>", 1)
		},
		"image attached twice": func(vm string) string {
			return strings.Replace(vm, "</TEMPLATE>", "<DISK><IMAGE_ID>7</IMAGE_ID><DISK_ID>3</DISK_ID><TARGET>vdc</TARGET><SIZE>256</SIZE></DISK></TEMPLATE>", 1)
		},
	} {
		t.Run(name, func(t *testing.T) {
			p, st := growthCompatibilityFixture(t, "7.4.1", false, func(cfg *growthFixtureConfig) {
				cfg.fromVMInfoRead, cfg.rewriteVMInfo = 2, rewrite
			})
			_, err := p.ExpandVolume(context.Background(), "volume-test", 256*sizeConversion, false)
			require.Error(t, err)
			require.Zero(t, st.resizeCalls.Load(), "no resize on ambiguous attachment evidence")
			require.Zero(t, st.metadataWrites.Load())
		})
	}
}

func TestProviderGrowthRechecksSlotAfterVersionRead(t *testing.T) {
	for _, restoring := range []bool{false, true} {
		t.Run(fmt.Sprint(restoring), func(t *testing.T) {
			var replaced atomic.Bool
			p, st := growthCompatibilityFixture(t, "7.4.2", restoring, func(cfg *growthFixtureConfig) {
				cfg.versionReply = func() (bool, string, int) {
					replaced.Store(true)
					return true, "7.4.2", 0
				}
				cfg.fromVMInfoRead = 1
				cfg.rewriteVMInfo = func(xml string) string {
					if replaced.Load() {
						return strings.Replace(xml, "<IMAGE_ID>7</IMAGE_ID>", "<IMAGE_ID>9</IMAGE_ID>", 1)
					}
					return xml
				}
			})
			var err error
			if restoring {
				err = p.RestoreVolumeCapacity(context.Background(), "volume-test", 11, 7)
			} else {
				_, err = p.ExpandVolume(context.Background(), "volume-test", 256*sizeConversion, false)
			}
			require.Error(t, err)
			require.EqualValues(t, 1, st.versionCalls.Load())
			require.Zero(t, st.resizeCalls.Load())
			require.Zero(t, st.metadataWrites.Load())
			require.Zero(t, st.otherMutations.Load())
		})
	}
}

func TestProviderGrowthRechecksCompletionAfterImageRead(t *testing.T) {
	for _, restoring := range []bool{false, true} {
		t.Run(fmt.Sprint(restoring), func(t *testing.T) {
			var st *growthProtocolState
			var replaced atomic.Bool
			p, state := growthCompatibilityFixture(t, "7.4.2", restoring, func(cfg *growthFixtureConfig) {
				cfg.pendingReads = 0
				cfg.beforeObservation = func(method string) {
					if method == "one.image.info" && st.completedReads.Load() > 0 && st.metadataWrites.Load() == 0 {
						replaced.Store(true)
					}
				}
				cfg.postResize = func(xml string) string {
					if replaced.Load() {
						return strings.Replace(xml, "<IMAGE_ID>7</IMAGE_ID>", "<IMAGE_ID>9</IMAGE_ID>", 1)
					}
					return xml
				}
			})
			st = state
			var err error
			if restoring {
				err = p.RestoreVolumeCapacity(context.Background(), "volume-test", 11, 7)
			} else {
				_, err = p.ExpandVolume(context.Background(), "volume-test", 256*sizeConversion, false)
			}
			require.Error(t, err)
			require.True(t, replaced.Load())
			require.EqualValues(t, 1, st.resizeCalls.Load())
			require.Zero(t, st.metadataWrites.Load())
			require.Zero(t, st.otherMutations.Load())
		})
	}
}

func TestProviderRestorationRechecksProviderAfterAdmission(t *testing.T) {
	for _, beforeWrite := range []string{"resize", "capacity", "unchanged"} {
		t.Run(beforeWrite, func(t *testing.T) {
			var replaced atomic.Bool
			p, st := growthCompatibilityFixture(t, "7.4.2", true, func(cfg *growthFixtureConfig) {
				cfg.fromVMInfoRead = 1
				cfg.rewriteVMInfo = func(xml string) string {
					if replaced.Load() {
						return strings.Replace(xml, "<IMAGE_ID>7</IMAGE_ID>", "<IMAGE_ID>9</IMAGE_ID>", 1)
					}
					return xml
				}
			})
			admissions := 0
			ctx := WithPublishMutationAuthorization(context.Background(), "volume-test", "node-test", 11, 7, func(context.Context) error {
				admissions++
				replaced.Store((beforeWrite == "resize" && admissions == 1) || (beforeWrite == "capacity" && admissions == 3))
				return nil
			})
			err := p.RestoreVolumeCapacity(ctx, "volume-test", 11, 7)
			switch beforeWrite {
			case "resize":
				require.Error(t, err)
				require.True(t, replaced.Load())
				require.Equal(t, 1, admissions)
				require.Zero(t, st.resizeCalls.Load())
				require.Zero(t, st.metadataWrites.Load())
			case "capacity":
				require.Error(t, err)
				require.True(t, replaced.Load())
				require.Equal(t, 3, admissions)
				require.EqualValues(t, 1, st.resizeCalls.Load())
				require.Zero(t, st.metadataWrites.Load())
			case "unchanged":
				require.NoError(t, err)
				require.Equal(t, 4, admissions)
				require.EqualValues(t, 1, st.resizeCalls.Load())
				require.EqualValues(t, 1, st.metadataWrites.Load())
			}
			require.Zero(t, st.otherMutations.Load())
		})
	}
}

func TestProviderRestorationRechecksAdmissionAfterProviderCensus(t *testing.T) {
	for _, trigger := range []int32{1, 3} {
		t.Run(fmt.Sprint(trigger), func(t *testing.T) {
			var admissions atomic.Int32
			var replaced atomic.Bool
			p, st := growthCompatibilityFixture(t, "7.4.2", true, func(cfg *growthFixtureConfig) {
				cfg.beforeObservation = func(method string) {
					if method == "one.vmpool.infoextended" && admissions.Load() == trigger {
						replaced.Store(true)
					}
				}
			})
			admissionErr := errors.New("fixture Kubernetes Node UID changed")
			ctx := WithPublishMutationAuthorization(context.Background(), "volume-test", "node-test", 11, 7, func(context.Context) error {
				admissions.Add(1)
				if replaced.Load() {
					return admissionErr
				}
				return nil
			})
			err := p.RestoreVolumeCapacity(ctx, "volume-test", 11, 7)
			require.ErrorIs(t, err, admissionErr)
			require.Equal(t, trigger+1, admissions.Load())
			require.Equal(t, (trigger-1)/2, st.resizeCalls.Load())
			require.Zero(t, st.metadataWrites.Load())
			require.Zero(t, st.otherMutations.Load())
		})
	}
}

func TestProviderGrowthDispatchRequiresPositiveFreshDiskSize(t *testing.T) {
	for _, size := range []string{"", "<SIZE>0</SIZE>", "<SIZE>192</SIZE>"} {
		t.Run(size, func(t *testing.T) {
			var versionRead atomic.Bool
			p, st := growthCompatibilityFixture(t, "7.4.2", false, func(cfg *growthFixtureConfig) {
				cfg.versionReply = func() (bool, string, int) {
					versionRead.Store(true)
					return true, "7.4.2", 0
				}
				cfg.fromVMInfoRead = 1
				cfg.rewriteVMInfo = func(xml string) string {
					if versionRead.Load() {
						return strings.Replace(xml, "<SIZE>128</SIZE>", size, 1)
					}
					return xml
				}
			})
			_, err := p.ExpandVolume(context.Background(), "volume-test", 256*sizeConversion, false)
			require.Error(t, err)
			require.True(t, versionRead.Load())
			require.Zero(t, st.resizeCalls.Load())
			require.Zero(t, st.metadataWrites.Load())
		})
	}
}

func TestExplicitGrowthRechecksSingleOwnerBeforeWrites(t *testing.T) {
	for _, phase := range []string{"dispatch", "completed resize", "already satisfied"} {
		t.Run(phase, func(t *testing.T) {
			var attached atomic.Bool
			var state *growthProtocolState
			p, st := growthCompatibilityFixture(t, "7.4.2", false, func(cfg *growthFixtureConfig) {
				cfg.secondOwner = attached.Load
				switch phase {
				case "dispatch":
					cfg.versionReply = func() (bool, string, int) {
						attached.Store(true)
						return true, "7.4.2", 0
					}
				case "completed resize":
					cfg.beforeObservation = func(method string) {
						if method == "one.vmpool.infoextended" && state.resizeCalls.Load() > 0 {
							attached.Store(true)
						}
					}
				case "already satisfied":
					cfg.initialMB = 256
					cfg.beforeObservation = func(method string) {
						if method == "one.vmpool.infoextended" {
							attached.Store(true)
						}
					}
				}
			})
			state = st
			size, err := p.ExpandVolume(context.Background(), "volume-test", 268435456, false)
			require.Error(t, err)
			require.True(t, attached.Load())
			require.Zero(t, size)
			if phase == "completed resize" {
				require.EqualValues(t, 1, st.resizeCalls.Load())
			} else {
				require.Zero(t, st.resizeCalls.Load())
			}
			require.Zero(t, st.metadataWrites.Load())
			require.Zero(t, st.otherMutations.Load())
		})
	}
}

func TestExplicitGrowthAlreadySatisfiedRejectsClonedDisk(t *testing.T) {
	p, st := growthCompatibilityFixture(t, "7.4.2", false, func(cfg *growthFixtureConfig) {
		cfg.initialMB = 256
		cfg.diskFacts = strings.Replace(persistentSystemDiskFacts, "<CLONE>NO</CLONE>", "<CLONE>YES</CLONE>", 1)
	})
	_, err := p.ExpandVolume(context.Background(), "volume-test", 268435456, false)
	require.ErrorContains(t, err, "clone mode")
	require.Zero(t, st.versionCalls.Load())
	require.Zero(t, st.resizeCalls.Load())
	require.Zero(t, st.metadataWrites.Load())
	require.Zero(t, st.otherMutations.Load())
}

func TestProviderRestorationRetainsMultipleReaderSupport(t *testing.T) {
	p, st := growthCompatibilityFixture(t, "7.4.2", true, func(cfg *growthFixtureConfig) {
		cfg.secondOwner = func() bool { return true }
	})
	require.NoError(t, p.RestoreVolumeCapacity(context.Background(), "volume-test", 11, 7))
	require.EqualValues(t, 1, st.resizeCalls.Load())
	require.EqualValues(t, 1, st.metadataWrites.Load())
	require.Zero(t, st.otherMutations.Load())
}

func TestProviderGrowthAlreadySatisfiedStillRequiresPersistentWriteEvidence(t *testing.T) {
	for _, persistence := range []string{"", "0"} {
		t.Run(fmt.Sprintf("persistence=%q", persistence), func(t *testing.T) {
			p, st := growthCompatibilityFixture(t, "7.4.2", false, func(cfg *growthFixtureConfig) {
				cfg.initialMB = 256
				cfg.imagePersistent = persistence
			})
			_, err := p.ExpandVolume(context.Background(), "volume-test", 256*sizeConversion, false)
			require.ErrorIs(t, err, ErrConflictingAttachmentEvidence)
			require.Zero(t, st.versionCalls.Load())
			require.Zero(t, st.resizeCalls.Load())
			require.Zero(t, st.metadataWrites.Load())
		})
	}
}

func TestProviderGrowthRejectsConflictingImageAtWriteBoundaries(t *testing.T) {
	for _, restoring := range []bool{false, true} {
		for _, tc := range []struct{ phase, field, replacement string }{
			{"entry", "<ID>7</ID>", "<ID>9</ID><ID>7</ID>"},
			{"dispatch", "<PERSISTENT>1</PERSISTENT>", "<PERSISTENT>0</PERSISTENT><PERSISTENT>1</PERSISTENT>"},
			{"dispatch", "<NAME>volume-test</NAME>", "<NAME>other-volume</NAME>"},
			{"capacity", "<SIZE>128</SIZE>", "<SIZE>128</SIZE><SIZE>999</SIZE>"},
			{"capacity", "<PERSISTENT>1</PERSISTENT>", ""},
			{"capacity", "<PERSISTENT>1</PERSISTENT>", "<PERSISTENT>0</PERSISTENT>"},
			{"capacity", "</TEMPLATE>", "<CSI_REQUESTED_SIZE_BYTES>999999999</CSI_REQUESTED_SIZE_BYTES></TEMPLATE>"},
		} {
			t.Run(fmt.Sprintf("%s/%s/restoration=%t", tc.phase, tc.field, restoring), func(t *testing.T) {
				var st *growthProtocolState
				var reported atomic.Bool
				p, state := growthCompatibilityFixture(t, "7.4.2", restoring, func(cfg *growthFixtureConfig) {
					cfg.alterImage = func(xml string) string {
						if tc.phase == "entry" ||
							(tc.phase == "dispatch" && st.versionCalls.Load() > 0 && st.resizeCalls.Load() == 0) ||
							(tc.phase == "capacity" && st.resizeCalls.Load() > 0 && st.metadataWrites.Load() == 0) {
							reported.Store(true)
							return strings.Replace(xml, tc.field, tc.replacement, 1)
						}
						return xml
					}
				})
				st = state
				beforeMarker := st.marker.Load()
				var err error
				if restoring {
					err = p.RestoreVolumeCapacity(context.Background(), "volume-test", 11, 7)
				} else {
					_, err = p.ExpandVolume(context.Background(), "volume-test", 256*sizeConversion, false)
				}
				require.Error(t, err)
				if tc.phase == "capacity" {
					require.EqualValues(t, 1, st.resizeCalls.Load())
				} else {
					require.Zero(t, st.resizeCalls.Load())
				}
				require.True(t, reported.Load())
				require.Zero(t, st.metadataWrites.Load())
				require.Zero(t, st.otherMutations.Load())
				require.Equal(t, beforeMarker, st.marker.Load())
			})
		}
	}
}

func TestGrowthWritesRequireMatchingCensusLifecycleState(t *testing.T) {
	for _, phase := range []string{"dispatch", "completion", "already satisfied", "restore dispatch", "restore completion"} {
		for _, tc := range []struct{ field, change string }{
			{"<STATE>3</STATE>", ""},
			{"<LCM_STATE>3</LCM_STATE>", ""},
			{"<LCM_STATE>3</LCM_STATE>", "<LCM_STATE>17</LCM_STATE>"},
			{"<STATE>3</STATE>", "<STATE>8</STATE>"},
		} {
			t.Run(phase+tc.field+tc.change, func(t *testing.T) {
				var state *growthProtocolState
				var changed atomic.Bool
				restoring := strings.HasPrefix(phase, "restore ")
				p, st := growthCompatibilityFixture(t, "7.4.2", restoring, func(cfg *growthFixtureConfig) {
					if phase == "already satisfied" {
						cfg.initialMB = 256
					}
					cfg.rewriteCensus = func(xml string) string {
						if phase == "already satisfied" ||
							(strings.HasSuffix(phase, "dispatch") && state.versionCalls.Load() > 0) ||
							(strings.HasSuffix(phase, "completion") && state.resizeCalls.Load() > 0) {
							changed.Store(true)
							return strings.Replace(xml, tc.field, tc.change, 1)
						}
						return xml
					}
				})
				state = st
				var err error
				if restoring {
					err = p.RestoreVolumeCapacity(context.Background(), "volume-test", 11, 7)
				} else {
					_, err = p.ExpandVolume(context.Background(), "volume-test", 268435456, false)
				}
				require.Error(t, err)
				require.True(t, changed.Load())
				if strings.HasSuffix(phase, "completion") {
					require.EqualValues(t, 1, st.resizeCalls.Load())
				} else {
					require.Zero(t, st.resizeCalls.Load())
				}
				require.Zero(t, st.metadataWrites.Load())
			})
		}
	}
}
