package controller

import (
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
)

const validationFIOProgram = `set -eu
if ! command -v fio >/dev/null 2>&1; then
    if command -v apk >/dev/null 2>&1; then
        apk add --no-cache fio >/dev/null
    else
        echo 'fio binary is unavailable and apk is not installed' >&2
        exit 1
    fi
fi
workdir="$(mktemp -d /data/fio.XXXXXXXXXX)"
cleanup() {
    code=$?
    if ! rm -rf -- "$workdir"; then
        printf 'fio: could not remove managed attempt directory %s\n' "$workdir" >&2
        if [ "$code" -eq 0 ]; then code=1; fi
    fi
    exit "$code"
}
trap cleanup 0
fio "$@" --directory="$workdir" --output-format=json
`

var (
	fioName   = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)
	fioNumber = regexp.MustCompile(`^[0-9]{1,10}$`)
	fioSize   = regexp.MustCompile(`^[0-9]{1,10}([kKmMgGtT]([iI]?[bB]?)?)?$`)
)

func canonicalValidationFIOArgs(input []string) ([]string, error) {
	if len(input) > 64 {
		return nil, fmt.Errorf("fioArgs accepts at most 64 tokens")
	}
	options := map[string]string{
		"name": "validate", "rw": "randrw", "bs": "4k", "size": "256Mi",
		"iodepth": "16", "runtime": "30", "time_based": "1",
	}
	for i := 0; i < len(input); i++ {
		token := input[i]
		key, value, equal := strings.Cut(strings.TrimPrefix(token, "--"), "=")
		if !strings.HasPrefix(token, "--") || key == "" {
			return nil, fmt.Errorf("fioArgs token %d must be a supported long option", i+1)
		}
		if !equal {
			if i+1 < len(input) && !strings.HasPrefix(input[i+1], "--") {
				i++
				value = input[i]
			} else if key == "time_based" || key == "direct" || key == "group_reporting" {
				value = "1"
			}
		}
		switch key {
		case "filename":
			if value == "/data/validation.bin" {
				continue
			}
		case "directory":
			if value == "/data" {
				continue
			}
		default:
			if validValidationFIOOption(key, value) {
				options[key] = value
				continue
			}
		}
		return nil, fmt.Errorf("unsupported fioArgs option or value for %q (data target is managed)", key)
	}
	keys := make([]string, 0, len(options)-1)
	for key := range options {
		if key != "name" {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	args := []string{"--name=" + options["name"]}
	for _, key := range keys {
		args = append(args, "--"+key+"="+options[key])
	}
	return args, nil
}

func validValidationFIOOption(key, value string) bool {
	switch key {
	case "name":
		return fioName.MatchString(value)
	case "rw":
		return slices.Contains([]string{"read", "write", "rw", "randread", "randwrite", "randrw"}, value)
	case "ioengine":
		return slices.Contains([]string{"sync", "psync", "vsync", "pvsync", "libaio", "io_uring", "mmap"}, value)
	case "bs", "size", "filesize", "rate":
		return fioSize.MatchString(value)
	case "iodepth", "numjobs", "nrfiles", "runtime", "ramp_time", "rwmixread", "rate_iops", "fsync", "fdatasync":
		return fioNumber.MatchString(value)
	case "time_based", "direct", "group_reporting":
		return value == "0" || value == "1"
	default:
		return false
	}
}

func validationFIOInvocation(input []string) ([]string, []string, error) {
	args, err := canonicalValidationFIOArgs(input)
	if err != nil {
		return nil, nil, err
	}
	return []string{"/bin/sh", "-c"}, append([]string{validationFIOProgram, "fio"}, args...), nil
}

func verifiedFIOContainer(spec *corev1.PodSpec, claim string) (*corev1.Container, error) {
	if len(spec.Containers) != 1 || len(spec.InitContainers) != 0 || len(spec.EphemeralContainers) != 0 {
		return nil, fmt.Errorf("fio invocation requires a single container")
	}
	container := &spec.Containers[0]
	if container.Name != "fio" || len(container.Args) < 2 || len(container.Env) != 0 ||
		len(container.EnvFrom) != 0 || container.WorkingDir != "" || container.Lifecycle != nil || container.LivenessProbe != nil ||
		container.ReadinessProbe != nil || container.StartupProbe != nil {
		return nil, fmt.Errorf("fio invocation is unverified")
	}
	command, args, err := validationFIOInvocation(container.Args[2:])
	if err != nil || !slices.Equal(container.Command, command) || !slices.Equal(container.Args, args) {
		return nil, fmt.Errorf("fio invocation is unverified")
	}
	expectedSource := corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claim}}
	var data bool
	serviceAccount := ""
	for _, volume := range spec.Volumes {
		switch {
		case volume.Name == "data":
			if data || !apiequality.Semantic.DeepEqual(volume.VolumeSource, expectedSource) {
				return nil, fmt.Errorf("fio does not mount the verified claim at /data")
			}
			data = true
		case strings.HasPrefix(volume.Name, "kube-api-access-") && volume.Projected != nil:
			serviceAccount = volume.Name
		}
	}

	mounted := false
	for _, mount := range container.VolumeMounts {
		if mount.SubPath != "" || mount.SubPathExpr != "" ||
			(mount.MountPropagation != nil && *mount.MountPropagation != corev1.MountPropagationNone) {
			return nil, fmt.Errorf("fio volume mount uses subpath or propagation")
		}
		if mount.Name == "data" && mount.MountPath == "/data" && !mount.ReadOnly && !mounted {
			mounted = true
			continue
		}
		if serviceAccount != "" && mount.Name == serviceAccount && mount.ReadOnly &&
			mount.MountPath == "/var/run/secrets/kubernetes.io/serviceaccount" {
			continue
		}
		return nil, fmt.Errorf("fio does not mount the verified claim at /data without unexpected mounts")
	}
	if !data || !mounted || len(container.VolumeDevices) != 0 {
		return nil, fmt.Errorf("fio does not mount the verified claim at /data")
	}
	return container, nil
}
