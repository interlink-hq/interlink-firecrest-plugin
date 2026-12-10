package bridge

import (
	"context"
	"net"
	"net/http"
	"net/url"
	"strings"
	"syscall"
	"testing"

	"golang.org/x/oauth2"

	"github.com/interlink-hq/interlink-firecrest-plugin/pkg/firecrest"
)

// The plugin reads an sbatch that exits 255 as ssh failing, and tries the pod
// again later; any other failure refuses it for good. So a shim exits 255
// when FirecREST could not reach the cluster, and 1 with Slurm's words when
// Slurm or FirecREST refused the command.
func TestExitCodes(t *testing.T) {
	refused := &url.Error{Op: "Post", URL: "https://f7t/compute/sys/jobs", Err: &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}}
	reset := &url.Error{Op: "Get", URL: "https://f7t/compute/sys/jobs/1", Err: syscall.ECONNRESET}
	noSSH := &firecrest.APIError{Method: "POST", Path: "/compute/sys/jobs", Status: http.StatusFailedDependency,
		Body: `{"message":"Unable to establish SSH connection."}`}
	noToken := &oauth2.RetrieveError{Response: &http.Response{StatusCode: http.StatusServiceUnavailable}}
	badAccount := &firecrest.APIError{Method: "POST", Path: "/compute/sys/jobs", Status: http.StatusInternalServerError,
		Body: `{"message":"Unexpected Slurm command response. exit_status:1 std_err:sbatch: error: Batch job submission failed: Invalid account or account/partition combination specified\n"}`}
	qos := &firecrest.APIError{Method: "POST", Path: "/compute/sys/jobs", Status: http.StatusForbidden,
		Body: `{"message":"Job submission rejected: accounting/QOS policy limit exceeded. sbatch: error: QOSMaxSubmitJobPerUserLimit"}`}
	denied := &firecrest.APIError{Method: "POST", Path: "/filesystem/sys/ops/upload", Status: http.StatusForbidden,
		Body: `{"message":"Permission denied"}`}
	always := func(err error) []submitFail { return []submitFail{{err: err}, {err: err}, {err: err}, {err: err}} }

	for _, tc := range []struct {
		name   string
		cmd    string
		submit []submitFail
		errs   map[string]error
		code   int
		stderr string
	}{
		{name: "sbatch, upload timed out", cmd: "sbatch", errs: map[string]error{"Upload": timedOut("/filesystem/sys/ops/upload")}, code: 255},
		{name: "sbatch, listing reset", cmd: "sbatch", errs: map[string]error{"Ls": &url.Error{Op: "Get", URL: "https://f7t/filesystem/sys/ops/ls", Err: syscall.ECONNRESET}}, code: 255},
		{name: "sbatch, FirecREST refused", cmd: "sbatch", submit: always(refused), code: 255},
		{name: "sbatch, submit timed out", cmd: "sbatch", submit: always(timedOut("/compute/sys/jobs")), code: 255},
		{name: "sbatch, no SSH to the cluster", cmd: "sbatch", submit: always(noSSH), code: 255},
		{name: "sbatch, no token", cmd: "sbatch", submit: always(noToken), code: 255},
		{name: "sbatch, upload denied", cmd: "sbatch", errs: map[string]error{"Upload": denied}, code: 1, stderr: "Permission denied"},
		{name: "sbatch, invalid account", cmd: "sbatch", submit: always(badAccount), code: 1, stderr: "Invalid account"},
		{name: "sbatch, QOS limit", cmd: "sbatch", submit: always(qos), code: 1, stderr: "QOSMaxSubmitJobPerUserLimit"},
		{name: "squeue --me", cmd: "squeue --me", errs: map[string]error{"UserInfo": noToken}, code: 255},
		{name: "squeue -j", cmd: "squeue -j", errs: map[string]error{"GetJob": reset}, code: 255},
		{name: "scancel", cmd: "scancel", errs: map[string]error{"CancelJob": noSSH, "GetJob": noSSH}, code: 255},
		{name: "sinfo", cmd: "sinfo", errs: map[string]error{"Nodes": timedOut("/status/sys/nodes")}, code: 255},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			dir := f.namedPodDir("ns-uid1", "uid1")
			id := ""
			if tc.cmd != "sbatch" {
				id = f.submit(dir)
			}
			f.remote.failing = tc.submit
			for name, err := range tc.errs {
				f.remote.errs[name] = err
			}
			var res Result
			switch tc.cmd {
			case "sbatch":
				res = f.b.Exec(context.Background(), "sbatch", []string{dir + "/job.slurm"})
			case "squeue --me":
				res = f.b.Exec(context.Background(), "squeue", []string{"--me"})
			case "squeue -j":
				res = f.b.Exec(context.Background(), "squeue", []string{"--noheader", "-a", "--states=all", "-O", "exit_code,StateCompact", "-j", id})
			case "scancel":
				res = f.b.Exec(context.Background(), "scancel", []string{id})
			case "sinfo":
				res = f.b.Exec(context.Background(), "sinfo", []string{"--json"})
			}
			if res.Code != tc.code || !strings.Contains(res.Stderr, tc.stderr) {
				t.Fatalf("code %d, stderr %q; want code %d and %q in stderr", res.Code, res.Stderr, tc.code, tc.stderr)
			}
		})
	}
}
