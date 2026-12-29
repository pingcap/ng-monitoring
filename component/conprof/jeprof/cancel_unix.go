//go:build unix

package jeprof

import (
	"errors"
	"os"
	"os/exec"
	"syscall"
	"time"
)

// Perl starts curl via a shell. Cancel only this job's process group so
// its children cannot continue scraping after the caller has returned.
func configureCancellation(cmd *exec.Cmd) {
	cmd.WaitDelay = time.Second
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if errors.Is(err, syscall.ESRCH) {
			return os.ErrProcessDone
		}
		return err
	}
}
