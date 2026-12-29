//go:build !unix

package jeprof

import (
	"os/exec"
	"time"
)

func configureCancellation(cmd *exec.Cmd) {
	cmd.WaitDelay = time.Second
}
