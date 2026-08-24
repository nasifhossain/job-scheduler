// Package taskrunner executes a task's command inside a Docker container,
// enforcing the CPU/memory limits the scheduler already tracks for
// placement — so that bookkeeping is literally true at runtime, not just
// advisory. Requires the worker to have access to a Docker daemon, e.g. via
// the host's docker.sock mounted into the worker container.
package taskrunner

import (
	"bytes"
	"context"
	"fmt"
	"io"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/image"
	"github.com/docker/docker/client"
	"github.com/docker/docker/pkg/stdcopy"
)

type Runner struct {
	cli          *client.Client
	defaultImage string
}

func New(defaultImage string) (*Runner, error) {
	cli, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		return nil, fmt.Errorf("create docker client: %w", err)
	}
	return &Runner{cli: cli, defaultImage: defaultImage}, nil
}

type Result struct {
	ExitCode int64
	Output   []byte
}

// Run pulls imageName (falling back to the runner's default when empty),
// creates a container with the given resource limits, runs command in it via
// "sh -c", waits for it to exit (or ctx to be cancelled — the caller is
// expected to derive ctx from the task's declared timeout), and returns its
// combined stdout/stderr and exit code. The container is always removed
// afterward, success or failure.
func (r *Runner) Run(ctx context.Context, imageName, command string, cpuMillis, memoryMB int32) (*Result, error) {
	if imageName == "" {
		imageName = r.defaultImage
	}

	pullReader, err := r.cli.ImagePull(ctx, imageName, image.PullOptions{})
	if err != nil {
		return nil, fmt.Errorf("pull image %s: %w", imageName, err)
	}
	_, _ = io.Copy(io.Discard, pullReader)
	pullReader.Close()

	resp, err := r.cli.ContainerCreate(ctx, &container.Config{
		Image: imageName,
		Cmd:   []string{"sh", "-c", command},
	}, &container.HostConfig{
		Resources: container.Resources{
			// cpuMillis is thousandths of a core; NanoCPUs is billionths, so
			// millicores -> nanocpus is *1e6.
			NanoCPUs: int64(cpuMillis) * 1_000_000,
			Memory:   int64(memoryMB) * 1024 * 1024,
		},
	}, nil, nil, "")
	if err != nil {
		return nil, fmt.Errorf("create container: %w", err)
	}
	containerID := resp.ID
	defer func() {
		// Use a background context for cleanup — ctx may already be
		// cancelled (timeout/task done) by the time we get here.
		_ = r.cli.ContainerRemove(context.Background(), containerID, container.RemoveOptions{Force: true})
	}()

	if err := r.cli.ContainerStart(ctx, containerID, container.StartOptions{}); err != nil {
		return nil, fmt.Errorf("start container: %w", err)
	}

	statusCh, errCh := r.cli.ContainerWait(ctx, containerID, container.WaitConditionNotRunning)
	var exitCode int64
	select {
	case err := <-errCh:
		if err != nil {
			return nil, fmt.Errorf("wait for container: %w", err)
		}
	case status := <-statusCh:
		exitCode = status.StatusCode
	}

	logs, err := r.cli.ContainerLogs(context.Background(), containerID, container.LogsOptions{ShowStdout: true, ShowStderr: true})
	if err != nil {
		return nil, fmt.Errorf("get container logs: %w", err)
	}
	defer logs.Close()

	var buf bytes.Buffer
	if _, err := stdcopy.StdCopy(&buf, &buf, logs); err != nil && err != io.EOF {
		return nil, fmt.Errorf("read container logs: %w", err)
	}

	return &Result{ExitCode: exitCode, Output: buf.Bytes()}, nil
}

func (r *Runner) Close() error {
	return r.cli.Close()
}
